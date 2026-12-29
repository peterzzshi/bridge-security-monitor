use anyhow::{bail, Context, Result};
use apache_avro::Decimal;
use ethers::types::Bytes;
use num_bigint::BigInt;

/// Wormhole TokenBridge Transfer payload layout (all fields big-endian):
/// - payloadID: u8 (must be 1 for Transfer)
/// - amount: [u8; 32] (u256)
/// - tokenAddress: [u8; 32]
/// - tokenChain: u16
/// - to: [u8; 32]
/// - toChain: u16
/// - fee: [u8; 32] (u256)
#[derive(Debug)]
pub struct TokenBridgeTransfer {
    pub amount: Decimal,
    pub token_address: [u8; 32],
    pub token_chain: u16,
}

/// Parse Wormhole TokenBridge Transfer payload from VAA bytes.
/// The VAA payload is the portion after the VAA header (guardianSetIndex, signatures, timestamp, nonce, emitterChain, emitterAddress, sequence, consistencyLevel).
pub fn parse_token_bridge_transfer(payload: &[u8]) -> Result<TokenBridgeTransfer> {
    if payload.len() < 133 {
        bail!(
            "TokenBridge Transfer payload too short: {} bytes (expected 133)",
            payload.len()
        );
    }

    let payload_id = payload[0];
    if payload_id != 1 {
        bail!(
            "Invalid payloadID: {} (expected 1 for Transfer)",
            payload_id
        );
    }

    let amount_bytes: [u8; 32] = payload[1..33]
        .try_into()
        .context("Failed to extract amount bytes")?;
    let amount = u256_to_decimal(&amount_bytes);

    let token_address: [u8; 32] = payload[33..65]
        .try_into()
        .context("Failed to extract token address")?;

    let token_chain = u16::from_be_bytes([payload[65], payload[66]]);

    Ok(TokenBridgeTransfer {
        amount,
        token_address,
        token_chain,
    })
}

fn u256_to_decimal(bytes: &[u8; 32]) -> Decimal {
    let big_int = BigInt::from_bytes_be(num_bigint::Sign::Plus, bytes);
    Decimal::new(big_int.to_signed_bytes_be()).unwrap()
}

/// Extract VAA bytes from Wormhole TokenBridge completeTransfer* calldata.
/// Multiple method signatures exist:
/// - completeTransfer(bytes) - 0xc6878519
/// - completeTransferWithPayload(bytes) - 0xc4eb0b1b
/// - completeTransferAndUnwrapETH(bytes) - 0xff200cde
///
/// All encode the VAA as the first (and often only) parameter.
///
/// Signed-VAA header layout (stripped before returning):
///   version:         1 byte
///   guardian_set_index: 4 bytes
///   sig_count:       1 byte
///   signatures:      sig_count * 66 bytes  (each: guardian_index(1) + r(32) + s(32) + v(1))
///   payload:         remainder
///
/// Header size = 6 + sig_count * 66.
pub fn extract_vaa_from_calldata(calldata: &Bytes) -> Result<Vec<u8>> {
    if calldata.len() < 4 {
        bail!("Calldata too short: {} bytes", calldata.len());
    }

    // ABI encoding: 4-byte method selector + 32-byte offset + 32-byte length + data
    // For a single bytes parameter, offset is always 0x20 (32)
    if calldata.len() < 68 {
        bail!(
            "Calldata too short for ABI-encoded bytes: {} bytes",
            calldata.len()
        );
    }

    let length_offset = 36; // Skip 4-byte selector + 32-byte offset
                            // Length is a u256 (32 bytes), but we only need the last 4 bytes as u32
    let length_start = length_offset + 28; // Read last 4 bytes of the 32-byte length field
    let length = u32::from_be_bytes([
        calldata[length_start],
        calldata[length_start + 1],
        calldata[length_start + 2],
        calldata[length_start + 3],
    ]) as usize;

    let data_offset = length_offset + 32;
    if calldata.len() < data_offset + length {
        bail!(
            "Calldata length mismatch: declared {} bytes, available {}",
            length,
            calldata.len() - data_offset
        );
    }

    let signed_vaa = &calldata[data_offset..data_offset + length];

    // Strip the signed-VAA header to obtain the raw payload.
    // Minimum header: version(1) + guardian_set_index(4) + sig_count(1) = 6 bytes.
    if signed_vaa.len() < 6 {
        bail!(
            "Signed VAA too short for header: {} bytes",
            signed_vaa.len()
        );
    }
    let sig_count = signed_vaa[5] as usize;
    let header_len = 6 + sig_count * 66;
    if signed_vaa.len() < header_len {
        bail!(
            "Signed VAA too short for {} signatures: declared {} bytes, have {}",
            sig_count,
            header_len,
            signed_vaa.len()
        );
    }

    Ok(signed_vaa[header_len..].to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    // Build a minimal transfer payload: payloadID=1, amount=`amount_last_byte`, token_chain=`chain`.
    fn transfer_payload(amount_last_byte: u8, token_chain: u16) -> Vec<u8> {
        let mut p = vec![1u8]; // payloadID = 1
        p.extend_from_slice(&[0u8; 31]);
        p.push(amount_last_byte); // amount = amount_last_byte
        p.extend_from_slice(&[0u8; 32]); // token address
        p.extend_from_slice(&token_chain.to_be_bytes()); // token chain
        p.extend_from_slice(&[0u8; 32]); // to address
        p.extend_from_slice(&[0, 2]); // to chain = 2
        p.extend_from_slice(&[0u8; 32]); // fee
        p
    }

    // Build a signed-VAA blob: header(version=1, guardian_set=0, sig_count) +
    // `sig_count` dummy signatures (66 bytes each) + `body` as the payload.
    fn signed_vaa(sig_count: u8, body: &[u8]) -> Vec<u8> {
        let mut v = vec![
            1u8, // version
            0, 0, 0, 0,         // guardian_set_index (u32 BE)
            sig_count, // number of signatures
        ];
        // Each signature: guardian_index(1) + r(32) + s(32) + v(1) = 66 bytes
        for _ in 0..sig_count {
            v.extend_from_slice(&[0u8; 66]);
        }
        v.extend_from_slice(body);
        v
    }

    // Build ABI-encoded completeTransfer(bytes) calldata wrapping `vaa_bytes`.
    fn abi_calldata(selector: [u8; 4], vaa_bytes: &[u8]) -> Vec<u8> {
        let mut cd = selector.to_vec();
        // offset = 0x20
        cd.extend_from_slice(&[0u8; 31]);
        cd.push(32);
        // length
        let len = vaa_bytes.len() as u32;
        cd.extend_from_slice(&[0u8; 28]);
        cd.extend_from_slice(&len.to_be_bytes());
        cd.extend_from_slice(vaa_bytes);
        cd
    }

    #[test]
    fn parse_valid_transfer_payload() {
        let payload = transfer_payload(100, 1);
        let result = parse_token_bridge_transfer(&payload).unwrap();
        assert_eq!(result.token_chain, 1);
        assert_eq!(result.token_address, [0u8; 32]);
    }

    #[test]
    fn reject_invalid_payload_id() {
        let mut payload = vec![3u8]; // Invalid payloadID
        payload.extend_from_slice(&[0u8; 132]);

        let result = parse_token_bridge_transfer(&payload);
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Invalid payloadID"));
    }

    #[test]
    fn reject_short_payload() {
        let payload = vec![1u8; 50]; // Too short
        let result = parse_token_bridge_transfer(&payload);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("too short"));
    }

    // Header for 1 guardian: 6 + 1*66 = 72 bytes stripped; payload follows.
    #[test]
    fn strips_signed_vaa_header_with_one_guardian() {
        let body = transfer_payload(42, 2);
        let vaa = signed_vaa(1, &body);
        let calldata = abi_calldata([0xc6, 0x87, 0x85, 0x19], &vaa);

        let payload = extract_vaa_from_calldata(&Bytes::from(calldata)).unwrap();
        assert_eq!(payload, body, "payload after header strip must match body");
        // Confirm the returned slice is parseable as a Transfer.
        let transfer = parse_token_bridge_transfer(&payload).unwrap();
        assert_eq!(transfer.token_chain, 2);
    }

    // Header for 19 guardians (mainnet quorum): 6 + 19*66 = 1260 bytes stripped.
    #[test]
    fn strips_signed_vaa_header_with_nineteen_guardians() {
        let body = transfer_payload(7, 5);
        let vaa = signed_vaa(19, &body);
        let calldata = abi_calldata([0xc6, 0x87, 0x85, 0x19], &vaa);

        let payload = extract_vaa_from_calldata(&Bytes::from(calldata)).unwrap();
        assert_eq!(payload, body);
        let transfer = parse_token_bridge_transfer(&payload).unwrap();
        assert_eq!(transfer.token_chain, 5);
    }

    #[test]
    fn reject_vaa_with_truncated_signatures() {
        // sig_count = 2 but only 65 bytes of signature data (needs 132)
        let mut vaa = vec![1u8, 0, 0, 0, 0, 2]; // version + guardian_set + sig_count=2
        vaa.extend_from_slice(&[0u8; 65]); // one full sig missing one byte

        let calldata = abi_calldata([0xc6, 0x87, 0x85, 0x19], &vaa);
        let result = extract_vaa_from_calldata(&Bytes::from(calldata));
        assert!(result.is_err());
        let msg = result.unwrap_err().to_string();
        assert!(
            msg.contains("too short") || msg.contains("signatures"),
            "unexpected error: {msg}"
        );
    }

    #[test]
    fn reject_short_calldata() {
        let calldata = vec![0xc6, 0x87, 0x85]; // Only 3 bytes
        let result = extract_vaa_from_calldata(&Bytes::from(calldata));
        assert!(result.is_err());
    }
}
