use crate::rpc_retry::RetryableRpcClient;
use anyhow::{Context, Result};
use apache_avro::Decimal;
use dex_ingester_common::{
    native_amount, wormhole_payload_amount, BridgeSupplyEvent, BridgeTransferEvent, DecodeOutcome,
    Event, SupplyOperation, TransferDirection,
};
use num_bigint::BigInt;
use solana_sdk::pubkey::Pubkey;
use std::convert::TryInto;

pub struct DecodeParams<'a> {
    pub data: &'a [u8],
    pub token_decimals: Option<u8>,
    pub vaa_account: Option<&'a Pubkey>,
    pub published_message: Option<&'a crate::posted_message::PostedMessage>,
    pub rpc_client: &'a RetryableRpcClient,
}

pub struct EventMetadata {
    pub event_id: String,
    pub block_number: i64,
    pub block_timestamp: i64,
    pub transaction_hash: String,
    pub log_index: i32,
    pub event_timestamp: i64,
    pub fee: i64,
    pub chain: String,
    pub chain_name: String,
    pub bridge_address: String,
    pub token_mint: Option<String>,
    pub token_symbol: Option<String>,
}

fn u64_to_decimal(value: u64) -> Decimal {
    let big_int = BigInt::from(value);
    Decimal::new(big_int.to_signed_bytes_be()).expect("valid decimal bytes")
}

// A TransferNative/TransferWrapped instruction body, with the discriminator already stripped:
// nonce:u32 | amount:u64 | fee:u64 | target_address:[u8;32] | target_chain:u16
const TRANSFER_AMOUNT_RANGE: std::ops::Range<usize> = 4..12;
const TRANSFER_TARGET_CHAIN_RANGE: std::ops::Range<usize> = 52..54;

fn transfer_amount(data: &[u8]) -> Result<u64> {
    Ok(u64::from_le_bytes(
        data.get(TRANSFER_AMOUNT_RANGE)
            .context("instruction data too short for amount")?
            .try_into()?,
    ))
}

fn transfer_target_chain(data: &[u8]) -> Result<u16> {
    Ok(u16::from_le_bytes(
        data.get(TRANSFER_TARGET_CHAIN_RANGE)
            .context("instruction data too short for target_chain")?
            .try_into()?,
    ))
}

/// Reads `target_chain` from instruction data that still carries its 1-byte discriminator, so
/// callers that hold the raw instruction (the handler, selecting a published message) and callers
/// that hold the stripped body cannot disagree on the offset.
pub(crate) fn transfer_target_chain_with_discriminator(data: &[u8]) -> Result<u16> {
    let body = data
        .get(1..)
        .context("instruction data is only a discriminator")?;
    transfer_target_chain(body)
}

pub async fn decode_instruction(
    params: DecodeParams<'_>,
    metadata: &EventMetadata,
) -> Result<DecodeOutcome> {
    if params.data.is_empty() {
        // An instruction with no discriminator is not one of the four transfers.
        return Ok(DecodeOutcome::NotReported);
    }

    let discriminator = params.data[0];
    let data = &params.data[1..];

    tracing::info!(
        discriminator,
        tx = %metadata.transaction_hash,
        data = ?params.data,
        "raw Solana instruction"
    );

    match discriminator {
        // TransferNative (5): outgoing lock. Amount and target_chain from instruction data.
        // Borsh layout: nonce:u32 | amount:u64 | fee:u64 | target_address:[u8;32] | target_chain:u16
        5 => {
            let amount = transfer_amount(data)?;
            let destination_chain = transfer_target_chain(data)?;
            let raw_amount = u64_to_decimal(amount);
            // The instruction amount is in the mint's own base units, so it needs the token's
            // decimals to reach the shared 18-decimal scale. Without them the event is dropped
            // rather than emitted at a scale no other leg will match.
            let Some(decimals) = params.token_decimals else {
                return Ok(DecodeOutcome::DataLost(format!(
                    "no decimals configured for the lock token mint (tx {})",
                    metadata.transaction_hash
                )));
            };
            let normalized_amount = native_amount(raw_amount, decimals);
            let message_hash = params.published_message.map(|m| m.message_hash());
            let sequence_number = params.published_message.map(|m| m.sequence as i64);

            Ok(DecodeOutcome::Decoded(Box::new(Event::Transfer(
                BridgeTransferEvent {
                    event_id: metadata.event_id.clone(),
                    block_number: metadata.block_number,
                    block_timestamp: metadata.block_timestamp,
                    transaction_hash: metadata.transaction_hash.clone(),
                    log_index: metadata.log_index,
                    chain: metadata.chain.clone(),
                    chain_name: metadata.chain_name.clone(),
                    bridge_address: metadata.bridge_address.clone(),
                    protocol: "wormhole".to_string(),
                    direction: TransferDirection::Lock,
                    gas_used: metadata.fee,
                    gas_price: "0".to_string(),
                    event_timestamp: metadata.event_timestamp,
                    sender: "".to_string(),
                    recipient: "".to_string(),
                    token: metadata.token_mint.clone().unwrap_or_default(),
                    token_symbol: metadata.token_symbol.clone(),
                    amount: normalized_amount,
                    destination_chain: Some(format!("wormhole:{}", destination_chain)),
                    source_chain: None,
                    message_hash,
                    sequence_number,
                },
            ))))
        }
        // TransferWrapped (4): outgoing burn of wrapped tokens on source chain.
        // Borsh layout: nonce:u32 | amount:u64 | fee:u64 | target_address:[u8;32] | target_chain:u16
        4 => {
            let amount = transfer_amount(data)?;
            let raw_amount = u64_to_decimal(amount);
            let Some(decimals) = params.token_decimals else {
                return Ok(DecodeOutcome::DataLost(format!(
                    "no decimals configured for the burn token mint (tx {})",
                    metadata.transaction_hash
                )));
            };
            let normalized_amount = native_amount(raw_amount, decimals);

            Ok(DecodeOutcome::Decoded(Box::new(Event::Supply(
                BridgeSupplyEvent {
                    event_id: metadata.event_id.clone(),
                    block_number: metadata.block_number,
                    block_timestamp: metadata.block_timestamp,
                    transaction_hash: metadata.transaction_hash.clone(),
                    log_index: metadata.log_index,
                    chain: metadata.chain.clone(),
                    chain_name: metadata.chain_name.clone(),
                    bridge_address: metadata.bridge_address.clone(),
                    protocol: "wormhole".to_string(),
                    operation: SupplyOperation::Burn,
                    gas_used: metadata.fee,
                    gas_price: "0".to_string(),
                    event_timestamp: metadata.event_timestamp,
                    recipient: "".to_string(),
                    wrapped_token: metadata.token_mint.clone().unwrap_or_default(),
                    wrapped_token_symbol: metadata.token_symbol.clone(),
                    amount: normalized_amount,
                    source_chain: None,
                    message_hash: params.published_message.map(|m| m.message_hash()),
                    sequence_number: params.published_message.map(|m| m.sequence as i64),
                },
            ))))
        }
        // CompleteNative (2): incoming unlock. Amount is in the VAA account, not instruction bytes.
        2 => {
            let Some(vaa_pubkey) = params.vaa_account else {
                return Ok(DecodeOutcome::DataLost(format!(
                    "no VAA account on CompleteNative unlock (tx {})",
                    metadata.transaction_hash
                )));
            };
            let (header, transfer) =
                match crate::vaa_parser::fetch_and_parse_vaa(params.rpc_client.inner(), vaa_pubkey)
                    .await
                {
                    Ok(parsed) => parsed,
                    Err(e) => {
                        return Ok(DecodeOutcome::DataLost(format!(
                            "failed to fetch or parse VAA {vaa_pubkey} for unlock: {e:#}"
                        )))
                    }
                };
            let message_hash = format!(
                "{}:{}:{}",
                header.emitter_chain,
                hex::encode(header.emitter_address),
                header.sequence
            );
            // VAA amounts are 8-decimal whatever the token, so no token decimals are involved.
            let amount = wormhole_payload_amount(transfer.amount);

            Ok(DecodeOutcome::Decoded(Box::new(Event::Transfer(
                BridgeTransferEvent {
                    event_id: metadata.event_id.clone(),
                    block_number: metadata.block_number,
                    block_timestamp: metadata.block_timestamp,
                    transaction_hash: metadata.transaction_hash.clone(),
                    log_index: metadata.log_index,
                    chain: metadata.chain.clone(),
                    chain_name: metadata.chain_name.clone(),
                    bridge_address: metadata.bridge_address.clone(),
                    protocol: "wormhole".to_string(),
                    direction: TransferDirection::Unlock,
                    gas_used: metadata.fee,
                    gas_price: "0".to_string(),
                    event_timestamp: metadata.event_timestamp,
                    sender: "".to_string(),
                    recipient: "".to_string(),
                    token: metadata.token_mint.clone().unwrap_or_default(),
                    token_symbol: metadata.token_symbol.clone(),
                    amount,
                    destination_chain: None,
                    source_chain: Some(format!("wormhole:{}", header.emitter_chain)),
                    message_hash: Some(message_hash),
                    sequence_number: Some(header.sequence as i64),
                },
            ))))
        }
        // CompleteWrapped (3): incoming mint. Amount is in the VAA account, not instruction bytes.
        3 => {
            let Some(vaa_pubkey) = params.vaa_account else {
                return Ok(DecodeOutcome::DataLost(format!(
                    "no VAA account on CompleteWrapped mint (tx {})",
                    metadata.transaction_hash
                )));
            };
            let (header, transfer) =
                match crate::vaa_parser::fetch_and_parse_vaa(params.rpc_client.inner(), vaa_pubkey)
                    .await
                {
                    Ok(parsed) => parsed,
                    Err(e) => {
                        return Ok(DecodeOutcome::DataLost(format!(
                            "failed to fetch or parse VAA {vaa_pubkey} for mint: {e:#}"
                        )))
                    }
                };
            let message_hash = format!(
                "{}:{}:{}",
                header.emitter_chain,
                hex::encode(header.emitter_address),
                header.sequence
            );
            // VAA amounts are 8-decimal whatever the token, so no token decimals are involved.
            let amount = wormhole_payload_amount(transfer.amount);

            Ok(DecodeOutcome::Decoded(Box::new(Event::Supply(
                BridgeSupplyEvent {
                    event_id: metadata.event_id.clone(),
                    block_number: metadata.block_number,
                    block_timestamp: metadata.block_timestamp,
                    transaction_hash: metadata.transaction_hash.clone(),
                    log_index: metadata.log_index,
                    chain: metadata.chain.clone(),
                    chain_name: metadata.chain_name.clone(),
                    bridge_address: metadata.bridge_address.clone(),
                    protocol: "wormhole".to_string(),
                    operation: SupplyOperation::Mint,
                    gas_used: metadata.fee,
                    gas_price: "0".to_string(),
                    event_timestamp: metadata.event_timestamp,
                    recipient: "".to_string(),
                    wrapped_token: metadata.token_mint.clone().unwrap_or_default(),
                    wrapped_token_symbol: metadata.token_symbol.clone(),
                    amount,
                    source_chain: Some(format!("wormhole:{}", header.emitter_chain)),
                    message_hash: Some(message_hash),
                    sequence_number: Some(header.sequence as i64),
                },
            ))))
        }
        _ => Ok(DecodeOutcome::NotReported),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 100 WETH on Solana is an 8-decimal mint.
    const TARGET_DECIMALS: u8 = 8;
    const WETH_BASE_UNITS: u64 = 10_000_000_000;
    /// The same 100 WETH at the 18 decimals every consumer compares on.
    const WETH_EIGHTEEN_DECIMALS: u128 = 100_000_000_000_000_000_000;

    /// Use a target address whose last two bytes are non-zero: reading `target_chain` at the
    /// wrong offset then yields a plausible-looking chain instead of a zero, which is how the
    /// original off-by-one went unnoticed.
    fn transfer_instruction(discriminator: u8, amount: u64, target_chain: u16) -> Vec<u8> {
        let mut body = vec![0u8; 54];
        body[0..4].copy_from_slice(&7u32.to_le_bytes());
        body[4..12].copy_from_slice(&amount.to_le_bytes());
        body[12..20].copy_from_slice(&0u64.to_le_bytes());
        body[20..52].copy_from_slice(&[0xAAu8; 32]);
        body[52..54].copy_from_slice(&target_chain.to_le_bytes());

        let mut instruction = vec![discriminator];
        instruction.extend_from_slice(&body);
        instruction
    }

    #[test]
    fn reads_amount_and_target_chain_from_the_stripped_body() {
        let instruction = transfer_instruction(5, WETH_BASE_UNITS, 2);
        let body = &instruction[1..];

        assert_eq!(transfer_amount(body).expect("amount"), WETH_BASE_UNITS);
        assert_eq!(transfer_target_chain(body).expect("target chain"), 2);
    }

    /// The handler holds the un-stripped instruction. Reading `[52..54]` there returns the tail of
    /// `target_address`, so the two callers must share one offset definition.
    #[test]
    fn unstripped_instruction_selects_the_same_target_chain() {
        let instruction = transfer_instruction(5, WETH_BASE_UNITS, 2);

        assert_eq!(
            transfer_target_chain_with_discriminator(&instruction).expect("target chain"),
            2
        );
        assert_eq!(
            u16::from_le_bytes([instruction[52], instruction[53]]),
            0x02AA,
            "the old offset must be demonstrably wrong on this fixture"
        );
    }

    #[test]
    fn eight_decimal_burn_amount_lands_on_the_same_scale_as_the_evm_lock() {
        let instruction = transfer_instruction(4, WETH_BASE_UNITS, 2);
        let amount = native_amount(u64_to_decimal(WETH_BASE_UNITS), TARGET_DECIMALS);

        assert_eq!(
            transfer_amount(&instruction[1..]).expect("amount"),
            WETH_BASE_UNITS
        );
        assert_eq!(
            amount,
            Decimal::new(BigInt::from(WETH_EIGHTEEN_DECIMALS).to_signed_bytes_be())
                .expect("valid decimal bytes")
        );
    }

    #[test]
    fn truncated_body_reports_which_field_is_missing() {
        let body = vec![0u8; 20];

        let error = transfer_target_chain(&body).expect_err("too short");
        assert!(error.to_string().contains("target_chain"));
    }
}
