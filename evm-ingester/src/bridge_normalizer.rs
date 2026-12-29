use crate::bridge_decoder::BridgeProtocol;
use anyhow::{Context, Result};
use dex_ingester_common::DecodeOutcome;
use ethers::types::{Address, Bytes, Log};

/// Facts from the block and receipt that every decoded event carries.
pub struct EventFacts {
    pub block_timestamp: i64,
    pub event_timestamp: i64,
    pub gas_used: i64,
    pub gas_price: String,
}

/// Token identity plus the raw calldata the decoder needs for VAA-based unlock decoding.
pub struct TokenFacts<'a> {
    pub token_address: Option<&'a Address>,
    pub token_symbol: Option<&'a str>,
    pub transaction_input: Option<&'a Bytes>,
}

pub struct BridgeNormalizer {
    chain_id: String,
    bridge_address: String,
    protocol: BridgeProtocol,
}

impl BridgeNormalizer {
    pub fn bridge_address(&self) -> &str {
        &self.bridge_address
    }
}

impl BridgeNormalizer {
    pub fn new(chain_id: String, bridge_address: String, protocol: BridgeProtocol) -> Self {
        Self {
            chain_id,
            bridge_address,
            protocol,
        }
    }

    pub fn normalize(
        &self,
        log: Log,
        event: EventFacts,
        token: TokenFacts<'_>,
    ) -> Result<DecodeOutcome> {
        let block_number = log.block_number.context("log missing block number")?;
        let transaction_hash = log
            .transaction_hash
            .context("log missing transaction hash")?;
        let log_index = log.log_index.context("log missing log index")?;

        let event_id = format!("{:?}:{}", transaction_hash, log_index);

        crate::bridge_decoder::decode(
            crate::bridge_decoder::DecodeParams {
                log: &log,
                protocol: self.protocol,
                bridge_address: self.bridge_address.clone(),
                transaction_input: token.transaction_input,
            },
            &crate::bridge_decoder::EventMetadata {
                event_id,
                block_number: block_number.as_u64() as i64,
                block_timestamp: event.block_timestamp,
                transaction_hash,
                log_index: log_index.as_u32() as i32,
                event_timestamp: event.event_timestamp,
                gas_used: event.gas_used,
                gas_price: event.gas_price,
                chain: self.chain_id.clone(),
                chain_name: "Ethereum".to_string(),
                token: token
                    .token_address
                    .map(|addr| format!("{:?}", addr))
                    .unwrap_or_default(),
                token_symbol: token.token_symbol.map(String::from),
            },
        )
    }
}
