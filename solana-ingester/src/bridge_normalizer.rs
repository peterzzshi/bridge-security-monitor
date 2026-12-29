use crate::rpc_retry::RetryableRpcClient;
use anyhow::Result;
use dex_ingester_common::DecodeOutcome;
use solana_sdk::pubkey::Pubkey;
use std::sync::Arc;

/// Per-instruction facts that every decoded Solana event carries.
pub struct InstructionFacts<'a> {
    pub slot: u64,
    pub tx_signature: String,
    pub instruction_index: usize,
    pub instruction_data: &'a [u8],
    pub block_timestamp: i64,
    pub event_timestamp: i64,
    pub fee: i64,
}

/// Token identity and Wormhole message context for the instruction being decoded.
pub struct TokenFacts<'a> {
    pub token_mint: Option<&'a Pubkey>,
    pub token_symbol: Option<&'a str>,
    pub token_decimals: Option<u8>,
    pub vaa_account: Option<&'a Pubkey>,
    pub published_message: Option<&'a crate::posted_message::PostedMessage>,
}

pub struct BridgeNormalizer {
    chain: String,
    chain_name: String,
    program_id: Pubkey,
    rpc_client: Arc<RetryableRpcClient>,
}

impl BridgeNormalizer {
    pub fn program_id(&self) -> &Pubkey {
        &self.program_id
    }
}

impl BridgeNormalizer {
    pub fn new(
        chain: String,
        chain_name: String,
        program_id: Pubkey,
        rpc_client: Arc<RetryableRpcClient>,
    ) -> Self {
        Self {
            chain,
            chain_name,
            program_id,
            rpc_client,
        }
    }

    pub async fn normalize(
        &self,
        instruction: InstructionFacts<'_>,
        token: TokenFacts<'_>,
    ) -> Result<DecodeOutcome> {
        let event_id = format!(
            "{}:{}",
            instruction.tx_signature, instruction.instruction_index
        );

        crate::bridge_decoder::decode_instruction(
            crate::bridge_decoder::DecodeParams {
                data: instruction.instruction_data,
                token_decimals: token.token_decimals,
                vaa_account: token.vaa_account,
                published_message: token.published_message,
                rpc_client: &self.rpc_client,
            },
            &crate::bridge_decoder::EventMetadata {
                event_id,
                block_number: instruction.slot as i64,
                block_timestamp: instruction.block_timestamp,
                transaction_hash: instruction.tx_signature,
                log_index: 0,
                event_timestamp: instruction.event_timestamp,
                fee: instruction.fee,
                chain: self.chain.clone(),
                chain_name: self.chain_name.clone(),
                bridge_address: self.program_id.to_string(),
                token_mint: token.token_mint.map(|m| m.to_string()),
                token_symbol: token.token_symbol.map(String::from),
            },
        )
        .await
    }
}
