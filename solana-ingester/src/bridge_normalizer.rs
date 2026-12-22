use crate::rpc_retry::RetryableRpcClient;
use anyhow::Result;
use dex_ingester_common::DecodeOutcome;
use solana_sdk::pubkey::Pubkey;
use std::sync::Arc;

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
        slot: u64,
        tx_signature: String,
        instruction_index: usize,
        instruction_data: &[u8],
        block_timestamp: i64,
        event_timestamp: i64,
        fee: i64,
        token_mint: Option<&Pubkey>,
        token_symbol: Option<&str>,
        token_decimals: Option<u8>,
        vaa_account: Option<&Pubkey>,
        published_message: Option<&crate::posted_message::PostedMessage>,
    ) -> Result<DecodeOutcome> {
        let event_id = format!("{}:{}", tx_signature, instruction_index);

        crate::bridge_decoder::decode_instruction(
            crate::bridge_decoder::DecodeParams {
                data: instruction_data,
                token_decimals,
                vaa_account,
                published_message,
                rpc_client: &self.rpc_client,
            },
            &crate::bridge_decoder::EventMetadata {
                event_id,
                block_number: slot as i64,
                block_timestamp,
                transaction_hash: tx_signature,
                log_index: 0,
                event_timestamp,
                fee,
                chain: self.chain.clone(),
                chain_name: self.chain_name.clone(),
                bridge_address: self.program_id.to_string(),
                token_mint: token_mint.map(|m| m.to_string()),
                token_symbol: token_symbol.map(String::from),
            },
        )
        .await
    }
}
