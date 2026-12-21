use crate::bridge_decoder::BridgeProtocol;
use crate::bridge_normalizer::BridgeNormalizer;
use crate::config::Token;
use crate::rpc_retry::RetryableProvider;
use anyhow::{Context, Result};
use dex_ingester_common::DecodeOutcome;
use ethers::prelude::*;
use ethers::types::Log;
use lru::LruCache;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::RwLock;

const BLOCK_TIMESTAMP_CACHE_SIZE: usize = 128;

/// ERC20 Transfer event signature: keccak256("Transfer(address,address,uint256)")
const ERC20_TRANSFER_TOPIC: H256 = H256([
    0xdd, 0xf2, 0x52, 0xad, 0x1b, 0xe2, 0xc8, 0x9b, 0x69, 0xc2, 0xb0, 0x68, 0xfc, 0x37, 0x8d, 0xaa,
    0x95, 0x2b, 0xa7, 0xf1, 0x63, 0xc4, 0xa1, 0x16, 0x28, 0xf5, 0x5a, 0x4d, 0xf5, 0x23, 0xb3, 0xef,
]);

pub struct BridgeHandler<P: Middleware> {
    normalizer: BridgeNormalizer,
    rpc: Arc<RetryableProvider<P>>,
    block_timestamps: Arc<RwLock<LruCache<H256, i64>>>,
    tokens: Arc<BTreeMap<Address, Token>>,
}

impl<P: Middleware + 'static> BridgeHandler<P> {
    pub fn new(
        chain_id: String,
        bridge_address: String,
        protocol: BridgeProtocol,
        rpc: Arc<RetryableProvider<P>>,
        tokens: Arc<BTreeMap<Address, Token>>,
    ) -> Self {
        Self {
            normalizer: BridgeNormalizer::new(chain_id, bridge_address, protocol),
            rpc,
            block_timestamps: Arc::new(RwLock::new(LruCache::new(
                NonZeroUsize::new(BLOCK_TIMESTAMP_CACHE_SIZE).unwrap(),
            ))),
            tokens,
        }
    }

    pub async fn process_log(&self, log: Log, expected_block_hash: Option<H256>) -> Result<DecodeOutcome> {
        let block_number = log.block_number.context("log missing block number")?;
        let log_block_hash = log.block_hash.context("log missing block hash")?;

        // Verify canonical chain: if we know the expected hash, the log must match
        if let Some(expected) = expected_block_hash {
            if log_block_hash != expected {
                return Err(anyhow::anyhow!(
                    "log block hash mismatch: expected {:?}, got {:?} (reorg detected)",
                    expected,
                    log_block_hash
                ));
            }
        }

        let block_timestamp = self.fetch_block_timestamp_by_hash(log_block_hash, block_number).await?;

        let transaction_hash = log
            .transaction_hash
            .context("log missing transaction hash")?;

        let (gas_used, gas_price, token_address, transaction_input) =
            self.fetch_receipt_data(transaction_hash).await?;

        // Look up token metadata from config
        let token_symbol = token_address
            .as_ref()
            .and_then(|addr| self.tokens.get(addr))
            .map(|token| token.symbol.clone());

        let event_timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .context("system clock returned time before UNIX_EPOCH")?
            .as_secs() as i64;

        self.normalizer
            .normalize(
                log,
                block_timestamp,
                event_timestamp,
                gas_used,
                gas_price,
                token_address.as_ref(),
                token_symbol.as_deref(),
                transaction_input.as_ref(),
            )
            .inspect_err(|e| {
                tracing::warn!(
                    bridge = %self.normalizer.bridge_address(),
                    tx = ?transaction_hash,
                    "Failed to normalize bridge log: {:#}",
                    e
                );
            })
    }

    async fn fetch_block_timestamp_by_hash(&self, block_hash: H256, block_number: U64) -> Result<i64> {
        {
            let mut cache = self.block_timestamps.write().await;
            if let Some(&timestamp) = cache.get(&block_hash) {
                return Ok(timestamp);
            }
        }

        let block = self
            .rpc
            .get_block(block_number)
            .await
            .context("failed to fetch block")?
            .context("block not found")?;

        if block.hash != Some(block_hash) {
            anyhow::bail!(
                "block {} has hash {:?} but expected {:?} (reorg detected)",
                block_number,
                block.hash,
                block_hash
            );
        }

        let timestamp = block.timestamp.as_u64() as i64;

        {
            let mut cache = self.block_timestamps.write().await;
            cache.put(block_hash, timestamp);
        }

        Ok(timestamp)
    }

    async fn fetch_receipt_data(
        &self,
        transaction_hash: ethers::types::H256,
    ) -> Result<(i64, String, Option<H160>, Option<Bytes>)> {
        let receipt = self
            .rpc
            .get_transaction_receipt(transaction_hash)
            .await
            .context("failed to fetch transaction receipt")?
            .context("receipt not found")?;

        let gas_used = receipt.gas_used.map(|g| g.as_u64() as i64).unwrap_or(0);
        let gas_price = receipt
            .effective_gas_price
            .map(|p| p.to_string())
            .unwrap_or_else(|| "0".to_string());

        let token_address = receipt
            .logs
            .iter()
            .find(|log| log.topics.first() == Some(&ERC20_TRANSFER_TOPIC))
            .map(|log| log.address);

        // Fetch transaction input for VAA parsing
        let transaction_input = self
            .rpc
            .inner()
            .get_transaction(transaction_hash)
            .await
            .context("failed to fetch transaction")?
            .map(|tx| tx.input);

        Ok((gas_used, gas_price, token_address, transaction_input))
    }
}
