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

/// Block timestamp plus the transaction hashes it was observed with, keyed by block hash.
type BlockTimestampCache = LruCache<H256, (i64, Vec<H256>)>;

/// ERC20 Transfer event signature: keccak256("Transfer(address,address,uint256)")
const ERC20_TRANSFER_TOPIC: H256 = H256([
    0xdd, 0xf2, 0x52, 0xad, 0x1b, 0xe2, 0xc8, 0x9b, 0x69, 0xc2, 0xb0, 0x68, 0xfc, 0x37, 0x8d, 0xaa,
    0x95, 0x2b, 0xa7, 0xf1, 0x63, 0xc4, 0xa1, 0x16, 0x28, 0xf5, 0x5a, 0x4d, 0xf5, 0x23, 0xb3, 0xef,
]);

pub struct BridgeHandler<P: Middleware> {
    normalizer: BridgeNormalizer,
    rpc: Arc<RetryableProvider<P>>,
    block_timestamps: Arc<RwLock<BlockTimestampCache>>,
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
            block_timestamps: Arc::new(RwLock::new(BlockTimestampCache::new(
                NonZeroUsize::new(BLOCK_TIMESTAMP_CACHE_SIZE).unwrap(),
            ))),
            tokens,
        }
    }

    pub async fn process_log(
        &self,
        log: Log,
        expected_block_hash: Option<H256>,
    ) -> Result<DecodeOutcome> {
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

        let transaction_hash = log
            .transaction_hash
            .context("log missing transaction hash")?;

        let (block_timestamp, block_tx_hashes) = self
            .fetch_block_timestamp_by_hash(log_block_hash, block_number)
            .await?;

        // Verify the log's transaction hash is in the canonical block's transaction list.
        // A log that references a transaction absent from the block it claims to be in
        // indicates a reorg or a malformed RPC response.
        if !block_tx_hashes.is_empty() && !block_tx_hashes.contains(&transaction_hash) {
            // Refetch the block to guard against a stale cache entry, then reverify.
            {
                let mut cache = self.block_timestamps.write().await;
                cache.pop(&log_block_hash);
            }
            let (_, fresh_tx_hashes) = self
                .fetch_block_timestamp_by_hash(log_block_hash, block_number)
                .await?;
            if !fresh_tx_hashes.is_empty() && !fresh_tx_hashes.contains(&transaction_hash) {
                anyhow::bail!(
                    "transaction {:?} not found in block {} after refetch (reorg detected)",
                    transaction_hash,
                    block_number
                );
            }
        }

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
                crate::bridge_normalizer::EventFacts {
                    block_timestamp,
                    event_timestamp,
                    gas_used,
                    gas_price,
                },
                crate::bridge_normalizer::TokenFacts {
                    token_address: token_address.as_ref(),
                    token_symbol: token_symbol.as_deref(),
                    transaction_input: transaction_input.as_ref(),
                },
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

    async fn fetch_block_timestamp_by_hash(
        &self,
        block_hash: H256,
        block_number: U64,
    ) -> Result<(i64, Vec<H256>)> {
        {
            let mut cache = self.block_timestamps.write().await;
            if let Some(entry) = cache.get(&block_hash) {
                return Ok(entry.clone());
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

        // Narrowing the U256 timestamp with `as_u64()` silently truncates, so the range is
        // checked before the cast: a timestamp above u64::MAX must fail loudly, not wrap.
        if block.timestamp > U256::from(u64::MAX) {
            anyhow::bail!(
                "block {} timestamp {:?} exceeds u64 range",
                block_number,
                block.timestamp
            );
        }
        let timestamp_u64 = block.timestamp.as_u64();

        // Reject zero and timestamps that would overflow when converted to milliseconds
        // Long.MAX_VALUE / 1000 = 9223372036854775 seconds (approximately year 292278994)
        const MAX_SAFE_SECONDS: u64 = 9_223_372_036_854_775;

        if timestamp_u64 == 0 {
            anyhow::bail!("block {} has zero timestamp", block_number);
        }

        if timestamp_u64 > MAX_SAFE_SECONDS {
            anyhow::bail!(
                "block {} timestamp {} exceeds maximum safe value {}",
                block_number,
                timestamp_u64,
                MAX_SAFE_SECONDS
            );
        }

        let timestamp = timestamp_u64 as i64;
        let tx_hashes = block.transactions.clone();

        {
            let mut cache = self.block_timestamps.write().await;
            cache.put(block_hash, (timestamp, tx_hashes.clone()));
        }

        Ok((timestamp, tx_hashes))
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

        // Identify the bridge contract address so we can require that the ERC-20 Transfer
        // log involves it. The bridge address stored on the normalizer is a checksummed hex
        // string; parse it back to H160 for comparison. If parsing fails (misconfiguration)
        // we fall back to the heuristic rather than hard-failing.
        let bridge_addr: Option<H160> = self.normalizer.bridge_address().parse().ok();

        // Select the ERC-20 Transfer log whose `from` or `to` matches the bridge address.
        // This rejects unrelated DEX-swap transfers that may precede the actual bridge
        // transfer in the same receipt. When the bridge address is not parseable, or no
        // matching log is found, fall back to the last Transfer log as before.
        let token_address = if let Some(bridge) = bridge_addr {
            let bridge_match = receipt.logs.iter().find(|log| {
                if log.topics.first() != Some(&ERC20_TRANSFER_TOPIC) {
                    return false;
                }
                // topics[1] = from (padded H256), topics[2] = to (padded H256)
                let from_matches = log
                    .topics
                    .get(1)
                    .is_some_and(|t| H160::from_slice(&t.as_bytes()[12..]) == bridge);
                let to_matches = log
                    .topics
                    .get(2)
                    .is_some_and(|t| H160::from_slice(&t.as_bytes()[12..]) == bridge);
                from_matches || to_matches
            });

            if bridge_match.is_none() {
                tracing::warn!(
                    tx = ?transaction_hash,
                    bridge = %self.normalizer.bridge_address(),
                    "no ERC-20 Transfer log involving the bridge address found in receipt"
                );
            }

            bridge_match
                .or_else(|| {
                    receipt
                        .logs
                        .iter()
                        .rev()
                        .find(|log| log.topics.first() == Some(&ERC20_TRANSFER_TOPIC))
                })
                .map(|log| log.address)
        } else {
            receipt
                .logs
                .iter()
                .rev()
                .find(|log| log.topics.first() == Some(&ERC20_TRANSFER_TOPIC))
                .map(|log| log.address)
        };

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
