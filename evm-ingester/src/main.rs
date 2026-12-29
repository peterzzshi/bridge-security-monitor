use anyhow::{Context, Result};
use dex_ingester_common::{
    DecodeOutcome, EventProcessor, FinalityBuffer, FinalityMode, Publisher, PublisherConfig,
};
use ethers::prelude::*;
use ethers::providers::Ws;
use evm_ingester::bridge_handler::BridgeHandler;
use evm_ingester::config::{Bridge, Config};
use evm_ingester::rpc_retry::RetryableProvider;
use std::sync::Arc;
use tokio::signal;
use tokio::sync::broadcast;
use tokio::task::JoinSet;
use tokio::time::Duration;
use tracing::{error, info, warn};

const SHUTDOWN_GRACE_PERIOD_SECS: u64 = 5;
const POLL_INTERVAL_SECS: u64 = 12; // Ethereum block time

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
                tracing_subscriber::EnvFilter::new("evm_ingester=info,dex_ingester_common=info")
            }),
        )
        .with_target(false)
        .init();

    info!("EVM Ingester starting...");

    if let Err(e) = run().await {
        error!("Fatal error: {:#}", e);
        std::process::exit(1);
    }

    info!("EVM Ingester shutdown complete");
    Ok(())
}

async fn run() -> Result<()> {
    let config = Config::load_from_env()?;
    info!("Configuration loaded successfully");
    info!("Monitoring {} bridges", config.bridges.len());

    let (shutdown_tx, _) = broadcast::channel::<()>(1);
    let mut tasks = JoinSet::new();

    // Spawn all bridges (parallel connection initialization)
    for bridge_config in &config.bridges {
        if let Err(e) = spawn_bridge(bridge_config, &config, &shutdown_tx, &mut tasks).await {
            error!(bridge = %bridge_config.name, "Skipping bridge: {:#}", e);
        }
    }

    info!("All bridge listeners started, waiting for shutdown signal");

    signal::ctrl_c()
        .await
        .context("failed to listen for ctrl+c")?;
    info!("Shutdown signal received");

    let _ = shutdown_tx.send(());

    let grace = Duration::from_secs(SHUTDOWN_GRACE_PERIOD_SECS);
    if tokio::time::timeout(grace, async { while tasks.join_next().await.is_some() {} })
        .await
        .is_err()
    {
        warn!("Shutdown timeout exceeded, forcing exit");
    }

    Ok(())
}

async fn spawn_bridge(
    bridge: &Bridge,
    config: &Config,
    shutdown: &broadcast::Sender<()>,
    tasks: &mut JoinSet<()>,
) -> Result<()> {
    info!(
        bridge = %bridge.name,
        protocol = %bridge.protocol.as_str(),
        address = ?bridge.address,
        chain = %bridge.chain_id,
        "Initializing bridge listener"
    );

    let provider = Arc::new(
        Provider::<Ws>::connect(bridge.rpc.expose())
            .await
            .context("failed to connect to WebSocket RPC")?,
    );

    let rpc = Arc::new(RetryableProvider::new(
        Arc::clone(&provider),
        bridge.retry.clone(),
    ));

    let publisher = Arc::new(
        Publisher::new(PublisherConfig::new(
            &config.shared,
            format!("evm-ingester/{}", bridge.chain_id),
        ))
        .context("failed to create publisher")?,
    );

    publisher
        .wait_until_ready()
        .await
        .context("Dapr sidecar never became healthy")?;

    let handler = BridgeHandler::new(
        bridge.chain_id.clone(),
        format!("{:?}", bridge.address),
        bridge.protocol,
        Arc::clone(&rpc),
        Arc::new(config.tokens.clone()),
    );

    // Use Depth(0) to publish immediately once head - confirmations is reached.
    // The polling loop already subtracts confirmations from head, so events arrive
    // already finalized.
    let processor = Arc::new(EventProcessor::new(
        Arc::new(FinalityBuffer::new(FinalityMode::Depth(0))),
        Arc::clone(&publisher),
    ));

    let bridge_name = bridge.name.clone();
    let watched_addresses = bridge.watched_addresses();
    let confirmations = bridge.confirmations;
    let polling_shutdown = shutdown.subscribe();

    tasks.spawn(async move {
        if let Err(e) = poll_logs(
            rpc,
            &watched_addresses,
            handler,
            processor,
            confirmations,
            &bridge_name,
            polling_shutdown,
        )
        .await
        {
            error!(bridge = %bridge_name, "Block polling failed: {:#}", e);
        }
    });

    Ok(())
}

/// Poll for new finalized blocks and process their logs.
/// Tracks progress per bridge to handle clean restarts without reprocessing.
async fn poll_logs<P>(
    rpc: Arc<RetryableProvider<P>>,
    addresses: &[Address],
    handler: BridgeHandler<P>,
    processor: Arc<EventProcessor>,
    confirmations: u64,
    bridge_name: &str,
    mut shutdown: broadcast::Receiver<()>,
) -> Result<()>
where
    P: Middleware + 'static,
{
    info!(bridge = %bridge_name, "Starting block polling");

    // Start from current head (fresh run only - no persistent state)
    let current_head = rpc.get_block_number().await?;

    // Start at the first block after applying confirmations, not before
    let startup_finalized = if current_head >= U64::from(confirmations) {
        current_head - U64::from(confirmations)
    } else {
        U64::from(0)
    };

    let mut next_block = startup_finalized + U64::from(1);

    info!(
        bridge = %bridge_name,
        next_block = %next_block,
        current_head = %current_head,
        confirmations = %confirmations,
        "Initial state"
    );

    let mut ticker = tokio::time::interval(Duration::from_secs(POLL_INTERVAL_SECS));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = ticker.tick() => {}
            _ = shutdown_requested(&mut shutdown) => {
                info!(bridge = %bridge_name, "Polling loop shutting down");
                break;
            }
        }

        let head = match rpc.get_block_number().await {
            Ok(h) => h,
            Err(e) => {
                warn!(bridge = %bridge_name, "Failed to fetch head: {:#}", e);
                continue;
            }
        };

        if head < U64::from(confirmations) {
            continue;
        }

        let finalized_head = head - U64::from(confirmations);

        if next_block > finalized_head {
            // No new finalized blocks
            continue;
        }

        // Fetch logs for the range [next_block, finalized_head]
        let filter = Filter::new()
            .address(addresses.to_vec())
            .from_block(next_block)
            .to_block(finalized_head);

        let logs = match rpc.get_logs(&filter).await {
            Ok(logs) => logs,
            Err(e) => {
                warn!(
                    bridge = %bridge_name,
                    from = %next_block,
                    to = %finalized_head,
                    "Failed to fetch logs: {:#}", e
                );
                continue;
            }
        };

        info!(
            bridge = %bridge_name,
            from = %next_block,
            to = %finalized_head,
            count = logs.len(),
            "Fetched logs"
        );

        // Process each log with canonical block hash verification.
        // Group logs by block number to minimize RPC calls.
        // BTreeMap gives ascending block order so the cursor advances monotonically.
        let mut logs_by_block: std::collections::BTreeMap<u64, Vec<Log>> =
            std::collections::BTreeMap::new();

        for log in logs {
            if let Some(block_num) = log.block_number {
                logs_by_block
                    .entry(block_num.as_u64())
                    .or_default()
                    .push(log);
            } else {
                warn!(bridge = %bridge_name, "Log missing block number, skipping");
            }
        }

        // Track the highest fully-processed block so the cursor advances only
        // past blocks where every log was handled without a fatal error.
        let mut highest_processed: Option<u64> = None;

        for (block_num, block_logs) in &logs_by_block {
            let block_num = *block_num;
            // Fetch canonical block hash for this block number. A fetch failure holds the
            // cursor before this block so the next poll refetches its logs.
            let canonical_hash = match rpc.get_block(U64::from(block_num)).await {
                Ok(Some(block)) => block.hash,
                Ok(None) => {
                    warn!(
                        bridge = %bridge_name,
                        block = block_num,
                        "Block not found; holding cursor so the block is retried"
                    );
                    break;
                }
                Err(e) => {
                    warn!(
                        bridge = %bridge_name,
                        block = block_num,
                        "Failed to fetch canonical block hash; holding cursor so the block is retried: {:#}",
                        e
                    );
                    break;
                }
            };

            // A block counts as fully processed only when every log in it was handled
            // without an error. NotReported and DataLost describe the log itself and are
            // recorded as losses, not retried; a decode or fetch error is retried.
            let mut block_failed = false;

            for log in block_logs.iter().cloned() {
                match handler.process_log(log, canonical_hash).await {
                    Ok(DecodeOutcome::Decoded(event)) => {
                        // Process through finality buffer and publish immediately if confirmed
                        processor.process(*event, None, bridge_name).await;
                    }
                    Ok(DecodeOutcome::NotReported) => {}
                    Ok(DecodeOutcome::DataLost(reason)) => {
                        warn!(bridge = %bridge_name, "Bridge event lost: {}", reason);
                    }
                    Err(e) => {
                        warn!(
                            bridge = %bridge_name,
                            block = block_num,
                            "Failed to decode log; holding cursor so the block is retried: {:#}",
                            e
                        );
                        block_failed = true;
                    }
                }
            }

            if block_failed {
                // Later blocks keep their logs for the next poll: the cursor must never
                // step past an unprocessed block or those logs would be skipped for good.
                break;
            }

            highest_processed = Some(block_num);
        }

        // Advance the cursor only past fully-processed blocks. When any block in the
        // range failed, the cursor stays before it so its logs are refetched next poll.
        next_block = match highest_processed {
            Some(last) => U64::from(last) + U64::from(1),
            // The range produced no logs to group: nothing to reprocess.
            None if logs_by_block.is_empty() => finalized_head + U64::from(1),
            None => next_block,
        };
    }

    info!(bridge = %bridge_name, next_block = %next_block, "Polling stopped");
    Ok(())
}

async fn shutdown_requested(shutdown: &mut broadcast::Receiver<()>) {
    loop {
        match shutdown.recv().await {
            Ok(()) | Err(broadcast::error::RecvError::Closed) => return,
            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                warn!(skipped, "Shutdown channel lagged");
            }
        }
    }
}
