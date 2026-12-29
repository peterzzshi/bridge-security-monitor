use crate::bridge_normalizer::BridgeNormalizer;
use crate::config::Token;
use crate::rpc_retry::RetryableRpcClient;
use anyhow::{bail, Context, Result};
use dex_ingester_common::{DecodeOutcome, Event};
use solana_sdk::pubkey::Pubkey;
use solana_sdk::signature::Signature;
use solana_transaction_status::UiInstruction;
use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::warn;

pub struct BridgeHandler {
    normalizer: BridgeNormalizer,
    rpc_client: Arc<RetryableRpcClient>,
    tokens: Arc<BTreeMap<Pubkey, Token>>,
}

impl BridgeHandler {
    pub fn new(
        chain_id: String,
        chain_name: String,
        program_id: String,
        rpc_client: Arc<RetryableRpcClient>,
        tokens: Arc<BTreeMap<Pubkey, Token>>,
    ) -> Self {
        let program_id = Pubkey::from_str(&program_id).expect("valid program_id");
        Self {
            normalizer: BridgeNormalizer::new(chain_id, chain_name, program_id, rpc_client.clone()),
            rpc_client,
            tokens,
        }
    }

    #[expect(dead_code)]
    pub fn program_id(&self) -> &Pubkey {
        self.normalizer.program_id()
    }

    pub async fn handle(&self, signature: Signature) -> Result<Vec<Event>> {
        let tx = self.rpc_client.get_transaction(signature).await?;

        let slot = tx.slot;
        let block_timestamp = match tx.block_time {
            Some(ts) if ts > 0 => ts,
            Some(ts) => bail!("slot {} has invalid block_time {}", slot, ts),
            None => bail!("slot {} missing block_time", slot),
        };

        let event_timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .context("system clock returned time before UNIX_EPOCH")?
            .as_secs() as i64;

        let Some(meta) = tx.transaction.meta else {
            return Ok(vec![]);
        };

        if meta.err.is_some() {
            return Ok(vec![]);
        };

        let fee = meta.fee as i64;

        // Lock-side instructions do not carry the sequence: the core program assigns it when it
        // publishes the message, which is only visible in the transaction's logs.
        let program_id = *self.normalizer.program_id();
        let published = crate::posted_message::collect(
            &meta.log_messages.unwrap_or(Vec::new()),
            program_id.as_array(),
        );

        let Some(tx_data) = tx.transaction.transaction.decode() else {
            // The transaction exists and succeeded, but cannot be read: its instructions are
            // lost. Reporting that as an empty result would hide real data loss.
            bail!("failed to decode transaction {}", signature);
        };

        // Build the full account table: static keys first, then ALT-loaded addresses.
        // ALT accounts are only present when the transaction used address lookup tables;
        // the fields are empty vecs for legacy transactions, so the extend is always safe.
        let static_keys: Vec<Pubkey> = tx_data.message.static_account_keys().to_vec();
        let writable: Vec<Pubkey> = meta
            .loaded_addresses
            .as_ref()
            .map(|la| {
                la.writable
                    .iter()
                    .filter_map(|s| Pubkey::from_str(s).ok())
                    .collect()
            })
            .unwrap_or_default();
        let readonly: Vec<Pubkey> = meta
            .loaded_addresses
            .as_ref()
            .map(|la| {
                la.readonly
                    .iter()
                    .filter_map(|s| Pubkey::from_str(s).ok())
                    .collect()
            })
            .unwrap_or_default();
        let mut account_keys: Vec<Pubkey> = static_keys;
        account_keys.extend(writable);
        account_keys.extend(readonly);

        // Token mints touched by the transaction, from the post-balances snapshot.
        let post_token_mints: Vec<Pubkey> = meta
            .post_token_balances
            .unwrap_or(Vec::new())
            .into_iter()
            .filter_map(|tb| Pubkey::from_str(&tb.mint).ok())
            .collect();

        let mut events = Vec::new();

        // Both the outer instructions and the bridge's CPI (inner) instructions are
        // candidates: a router can invoke the token bridge through a CPI, which then only
        // appears in `meta.inner_instructions`. Each candidate gets a sequential index so
        // event ids stay unique within the transaction.
        struct Candidate {
            program_id_index: u8,
            accounts: Vec<u8>,
            data: Vec<u8>,
        }

        let mut candidates: Vec<Candidate> = Vec::new();

        for instruction in tx_data.message.instructions() {
            candidates.push(Candidate {
                program_id_index: instruction.program_id_index,
                accounts: instruction.accounts.clone(),
                data: instruction.data.clone(),
            });
        }

        for group in meta.inner_instructions.unwrap_or(Vec::new()) {
            for ui in &group.instructions {
                let UiInstruction::Compiled(compiled) = ui else {
                    continue;
                };
                let data = match solana_sdk::bs58::decode(&compiled.data).into_vec() {
                    Ok(bytes) => bytes,
                    Err(e) => {
                        warn!(
                            signature = %signature,
                            "Skipping inner instruction with undecodable data: {}", e
                        );
                        continue;
                    }
                };
                candidates.push(Candidate {
                    program_id_index: compiled.program_id_index,
                    accounts: compiled.accounts.clone(),
                    data,
                });
            }
        }

        for (index, candidate) in candidates.iter().enumerate() {
            // The program id is resolved through the full account table (static keys plus
            // ALT-loaded addresses); an index outside it means a truncated or malformed
            // response, which is reported and skipped rather than panicking.
            let Some(instruction_program_id) =
                account_keys.get(candidate.program_id_index as usize)
            else {
                warn!(
                    signature = %signature,
                    program_id_index = candidate.program_id_index,
                    "Skipping instruction whose program_id_index is outside the account table"
                );
                continue;
            };

            if *instruction_program_id != *self.normalizer.program_id() {
                continue;
            }

            let instruction_data = candidate.data.as_slice();

            // Account references are positions in this instruction's `accounts` list, and
            // each entry is an index into the full account table. Both lookups are bounds
            // checked; a missing account yields `None` and the mint is simply unknown.
            let account_at = |position: usize| -> Option<Pubkey> {
                candidate
                    .accounts
                    .get(position)
                    .and_then(|&account_index| account_keys.get(account_index as usize).copied())
            };

            // Extract token mint based on discriminator
            let (token_mint, token_symbol, token_decimals) = if !instruction_data.is_empty() {
                let mint = match instruction_data[0] {
                    2 => account_at(10),                    // CompleteNative: accounts[10]
                    3 => post_token_mints.first().copied(), // CompleteWrapped: postTokenBalances[].mint
                    4 => account_at(4),                     // TransferWrapped: accounts[4]
                    5 => account_at(3),                     // TransferNative: accounts[3]
                    _ => None,
                };

                let symbol = mint
                    .as_ref()
                    .and_then(|m| self.tokens.get(m))
                    .map(|t| t.symbol.as_str());
                let decimals = mint
                    .as_ref()
                    .and_then(|m| self.tokens.get(m))
                    .map(|t| t.decimals);
                (mint, symbol, decimals)
            } else {
                (None, None, None)
            };

            // For CompleteNative (2) and CompleteWrapped (3), VAA account is at accounts[1]
            let vaa_account =
                if !instruction_data.is_empty() && matches!(instruction_data[0], 2 | 3) {
                    account_at(1)
                } else {
                    None
                };

            // TransferNative (5) and TransferWrapped (4) are the outgoing legs; the message they
            // publish supplies the sequence and emitter identity.
            let target_chain =
                crate::bridge_decoder::transfer_target_chain_with_discriminator(instruction_data)
                    .unwrap_or(0);
            let published_message = match instruction_data.first() {
                Some(4) | Some(5) => crate::posted_message::select(&published, target_chain),
                _ => None,
            };

            match self
                .normalizer
                .normalize(
                    crate::bridge_normalizer::InstructionFacts {
                        slot,
                        tx_signature: signature.to_string(),
                        instruction_index: index,
                        instruction_data,
                        block_timestamp,
                        event_timestamp,
                        fee,
                    },
                    crate::bridge_normalizer::TokenFacts {
                        token_mint: token_mint.as_ref(),
                        token_symbol,
                        token_decimals,
                        vaa_account: vaa_account.as_ref(),
                        published_message,
                    },
                )
                .await
            {
                Ok(DecodeOutcome::Decoded(event)) => {
                    events.push(*event);
                }
                Ok(DecodeOutcome::NotReported) => {}
                Ok(DecodeOutcome::DataLost(reason)) => {
                    warn!(
                        signature = %signature,
                        instruction_index = index,
                        "Bridge event lost: {}", reason
                    );
                }
                Err(e) => {
                    warn!("Failed to decode bridge instruction: {:#}", e);
                }
            }
        }

        Ok(events)
    }
}
