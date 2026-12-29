# Known Gaps

Accepted limitations and open defects, with the fix for each inline. **Only open items live here** —
fixed work is in git history and the tests that cover it.

**Last updated**: 2026-11-16, after adding `UnusualSizeAggregateFunctionTest` and the cross-ingester
`message_hash` format tests.

## Accepted Limitations

Deliberate choices, listed so they are not mistaken for defects.

### Wormhole EVM Emitter Chain Is a Literal

The EVM ingester hardcodes Ethereum mainnet twice: the emitter chain literal `2` at
`evm-ingester/src/bridge_decoder.rs:224` and `chain_id: "eip155:1"` at `evm-ingester/src/config.rs:84`
(applied to every bridge). One ingester deployment serves one chain, so the identity is a
deployment constant rather than per-bridge config. The constraint to preserve is that both literals
describe the *same* network — a testnet deployment must change both, or every `message_hash` chain
component and `destination_chain`/`source_chain` disagrees with the VAA silently, since nothing
validates either against the configured RPC. **Cheap mitigation**: a startup log printing the chain
identity once, plus a comment on each literal pointing at the other. Deriving them from config is the
prerequisite for one deployment spanning multiple EVM chains.

### Solana Transaction With Two Transfers to the Same Destination

`posted_message::select` returns `None` when more than one candidate matches, so both instructions
emit `message_hash: None` rather than one taking the other's sequence. Batched transfers to
*different* destinations are disambiguated by the payload's `toChain`. Rare in practice; needs a
transaction-level position match to fix.

### LayerZero Events Carry No Token, Sender or Amount

`PacketSent`/`PacketVerified` encode only a message envelope: routing identity in `encodedPayload`,
no token, sender, or amount. Both arms emit `sender: ""`, `token: ""`, `amount: 0`. This produces no
false correlation alerts (both legs carry `0`, and `amountsDiverge` short-circuits on
`locked.signum() == 0`), but LayerZero transfers cannot feed `ExploitDetection`, `TransferVolume`, or
`UnusualSize`. The data does not exist in the log; decoding the message body downstream of the
endpoint is out of scope.

### EVM Token `decimals` Is Configured but Unread

`Token.decimals` (`evm-ingester/src/config.rs:22`) is parsed from `evm-bridges.toml` and never read:
EVM amounts now come from a Wormhole payload (fixed 8-decimal) or cannot be read at all. Kept because
the TOML is shared token reference data and the field documents the token's real scale. Nothing
compares it against `solana-ingester`'s entry for the same token, so a decimal mismatch between the
two files goes unnoticed — harmless because nothing compares raw units across chains any more.

## Open Defects

### `UNUSUAL_SIZE` Has No Anomaly Threshold

`UnusualSizeAggregateFunction` maintains a Welford mean/m2 and `UnusualSizeAlertMapper` emits
`count`/`mean`/`stddev`, but nothing compares a transfer against that distribution. Every window with
at least one event produces an alert, and severity comes from event count alone
(`AlertSeverity.compute(UnusualSizeAccumulator)` → MEDIUM at 100+, otherwise LOW), so a quiet window
and a genuine outlier are indistinguishable to a consumer.

**Fix**: compute `z = (amount - mean) / stddev` per event in the accumulator and gate emission on a
z-score threshold (3 is the conventional choice), leaving the mapper as a pure formatter. The
accumulator resets every window, so the first window per token has no baseline; require `count >= n`
before the z-score can fire, and report the raw statistics below that. **Complexity**: Low-medium.
**Value**: Medium — this turns a summary into the detector the alert type claims to be.

### Severity Thresholds Are Unscaled

`AlertSeverity`'s volume and supply tiers (`TRANSFER_*`, `SUPPLY_*`) were written as whole-token
values, but the amounts they compare are raw integer units at 18-decimal scale, so one token is
`10^18`. `TRANSFER_MEDIUM` is therefore `10^-14` tokens: essentially every transfer clears CRITICAL.

**Fix**: express the constants through a `tokens(long)` helper (`BigInteger.TEN.pow(18)` multiplied
out) so the table reads in the units it means, then re-tune against observed volume. Ratio- and
count-based severities (cross-chain flow, exploit patterns, reentrancy) are unaffected.
**Complexity**: Low. **Value**: Medium-high — an alert feed where everything is CRITICAL is not a
severity-ranked feed.

### Exploit Detection Is Keyed by Protocol

`buildExploitDetectionPipeline` keys on `BridgeActivity::protocol` rather than
`bridgeAddress:chain`. One key therefore spans every bridge on both chains speaking one protocol, and
`SUPPLY_MISMATCH` — which fires when `netLocked != 0` and `|netLocked - netMinted| > |netLocked|/10` —
fires on any all-EVM session, since Wormhole's EVM side contributes locks and Solana contributes the
mints. The session also merges unrelated bridges' activity into one `RAPID_TRANSFERS` count.

**Fix**: key on `bridgeChainKey` (`bridgeAddress + ":" + chain`), the helper already used by the
surrounding pipelines. **Complexity**: Low. **Value**: High — it removes a systematic false positive
and restores per-bridge attribution. Confirm the intent first: the `protocol` key arrived in commit
`3871578`, where it looks like collateral from an unrelated removal rather than a decision.

### Supply Tracking Keyed by Bridge, Not Token

`buildSupplyTrackingPipeline` keys on `bridgeChainKey` — `bridgeAddress + ":" + chain`
(`BridgeStreamProcessor.java:160`, helper at `:331`) — so an EVM lock and its Solana mint land in
different keys and windows. Supply correlation is structurally unreachable as keyed; fixing it needs
a token-identity key (mint/address pair).

**Fix**: key on `bridgeAddress + ":" + tokenSymbol`, carrying token identity into
`SupplyTrackingAccumulator` (which already has a `tokenSymbol` field). Mind the asymmetry — the EVM
event carries `token`/`token_symbol`, the Solana supply event carries
`wrapped_token`/`wrapped_token_symbol`; a key populated on only one path silently produces two
singletons. **Complexity**: Medium. **Value**: Low-medium — `SUPPLY_MISMATCH` in
`ExploitDetectionAggregateFunction` and cross-chain correlation already surface the same condition.
Worth doing only if token-scoped supply is a talking point on its own.

## Cross-Chain Correlation: Two Non-Obvious Choices

Worth preserving because neither is visible from the code:

- **Session window, not tumbling.** A tumbling window splits any pair straddling a boundary, emitting
  a spurious lock-only and unlock-only alert. The session gap closes `CORRELATION_GAP_SECONDS` after
  the last event for that message.
- **Distinct `CrossChainPattern` Avro enum.** Avro named types are scoped: an inline
  `SuspiciousPattern` redefinition with different symbols collides with the generated class.

Keying is `message_hash`, lock and unlock recorded independently with first-write-wins, so delivery
order and replays do not change the result.

## Test Coverage

- **`aggregator`**: all seven aggregate functions plus `TriState` and config parsing. Not covered:
  `AlertSeverity`, the alert mappers, and the session-window wiring in `BridgeStreamProcessor`.
- **`alerting-service`**: replay suppression (`AlertDeliveryTest`) and `RedisAlertStoreTest`. Not
  covered: routes, the CloudEvent decode path in `AlertConsumer`, WebSocket filters, the broadcaster.
- **`common`**: `amount` (both scale rules and their agreement), `finality`, `envelope`, `avro`,
  `config`, `publisher`, `retry`.
- **`evm-ingester`**: `bridge_decoder` (payload vs. native scaling, lock/unlock hash agreement,
  unlock reported lost on unparseable VAA, foreign-app messages not reported), `bridge_listener`,
  `config`, `bridge_file_config`, `vaa_parser`.
- **`solana-ingester`**: `bridge_decoder` (discriminator-carrying vs. stripped offsets, scaling,
  truncated-body errors), `bridge_file_config`, `config`, `posted_message`, `vaa_parser`,
  `blockchain`, `rpc_retry`.

Nothing exercises `Token.decimals` validation across the two TOML files, and the Solana
`BridgeHandler`'s mint-from-account-index mapping (`accounts[3]`, `accounts[4]`, `accounts[10]`,
`postTokenBalances[0]`) is asserted only indirectly, through decoder tests that build the data
directly.

## Detection Coverage

Seven aggregate functions produce seven alert types; the full mapping is in `ARCHITECTURE.md`.

**Intentionally skipped** — new-address detection: needs external Redis or unbounded Flink state, has
a high false positive rate, and carries limited exploit signal (most hacks reuse existing addresses).

**Deferred** per `web3-comprehensive-plan.md:105`: statistical baselines (7/30/90-day), hack database
integration, address risk scoring, AI-assisted classification — 40–60 hours plus external data and ML
infra. Fixed thresholds are the deliberate baseline layer.

## Enrichment Decisions Worth Keeping

**Amount normalization depends on where the amount was read, not on the token.** Wormhole converts
every transfer to 8-decimal fixed point before encoding a payload, whatever the token's native scale —
so a `LogMessagePublished` payload or VAA amount always converts by `10^(18-8) = 10^10`. Only a
chain-native instruction field (Solana `TransferNative`/`TransferWrapped` u64) is in the token's own
base units and converts by `10^(18-decimals)`. Both rules live in `common/src/amount.rs`
(`wormhole_payload_amount`, `native_amount`) so no decoder reimplements them. Applying token decimals
to a payload amount is the defect that module exists to prevent: it under-scales an 18-decimal token
and over-scales a 6-decimal one by `10^12`.

**Three tokens are configured on both chains** (USDC, USDT, WETH) precisely so cross-chain comparison
is possible; single-chain tokens (DAI, WBTC, SOL) cannot produce mismatch signals and are omitted.
WETH is 18 decimals on EVM and 8 on Solana — exactly why the payload rule is token-independent.

**`TriState<T>` exists so a transport failure is never mistaken for absent data** — `Null` means
enrichment failed, `Undefined` means not seen, merge propagates `Null` while keeping the first
`Defined` value.

## Delivery and Data Quality

- **Cross-chain alert retrieval**: `CrossChainFlowAlert` and `CrossChainCorrelationAlert` use the
  literal `"cross-chain"` as the chain component in their Redis keys
  (`RedisAlertStore.kt:76-77`). `GET /alerts/{bridge}/{chain}` therefore needs `cross-chain` as the
  `{chain}` parameter. By design: both alert types span chains and have no single correct chain.
  WebSocket is the primary delivery path; REST is the fallback.
- **DLQ not consumed**: the aggregator logs and drops deserialization failures with a Flink counter
  instead of routing them to `bridge-dlq-events`. Only `Publisher` writes that topic
  (`common/src/publisher.rs:199-207`); nothing reads it. Accepted — no DLQ traffic expected, no
  consumer planned.
