# Session Handoff

## State (2026-11-16)

The project is **complete as a portfolio artifact**. Remaining work is technical only and is deferred
to a future session with better tooling. HEAD is `ca64ac1` (Add missing tests); the working tree holds
uncommitted documentation and schema changes, not functional work.

## What Changed In The Last Session

- `README.md` rewritten: stale protocol claims removed, pipeline count corrected from five to seven,
  detection table completed
- A third enum symbol removed from `BridgeProtocol` in all six affected `schemas/*.avsc`; encoders,
  decoders and TOML files contained no other references
- Doc accuracy pass across `ARCHITECTURE.md`, `AGENT.md`, and every component README: exploit-detection
  key, `UNUSUAL_SIZE` behaviour, Solana event coverage, EVM supply-event claim, test counts
- `GAPS.md` gained three open defects (see below) and is the authoritative technical handoff
- Interview narrative rewritten as `interview-deep-dives/bridge-security-monitor.md` in the parent
  workspace; the DEX-era one is archived there under `.archived/`

## Where The Open Work Lives

`GAPS.md` is the single list — open defects, accepted limitations, and the fix for each, inline. Do not
re-add items that are already fixed. The three open defects, in fix order:

1. Exploit detection keyed by `protocol` instead of `bridgeAddress:chain` — systematic false positive
2. `AlertSeverity` volume/supply constants written in whole tokens but compared against 18-decimal
   integer units — everything is CRITICAL
3. `UNUSUAL_SIZE` maintains Welford statistics but applies no z-score gate — a summary, not a detector

Plus one older structural gap: supply tracking is keyed by bridge, so an EVM lock and its Solana mint
cannot land in the same window.

## Verification

- ✅ All three Rust crates build; their test suites pass
- ✅ Aggregator and alerting-service suites were green on this branch
- 🔲 End-to-end run against live Kafka and real transactions — never done

## Commands

- Aggregator: `cd aggregator && mvn -o test`
- Alerting service: `cd alerting-service && ./gradlew build ktlintCheck`
- Ingesters: `cd evm-ingester && cargo test`, likewise `solana-ingester`; `common` has its own suite

## Documents

- `ARCHITECTURE.md` — topology, decisions, alert semantics
- `GAPS.md` — every open limitation and defect, with its fix
- `AGENT.md` — conventions and commands
