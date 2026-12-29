
| Done | File | Change to reproduce |
| :--- | :--- | :--- |
| `[ ]` | `common/src/avro.rs` | In `AvroEncoder::encode_event`, replace container writing after decimal conversion. In tests replace `Reader` with `decode_one` using `from_avro_datum` and an exhausted input slice. |
| `[ ]` | `common/src/lib.rs` | Add `data_schema: &'static str` to `EventMeta`. Populate it in both arms of `Event::meta()`, not as another Avro field. |
| `[ ]` | `common/src/envelope.rs` | Add `.dataschema(meta.data_schema)` to `event_envelope` only. Update the test metadata and assert schema URI and RFC 3339 capture time. |
| `[ ]` | `schemas/BridgeTransferEvent.avsc` | Document both timestamp fields as Unix seconds; preserve order and long types. |
| `[ ]` | `schemas/BridgeSupplyEvent.avsc` | Apply the same unit descriptions to supply observations. |
| `[ ]` | `evm-ingester/src/bridge_listener.rs` | In `fetch_block_timestamp`, check conversion to signed seconds and reject nonpositive time before caching. In `process_log`, propagate clock errors. |
| `[ ]` | `solana-ingester/src/bridge_handler.rs` | In `handle`, require a positive `tx.block_time`, include the slot in the error, and propagate capture-clock errors. |
| `[ ]` | `serde/BridgeEventDeserializer.java` | Derive the expected v1 URI from the event class, initialize the class-based reader in `open`, validate metadata and reject extra bytes. |
| `[ ]` | `BridgeStreamProcessor.java` | Change both source assigners, pass both window bounds, remove the two session mapper constructor arguments and replace all seven sink value serializers. |
| `[ ]` | `model/WindowStamped.java` | Add default `setWindow(start, end)` delegating to `setWindowEnd(end)` for fixed windows. |
| `[ ]` | `model/ExploitDetectionAccumulator.java` | Add `long windowStart` and override `setWindow` to store both bounds. |
| `[ ]` | `model/CrossChainCorrelationAccumulator.java` | Store both bounds as above; also preserve `windowStart` in `copy()`. |
| `[ ]` | `mappers/ExploitDetectionAlertMapper.java` | Remove `sessionGapMillis` and the duration constructor. Read `Instant.ofEpochMilli(acc.windowStart)`. |
| `[ ]` | `mappers/CrossChainCorrelationAlertMapper.java` | Remove `windowDurationMillis` and the duration constructor. Read the stamped start; leave `timeDelta` in seconds. |
| `[ ]` | New `serde/AlertCloudEventSerializer.java` | Implement `SerializationSchema<T>` to extends `SpecificRecord`. Forward `open` to the Avro delegate and return structured JSON bytes from `serialize`. |
| `[ ]` | New test `BridgeEventTimeTest.java` | Check adjacent UTC windows, zero and overflow rejection, both session mappers and the correlation delta. |
| `[ ]` | New test `serde/AlertCloudEventSerializerTest.java` | Decode an alert from structured JSON, require exactly one datum, and compare IDs for retries and changed content. |

> No edits to the Kotlin consumer, Dapr configuration, topic names, build manifests or generated Avro classes are needed for this rewrite. Do not change financial rules to make a fixture fire.

## The contract to reproduce

One Kafka value is one structured CloudEvent 1.0 JSON object. Its `data_base64` decodes to exactly one binary Avro datum. The topic determines the record class; `dataschema` identifies the writer contract as `urn:bridge:schema:<RecordName>:v1`. This is a local identifier, not a registry lookup. There is no object-container header, embedded schema, fingerprint prefix or second envelope. Use the same schema to encode and decode.

| Boundary | Who creates the envelope? | What the reader does |
| :--- | :--- | :--- |
| `Rust -> Dapr publisher -> Kafka -> Flink` | Rust, before the Dapr publish request | Flink reads the Kafka value as a CloudEvent, then decodes the transfer or supply datum. |
| `Flink -> Kafka -> Dapr subscriber -> Ktor` | Flink, in the native Kafka value serializer (Option A) | Dapr routes the structured event. Kotlin reads `data_base64` from the HTTP body and decodes the alert for that route. |

`application/cloudevents+json` describes the outer Rust HTTP request. `datacontenttype: application/avro-binary` describes the bytes inside either envelope. Pass bytes to the CloudEvents SDK, not a Base64 string. The SDK does that encoding once. The dead-letter envelope remains JSON and is not part of this binary contract.

## Rewrite in this order

### 1. Rust: change the framing, not the domain model

1. In `avro.rs`, retain both cached schemas, the event-to-schema match, Serde conversion and decimal handling. Resolve the value against its schema so strings such as `wormhole` use the correct enum index. Replace the `writer` / `append` / `finalize` sequence with `to_avro_datum(schema, datum)`. A container writer creates a complete file even for one event; Java's datum reader expects the first field immediately.
2. In `lib.rs`, derive the schema URI from the event variant when constructing `EventMeta`: `BridgeTransferEvent` for lock/unlock and `BridgeSupplyEvent` for mint/burn. Keep the existing event IDs and operation-specific CloudEvent types.
3. In `envelope.rs`, set `dataschema` on the event builder. Retain source, subject, capture time and binary data. `publisher.rs` still posts that structured event to Dapr. No new dependency or legacy reader is needed.

The two branches differ by record type, not by direction or operation:

| Kafka topic | CloudEvent `type` suffix after `com.bridge.events.` | `dataschema` |
| :--- | :--- | :--- |
| `bridge-transfer-events` | `lock` or `unlock` | `urn:bridge:schema:BridgeTransferEvent:v1` |
| `bridge-supply-events` | `mint` or `burn` | `urn:bridge:schema:BridgeSupplyEvent:v1` |

The essential Rust sequence is `to_value` -> convert the `amount` bytes to `Value::Decimal` -> `value.resolve(schema)` -> `to_avro_datum(schema, datum)`. Import `to_avro_datum` in place of `writer`. Keep `from_avro_datum` in the test module. The shared publisher should receive raw bytes from the encoder, not JSON or already encoded Base64.

### 2. Chain time and observation time are different

| Field | Meaning | Unit |
| :--- | :--- | :--- |
| `blockTimestamp` | Chain block time; the only input to Flink window assignment | Unix seconds |
| `eventTimestamp` | When the ingester captured the observation; supplies input CloudEvent `time` | Unix seconds |
| `Flink event timestamp` | `Math.multiplyExact(blockTimestamp, 1_000L)` | Unix milliseconds |
| `windowStart`, `windowEnd` | Inclusive start, exclusive end of an alert window | Avro `timestamp-millis` |
| Correlation `timeDelta` | Unlock block time minus lock block time, when both exist | Seconds |

The `transfer` and `supply` schema edits document units without changing the field types. The capture-time description in `ARCHITECTURE.md` says milliseconds; both actual producers use seconds. Its fixed-duration explanation also does not apply to sessions.

In `bridge_handler.rs`, return an ingestion error when the slot's block time is absent or nonpositive. In `bridge_listener.rs`, reject invalid block time before caching it. Both capture clocks propagate errors instead of substituting zero. The existing ingestion loops report failures; this does not add backfill. Do not replace unknown chain time with the current clock, Kafka timestamp or epoch zero.

### 3. Flink: validate the record and assign event time

- `BridgeEventDeserializer.java`: check the content type and expected v1 URI before reading. Construct `SpecificDatumReader` from the generated record class and require the binary decoder to reach the end after one record. Empty values, mismatched metadata and trailing bytes use the existing logged `malformedRecords` path. A null Kafka value remains a tombstone.
- `BridgeStreamProcessor.java`: pass a noncapturing `SerializableTimestampAssigner` directly to the watermark strategy for each source. Both call `blockTimeMillis` once and ignore Kafka time. Nonpositive inputs and overflow fail explicitly if they reach the assigner. Do not mutate the Avro record or multiply the configured durations again. This removes the previous `ToLongFunction` capture.
- `WindowStamped.java`: pass Flink's actual start and end from the window function after aggregation. The `exploit` and `correlation` accumulators keep both. Their mappers no longer accept a gap argument or subtract it from the end. Fixed windows still use their known duration. Two observations 45 seconds apart with a 300-second gap form a 345-second session, not a 300-second window.

The two source call sites use the same lambda shape:

```java
(event, ignored) -> blockTimeMillis(event.getBlockTimestamp())
```

### 4. Flink: wrap every alert at the Kafka sink

`AlertCloudEventSerializer.java` delegates binary encoding to Flink's `AvroSerializationSchema.forSpecific`. Wrap the resulting bytes with `CloudEventBuilder.v1()` and serialize the structured event with `JsonFormat`. Use the following values, replacing `TransferVolumeAlert` with the generated record name:

| Attribute | Example / rule |
| :--- | :--- |
| `source` | `urn:bridge:aggregator` |
| `type` | `com.bridge.alerts.TransferVolumeAlert.v1` |
| `dataschema` | `urn:bridge:schema:TransferVolumeAlert:v1` |
| `id` | `TransferVolumeAlert:v1:` followed by the SHA-256 hex digest of the datum |
| `data_base64` | The Avro bytes, Base64-encoded once |

Identical bytes for the same record type get the same transport ID. This does not change Redis replay classification or implement exactly-once delivery. Alert time bounds are inside the datum; the serializer does not add a wall-clock timestamp.

Use this serializer on transfer volume, supply tracking, cross-chain flow, exploit detection, reentrancy, unusual size and cross-chain correlation. Keep the existing topics, native Kafka connectors, at-least-once sinks, Dapr subscriptions and Kotlin consumer. Do not enable raw subscriptions or add a Dapr publisher to Flink.

For each sink replace only the argument of `setValueSerializationSchema`, for example `new AlertCloudEventSerializer<>(TransferVolumeAlert.class)`. Keep the class-to-topic pairings below. The subscription's HTTP path is `/events/` followed by the same suffix.

| Suffix after `bridge-alerts-` | Generated class |
| :--- | :--- |
| `transfer-volume` | `TransferVolumeAlert` |
| `supply-tracking` | `SupplyTrackingAlert` |
| `cross-chain-flow` | `CrossChainFlowAlert` |
| `exploit-detection` | `ExploitDetectionAlert` |
| `reentrancy` | `ReentrancyAlert` |
| `unusual-size` | `UnusualSizeAlert` |
| `cross-chain-correlation` | `CrossChainCorrelationAlert` |

## Reproduction examples

Use the existing Rust test builders as inputs. These are **expected values**, not captured traffic. In a separate integration check, preserve the complete serialized envelope between Rust and Java so that the check can detect a framing mismatch.

| Example | Expected result |
| :--- | :--- |
| `Transfer tx:0, lock, wormhole, amount bytes 00 0F 42 40` | Java reads decimal `1000000` exactly, symbol `USDC`, absent `sourceChain`, sequence `42`. |
| `Supply tx:1, mint, same amount bytes` | Java reads `1000000`, `source chain eip155:1`, absent wrapped symbol and message hash. |
| `Both input examples` | `Block time 1700000000`, capture time `1700000001`; input CloudEvent time `2023-11-14T22:13:21Z`. Flink assigns `1700000000000` ms. |

---

# 2. Review Document Findings Verification (`BRIDGE-MONITOR-IMPLEMENTATION-PLAN.md` / Copilot Audit)

**Prompt:** *Refer to the findings in this REVIEW document, and verify each against the actual codebase...*

| Summary Metric | Count |
| :--- | :--- |
| Credible risks requiring runtime verification | 2 |
| Incorrect or already resolved | 0 |
| **Total** | **20** |

### A. Data contracts and execution

| # | Finding | Verdict | Evidence |
| :--- | :--- | :--- | :--- |
| 1 | Avro container versus datum | 🔴 Confirmed | `avro.rs:69` writes a container; `BridgeEventDeserializer.java:63` reads a binary datum. |
| 2 | Seconds versus milliseconds | 🔴 Confirmed | Both ingesters produce seconds. `BridgeStreamProcessor.java:120` passes timestamps directly to Flink. |
| 3 | Alert serialization contract | 🟡 Runtime verification | Flink writes binary Avro, while `AlertConsumer.kt:95` requires a CloudEvent. The subscriptions do not specify raw delivery. |
| 4 | Non-serializable timestamp function | 🟡 Runtime verification | `BridgeStreamProcessor.java:108` captures a standard Java functional interface that does not guarantee serializability. |


---

# 3. `BRIDGE-MONITOR-REVIEW.md`

> Numbering follows the original review. **Blocker** means verify or resolve before claiming a working end-to-end path. **High** means the affected result can be misleading or lost. **Scoped** means limit the claim or defer the feature if it is not demonstrated. References describe the review; solutions are proposals, not implemented changes.

## Data contracts and execution

### 1. Rust writes an Avro container; Java reads a datum - Blocker

Rust encoding uses a container writer. Its tests use a container reader. Java decoding expects the first bytes to be record fields. Sharing a schema does not reconcile the framing.

- **Proposal:** Specify one Avro datum per CloudEvent, including the schema version and content type. Use matching datum writers and readers, or explicitly support the container at both ends.
- **Local check:** Pass Rust-produced transfer and supply envelopes through the actual Java reader. Assert event ID, enums, optional fields, timestamps and exact decimal values. A malformed fixture must register a visible failure, not be mistaken for an empty stream.

### 2. Seconds passed to a millisecond event clock - Blocker

Ethereum and Solana provide block time in seconds. The timestamp assigner passes it directly to Flink, which expects milliseconds. A modern timestamp can appear in 1970. A 300,000 ms window then spans 300,000 source seconds rather than 300.

- **Proposal:** Define units in the schemas, convert exactly once at the Flink boundary, and distinguish chain time from observation time. Treat missing block time as unknown, not epoch zero. Align the capture-time documentation with the producers and envelope builder.
- **Local check:** 1,700,000,000 seconds becomes 1,700,000,000,000 ms. Test records immediately before and at a five-minute boundary, and assert the exact UTC window bounds.

### 3. Alert bytes and the subscription contract differ - Blocker to verify

The Flink sinks write binary Avro. The Kotlin consumer requires a CloudEvent with `data_base64`. The subscriptions do not explicitly select raw delivery. The exact sidecar behavior was not observed.

- **Proposal:** Choose one owner for wrapping. Either publish a structured CloudEvent from Flink or configure and verify raw subscription handling with the deployed Dapr version. Document the Kafka value and the HTTP body separately.
- **Local check:** Inspect one actual sink record and the corresponding local HTTP delivery. Verify each alert schema reaches Kotlin with the same identity and values, then confirm Redis and WebSocket output.

### 4. Flink may capture a non-serializable timestamp function - Blocker to verify

The source builder captures a standard Java `ToLongFunction` in a distributed function. That interface does not guarantee serializability. This is a deployment risk, not an observed startup failure.

- **Proposal:** Exercise real job submission first. If serialization fails, use a Flink serializable timestamp assigner without a non-serializable capture.
- **Local check:** Start the packaged job in the local JobManager and TaskManager, verify it reaches `RUNNING`, processes both record types and completes a checkpoint. Compilation alone is insufficient.
