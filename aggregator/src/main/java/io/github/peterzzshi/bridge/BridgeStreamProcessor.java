package io.github.peterzzshi.bridge;

import io.github.peterzzshi.bridge.config.AlertMetadata;
import io.github.peterzzshi.bridge.config.BridgeStreamProcessorConfig;
import io.github.peterzzshi.bridge.functions.CrossChainCorrelationCoProcessFunction;
import io.github.peterzzshi.bridge.functions.CrossChainFlowAggregateFunction;
import io.github.peterzzshi.bridge.functions.DeduplicationFunction;
import io.github.peterzzshi.bridge.functions.ExploitDetectionAggregateFunction;
import io.github.peterzzshi.bridge.functions.ReentrancyDetectionAggregateFunction;
import io.github.peterzzshi.bridge.functions.SupplyTrackingAggregateFunction;
import io.github.peterzzshi.bridge.functions.TransferVolumeAggregateFunction;
import io.github.peterzzshi.bridge.functions.UnusualSizeAggregateFunction;
import io.github.peterzzshi.bridge.mappers.CrossChainCorrelationAlertMapper;
import io.github.peterzzshi.bridge.mappers.CrossChainFlowAlertMapper;
import io.github.peterzzshi.bridge.mappers.ExploitDetectionAlertMapper;
import io.github.peterzzshi.bridge.mappers.ReentrancyAlertMapper;
import io.github.peterzzshi.bridge.mappers.SupplyTrackingAlertMapper;
import io.github.peterzzshi.bridge.mappers.TransferVolumeAlertMapper;
import io.github.peterzzshi.bridge.mappers.UnusualSizeAlertMapper;
import io.github.peterzzshi.bridge.model.BridgeActivity;
import io.github.peterzzshi.bridge.model.EventKind;
import io.github.peterzzshi.bridge.model.WindowStamped;
import io.github.peterzzshi.bridge.schema.alert.CrossChainCorrelationAlert;
import io.github.peterzzshi.bridge.schema.alert.CrossChainFlowAlert;
import io.github.peterzzshi.bridge.schema.alert.ExploitDetectionAlert;
import io.github.peterzzshi.bridge.schema.alert.ReentrancyAlert;
import io.github.peterzzshi.bridge.schema.alert.SupplyTrackingAlert;
import io.github.peterzzshi.bridge.schema.alert.TransferVolumeAlert;
import io.github.peterzzshi.bridge.schema.alert.UnusualSizeAlert;
import io.github.peterzzshi.bridge.schema.event.BridgeSupplyEvent;
import io.github.peterzzshi.bridge.schema.event.BridgeTransferEvent;
import io.github.peterzzshi.bridge.serde.AlertCloudEventSerializer;
import io.github.peterzzshi.bridge.serde.BridgeEventDeserializer;
import java.io.Serial;
import java.time.Duration;
import org.apache.avro.specific.SpecificRecord;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.EventTimeSessionWindows;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BridgeStreamProcessor {

  private static final Logger LOG = LoggerFactory.getLogger(BridgeStreamProcessor.class);

  public static void main(final String[] args) throws Exception {
    final BridgeStreamProcessorConfig config = BridgeStreamProcessorConfig.fromEnv();
    final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

    env.enableCheckpointing(Duration.ofSeconds(config.checkpointIntervalSeconds()).toMillis());
    final Configuration restartConf = new Configuration();
    restartConf.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
    restartConf.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS,
        config.restartMaxAttempts());
    restartConf.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY,
        Duration.ofSeconds(config.restartDelaySeconds()));
    env.configure(restartConf);

    final DataStream<BridgeTransferEvent> transferStream = createBridgeStream(env, config,
        config.bridgeTransferTopic(), "bridge-transfer-consumer", BridgeTransferEvent.class,
        "Bridge Transfer Events");
    final DataStream<BridgeSupplyEvent> supplyStream = createBridgeStream(env, config,
        config.bridgeSupplyTopic(), "bridge-supply-consumer", BridgeSupplyEvent.class,
        "Bridge Supply Events");

    final DataStream<BridgeTransferEvent> dedupedTransfer = transferStream
        .keyBy(e -> e.getChain() + ":" + e.getEventId())
        .process(new DeduplicationFunction<>())
        .name("Transfer Deduplication");
    final DataStream<BridgeSupplyEvent> dedupedSupply = supplyStream
        .keyBy(e -> e.getChain() + ":" + e.getEventId())
        .process(new DeduplicationFunction<>())
        .name("Supply Deduplication");

    final DataStream<BridgeActivity> activityStream =
        unionBridgeActivity(dedupedTransfer, dedupedSupply);

    buildTransferVolumePipeline(dedupedTransfer, config);
    buildSupplyTrackingPipeline(dedupedSupply, config);
    buildCrossChainFlowPipeline(activityStream, config);
    buildExploitDetectionPipeline(activityStream, config);
    buildReentrancyDetectionPipeline(dedupedTransfer, config);
    buildUnusualSizePipeline(dedupedTransfer, config);
    buildCrossChainCorrelationPipeline(dedupedTransfer, dedupedSupply, config);

    LOG.info("Starting Bridge Stream Processor with 7 pipelines");
    env.execute("Bridge Security Monitor");
  }

  private static <T extends SpecificRecord> DataStream<T> createBridgeStream(
      final StreamExecutionEnvironment env,
      final BridgeStreamProcessorConfig config,
      final String topic,
      final String groupId,
      final Class<T> eventClass,
      final String sourceName) {
    final DeserializationSchema<T> deserializer = new BridgeEventDeserializer<>(eventClass);
    final KafkaSource<T> source = KafkaSource.<T>builder()
        .setBootstrapServers(config.kafkaBootstrapServers())
        .setTopics(topic)
        .setGroupId(groupId)
        .setStartingOffsets(OffsetsInitializer.earliest())
        .setValueOnlyDeserializer(deserializer)
        .build();
    final WatermarkStrategy<T> watermarkStrategy = WatermarkStrategy
        .<T>forBoundedOutOfOrderness(Duration.ofSeconds(config.watermarkDelaySeconds()))
        .withTimestampAssigner((event, ignored) -> blockTimeMillis(event))
        .withIdleness(Duration.ofSeconds(30));
    return env.fromSource(source, watermarkStrategy, sourceName);
  }

  private static long blockTimeMillis(final SpecificRecord event) {
    final String eventId;
    final long blockTimestamp;
    switch (event) {
      case BridgeTransferEvent e -> { eventId = e.getEventId(); blockTimestamp = e.getBlockTimestamp(); }
      case BridgeSupplyEvent e -> { eventId = e.getEventId(); blockTimestamp = e.getBlockTimestamp(); }
      default -> throw new IllegalArgumentException("Unknown event type: " + event.getClass());
    }

    if (blockTimestamp <= 0) {
      LOG.warn("Dropping event with non-positive timestamp: eventId={}, blockTimestamp={}",
          eventId, blockTimestamp);
      return Long.MIN_VALUE;
    }

    final long wallClockMs = System.currentTimeMillis();
    final long eventMs = blockTimestamp * 1_000L;
    if (eventMs > wallClockMs + 10L * 60L * 1_000L) {
      LOG.warn("Dropping event with future-skewed timestamp: eventId={}, blockTimestamp={}",
          eventId, blockTimestamp);
      return Long.MIN_VALUE;
    }

    return eventMs;
  }

  @SuppressWarnings("unchecked")
  private static <T extends SpecificRecord> KafkaSink<T> createAlertSink(
      final AlertMetadata metadata,
      final BridgeStreamProcessorConfig config) {
    return KafkaSink.<T>builder()
        .setBootstrapServers(config.kafkaBootstrapServers())
        .setRecordSerializer(KafkaRecordSerializationSchema.<T>builder()
            .setTopic(metadata.getTopic())
            .setValueSerializationSchema(
                new AlertCloudEventSerializer<>((Class<T>) metadata.getAlertClass()))
            .build())
        .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build();
  }

  /**
   * Phase 3 Fix (Finding 6): Key by bridge + chain + token address (not symbol)
   * Different tokens with the same symbol (e.g., USDC on different chains) must stay separate
   */
  private static void buildTransferVolumePipeline(
      final DataStream<BridgeTransferEvent> transferStream,
      final BridgeStreamProcessorConfig config) {
    final KafkaSink<TransferVolumeAlert> sink = createAlertSink(AlertMetadata.TRANSFER_VOLUME,
        config);

    transferStream
        .keyBy(event -> event.getBridgeAddress() + ":" + event.getChain() + ":" + event.getToken())
        .window(TumblingEventTimeWindows.of(Duration.ofSeconds(config.transferWindowSeconds())))
        .aggregate(new TransferVolumeAggregateFunction(), new WindowStamp<>())
        .map(new TransferVolumeAlertMapper(Duration.ofSeconds(config.transferWindowSeconds())))
        .sinkTo(sink)
        .name("Transfer Volume Kafka Sink");
  }

  /**
   * Key by bridge + chain + token address (not symbol)
   */
  private static void buildSupplyTrackingPipeline(
      final DataStream<BridgeSupplyEvent> supplyStream,
      final BridgeStreamProcessorConfig config) {
    final KafkaSink<SupplyTrackingAlert> sink = createAlertSink(AlertMetadata.SUPPLY_TRACKING,
        config);

    supplyStream
        .keyBy(event -> event.getBridgeAddress() + ":" + event.getChain() + ":" + event.getWrappedToken())
        .window(TumblingEventTimeWindows.of(Duration.ofSeconds(config.supplyWindowSeconds())))
        .aggregate(new SupplyTrackingAggregateFunction(), new WindowStamp<>())
        .map(new SupplyTrackingAlertMapper(Duration.ofSeconds(config.supplyWindowSeconds())))
        .sinkTo(sink)
        .name("Supply Tracking Kafka Sink");
  }

  private static void buildCrossChainFlowPipeline(
      final DataStream<BridgeActivity> activityStream,
      final BridgeStreamProcessorConfig config) {
    final KafkaSink<CrossChainFlowAlert> sink = createAlertSink(AlertMetadata.CROSS_CHAIN_FLOW,
        config);

    activityStream
        .keyBy(a -> a.bridgeAddress() + ":" + a.token())
        .window(TumblingEventTimeWindows.of(Duration.ofSeconds(config.flowWindowSeconds())))
        .aggregate(new CrossChainFlowAggregateFunction(), new WindowStamp<>())
        .filter(acc -> acc.totalInflow.signum() != 0 || acc.totalOutflow.signum() != 0)
        .map(new CrossChainFlowAlertMapper(Duration.ofSeconds(config.flowWindowSeconds())))
        .sinkTo(sink)
        .name("Cross-Chain Flow Kafka Sink");
  }

  private static void buildExploitDetectionPipeline(
      final DataStream<BridgeActivity> activityStream,
      final BridgeStreamProcessorConfig config) {
    final KafkaSink<ExploitDetectionAlert> sink = createAlertSink(AlertMetadata.EXPLOIT_DETECTION,
        config);

    activityStream
        .keyBy(activity -> activity.bridgeAddress() + ":" + activity.chain() + ":" + activity.token())
        .window(EventTimeSessionWindows.withGap(
            Duration.ofSeconds(config.exploitSessionGapSeconds())))
        .aggregate(new ExploitDetectionAggregateFunction(), new WindowStamp<>())
        .filter(acc -> !acc.suspiciousPatterns.isEmpty())
        .map(new ExploitDetectionAlertMapper(Duration.ofSeconds(config.exploitSessionGapSeconds())))
        .sinkTo(sink)
        .name("Exploit Detection Kafka Sink");
  }

  /**
   * Keyed by chain + transaction hash to distinguish identical hashes on different chains.
   * Reentrancy is a property of a single transaction making multiple lock/unlock calls.
   */
  private static void buildReentrancyDetectionPipeline(
      final DataStream<BridgeTransferEvent> transferStream,
      final BridgeStreamProcessorConfig config) {
    final KafkaSink<ReentrancyAlert> sink = createAlertSink(AlertMetadata.REENTRANCY, config);

    transferStream
        .keyBy(event -> event.getChain() + ":" + event.getTransactionHash())
        .window(TumblingEventTimeWindows.of(
            Duration.ofSeconds(config.reentrancyWindowSeconds())))
        .aggregate(new ReentrancyDetectionAggregateFunction(), new WindowStamp<>())
        .filter(acc -> acc.lockCount > 1 || acc.unlockCount > 1)
        .map(new ReentrancyAlertMapper(Duration.ofSeconds(config.reentrancyWindowSeconds())))
        .sinkTo(sink)
        .name("Reentrancy Detection Kafka Sink");
  }

  /**
   * Key by bridge + chain + token (not symbol)
   * Detects transfers exceeding 3 standard deviations from historical mean using Welford's
   * online algorithm. Keyed by bridge+chain+token to track statistics per token on each bridge.
   * Suppresses alerts until count >= 100 to avoid false positives during cold start.
   */
  private static void buildUnusualSizePipeline(
      final DataStream<BridgeTransferEvent> transferStream,
      final BridgeStreamProcessorConfig config) {
    final KafkaSink<UnusualSizeAlert> sink = createAlertSink(AlertMetadata.UNUSUAL_SIZE, config);

    transferStream
        .keyBy(event -> event.getBridgeAddress() + ":" + event.getChain() + ":" + event.getToken())
        .window(TumblingEventTimeWindows.of(Duration.ofSeconds(config.unusualSizeWindowSeconds())))
        .aggregate(new UnusualSizeAggregateFunction(), new WindowStamp<>())
        .filter(acc -> acc.count >= 100)
        .map(new UnusualSizeAlertMapper(Duration.ofSeconds(config.unusualSizeWindowSeconds())))
        .sinkTo(sink)
        .name("Unusual Size Kafka Sink");
  }

  /**
   * Correlates the lock leg (transfer stream) with the mint leg (supply stream) of one Wormhole
   * message, keyed by {@code message_hash}, which both ingesters populate from the VAA header
   * ({@code emitterChainId:emitterAddressHex:sequence}). Event-time session windows cannot pair
   * two structurally different streams, so the legs are joined with a connected keyed stream: the
   * first leg to arrive registers a 30-minute processing-time deadline and the second cancels it,
   * which closes unmatched legs without manufacturing false pairs across window boundaries.
   */
  private static void buildCrossChainCorrelationPipeline(
      final DataStream<BridgeTransferEvent> transferStream,
      final DataStream<BridgeSupplyEvent> supplyStream,
      final BridgeStreamProcessorConfig config) {
    final KafkaSink<CrossChainCorrelationAlert> sink = createAlertSink(
        AlertMetadata.CROSS_CHAIN_CORRELATION, config);

    transferStream
        .connect(supplyStream)
        .keyBy(BridgeTransferEvent::getMessageHash, BridgeSupplyEvent::getMessageHash)
        .process(new CrossChainCorrelationCoProcessFunction())
        .filter(acc -> !acc.patterns.isEmpty())
        .map(new CrossChainCorrelationAlertMapper(
            Duration.ofSeconds(config.correlationGapSeconds())))
        .sinkTo(sink)
        .name("Cross-Chain Correlation Kafka Sink");
  }

  /**
   * Unions the two event streams into one {@code BridgeActivity}-typed stream, tagging each element
   * with its {@code EventKind} so downstream pipelines branch on an explicit discriminant instead
   * of null-checking a positional tuple slot. The two topics carry structurally different records
   * (22 and 19 fields), so the union is a real normalization, not a duplicate registration.
   */
  private static DataStream<BridgeActivity> unionBridgeActivity(
      final DataStream<BridgeTransferEvent> transferStream,
      final DataStream<BridgeSupplyEvent> supplyStream) {
    return transferStream
        .map(e -> new BridgeActivity(
            e.getDirection() == io.github.peterzzshi.bridge.schema.event.TransferDirection.lock
                ? EventKind.LOCK
                : EventKind.UNLOCK,
            e.getBridgeAddress(),
            e.getChain(),
            e.getProtocol().toString(),
            e.getToken(),
            e.getAmount().unscaledValue()))
        .union(supplyStream.map(e -> new BridgeActivity(
            e.getOperation() == io.github.peterzzshi.bridge.schema.event.SupplyOperation.mint
                ? EventKind.MINT
                : EventKind.BURN,
            e.getBridgeAddress(),
            e.getChain(),
            e.getProtocol().toString(),
            e.getWrappedToken(),
            e.getAmount().unscaledValue())));
  }

  /**
   * Stamps each aggregate with the start and end timestamps of the window that produced it, so
   * sinks report the actual window bounds instead of only the end. A window function is required
   * because {@code AggregateFunction} never sees the window itself.
   */
  private static class WindowStamp<T extends WindowStamped>
      extends ProcessWindowFunction<T, T, String, TimeWindow> {

    @Serial
    private static final long serialVersionUID = 1L;

    @Override
    public void process(
        final String key,
        final Context context,
        final Iterable<T> elements,
        final Collector<T> out) {
      final long windowStart = context.window().getStart();
      final long windowEnd = context.window().getEnd();
      for (final T element : elements) {
        element.setWindowStart(windowStart);
        element.setWindowEnd(windowEnd);
        out.collect(element);
      }
    }
  }
}
