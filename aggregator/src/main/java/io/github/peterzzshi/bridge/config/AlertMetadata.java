package io.github.peterzzshi.bridge.config;

import io.github.peterzzshi.bridge.schema.alert.CrossChainCorrelationAlert;
import io.github.peterzzshi.bridge.schema.alert.CrossChainFlowAlert;
import io.github.peterzzshi.bridge.schema.alert.ExploitDetectionAlert;
import io.github.peterzzshi.bridge.schema.alert.ReentrancyAlert;
import io.github.peterzzshi.bridge.schema.alert.SupplyTrackingAlert;
import io.github.peterzzshi.bridge.schema.alert.TransferVolumeAlert;
import io.github.peterzzshi.bridge.schema.alert.UnusualSizeAlert;
import org.apache.avro.specific.SpecificRecord;

/**
 * Central registry of alert metadata: event type name, Kafka topic, and Avro class. Used by both
 * the Flink processor (for sink creation) and the CloudEvent serializer (for type field
 * generation).
 */
public enum AlertMetadata {
  TRANSFER_VOLUME("transfer-volume", AlertTopics.TRANSFER_VOLUME, TransferVolumeAlert.class),
  SUPPLY_TRACKING("supply-tracking", AlertTopics.SUPPLY_TRACKING, SupplyTrackingAlert.class),
  CROSS_CHAIN_FLOW("cross-chain-flow", AlertTopics.CROSS_CHAIN_FLOW, CrossChainFlowAlert.class),
  EXPLOIT_DETECTION("exploit-detection", AlertTopics.EXPLOIT_DETECTION,
      ExploitDetectionAlert.class),
  REENTRANCY("reentrancy", AlertTopics.REENTRANCY, ReentrancyAlert.class),
  UNUSUAL_SIZE("unusual-size", AlertTopics.UNUSUAL_SIZE, UnusualSizeAlert.class),
  CROSS_CHAIN_CORRELATION("cross-chain-correlation", AlertTopics.CROSS_CHAIN_CORRELATION,
      CrossChainCorrelationAlert.class);

  private final String eventType;
  private final String topic;
  private final Class<? extends SpecificRecord> alertClass;

  AlertMetadata(final String eventType, final String topic,
      final Class<? extends SpecificRecord> alertClass) {
    this.eventType = eventType;
    this.topic = topic;
    this.alertClass = alertClass;
  }

  public String getTopic() {
    return this.topic;
  }

  public Class<? extends SpecificRecord> getAlertClass() {
    return this.alertClass;
  }

  public String getCloudEventType() {
    return "bridge.alert." + this.eventType + ".v1";
  }
}
