package io.github.peterzzshi.bridge.serde;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import io.cloudevents.jackson.JsonFormat;
import io.github.peterzzshi.bridge.config.AlertMetadata;
import io.github.peterzzshi.bridge.schema.alert.CrossChainCorrelationAlert;
import io.github.peterzzshi.bridge.schema.alert.CrossChainFlowAlert;
import io.github.peterzzshi.bridge.schema.alert.ExploitDetectionAlert;
import io.github.peterzzshi.bridge.schema.alert.ReentrancyAlert;
import io.github.peterzzshi.bridge.schema.alert.SupplyTrackingAlert;
import io.github.peterzzshi.bridge.schema.alert.TransferVolumeAlert;
import io.github.peterzzshi.bridge.schema.alert.UnusualSizeAlert;
import java.io.Serial;
import java.net.URI;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.avro.specific.SpecificRecord;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.formats.avro.AvroSerializationSchema;

/**
 * Wraps Flink alert records in CloudEvent envelopes with structured JSON serialization. The alert
 * datum is encoded as binary Avro and carried in data_base64.
 */
public class AlertCloudEventSerializer<T extends SpecificRecord>
    implements SerializationSchema<T> {

  @Serial
  private static final long serialVersionUID = 1L;

  private static final String SOURCE = "urn:bridge:aggregator";
  private static final String CONTENT_TYPE = "application/avro-binary";

  private static final Map<Class<?>, String> EVENT_TYPES = buildEventTypeMap();

  private final Class<T> alertClass;
  private transient AvroSerializationSchema<T> avroSerializer;

  public AlertCloudEventSerializer(final Class<T> alertClass) {
    this.alertClass = alertClass;
  }

  private static Map<Class<?>, String> buildEventTypeMap() {
    return Arrays.stream(AlertMetadata.values())
        .collect(Collectors.toMap(
            AlertMetadata::getAlertClass,
            AlertMetadata::getCloudEventType
        ));
  }

  @Override
  public void open(final InitializationContext context) throws Exception {
    this.avroSerializer = AvroSerializationSchema.forSpecific(this.alertClass);
    this.avroSerializer.open(context);
  }

  @Override
  public byte[] serialize(final T alertRecord) {
    final byte[] avroBytes = this.avroSerializer.serialize(alertRecord);
    final String id = UUID.randomUUID().toString();
    final String type = EVENT_TYPES.get(this.alertClass);

    if (type == null) {
      throw new IllegalArgumentException(
          "Unknown alert class: " + this.alertClass.getName() +
              ". Add to AlertMetadata enum.");
    }

    final CloudEvent cloudEvent = CloudEventBuilder.v1()
        .withId(id)
        .withSource(URI.create(SOURCE))
        .withType(type)
        .withDataContentType(CONTENT_TYPE)
        .withTime(getEventTime(alertRecord))
        .withData(avroBytes)
        .build();

    return new JsonFormat().serialize(cloudEvent);
  }

  private OffsetDateTime getEventTime(final T alertRecord) {
    final java.time.Instant windowEnd = switch (alertRecord) {
      case TransferVolumeAlert a -> a.getWindowEnd();
      case SupplyTrackingAlert a -> a.getWindowEnd();
      case CrossChainFlowAlert a -> a.getWindowEnd();
      case ExploitDetectionAlert a -> a.getWindowEnd();
      case ReentrancyAlert a -> a.getWindowEnd();
      case UnusualSizeAlert a -> a.getWindowEnd();
      case CrossChainCorrelationAlert a -> a.getWindowEnd();
      default -> throw new IllegalArgumentException(
          "Unknown alert type: " + alertRecord.getClass().getName());
    };
    return OffsetDateTime.ofInstant(windowEnd, ZoneOffset.UTC);
  }
}
