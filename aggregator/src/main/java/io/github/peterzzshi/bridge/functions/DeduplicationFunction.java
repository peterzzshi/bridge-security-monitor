package io.github.peterzzshi.bridge.functions;

import java.io.Serial;
import org.apache.flink.api.common.functions.OpenContext;
import java.time.Duration;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Drops duplicate events within a 10-minute TTL window. The stream must be keyed by
 * {@code chain:eventId} before this function is applied; that key is what the state tracks.
 * Duplicates that arrive after the TTL has expired are treated as new events (re-admitted),
 * which is correct: a replay well outside the correlation window should not be dropped silently.
 */
public class DeduplicationFunction<T> extends KeyedProcessFunction<String, T, T> {

  @Serial
  private static final long serialVersionUID = 1L;

  private static final Logger LOG = LoggerFactory.getLogger(DeduplicationFunction.class);

  private transient ValueState<Boolean> seen;

  @Override
  public void open(final OpenContext ctx) {
    final StateTtlConfig ttl = StateTtlConfig
        .newBuilder(Duration.ofMinutes(10))
        .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
        .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
        .build();
    final ValueStateDescriptor<Boolean> descriptor =
        new ValueStateDescriptor<>("seen", Boolean.class);
    descriptor.enableTimeToLive(ttl);
    this.seen = getRuntimeContext().getState(descriptor);
  }

  @Override
  public void processElement(
      final T event,
      final Context ctx,
      final Collector<T> out) throws Exception {
    if (this.seen.value() != null) {
      LOG.debug("Dropping duplicate event key={}", ctx.getCurrentKey());
      return;
    }
    this.seen.update(true);
    out.collect(event);
  }
}
