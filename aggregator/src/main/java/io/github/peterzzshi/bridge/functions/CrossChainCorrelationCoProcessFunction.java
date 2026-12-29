package io.github.peterzzshi.bridge.functions;

import io.github.peterzzshi.bridge.model.CrossChainCorrelationAccumulator;
import io.github.peterzzshi.bridge.model.CrossChainPattern;
import io.github.peterzzshi.bridge.schema.event.BridgeSupplyEvent;
import io.github.peterzzshi.bridge.schema.event.BridgeTransferEvent;
import java.io.Serial;
import java.math.BigInteger;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Correlates the lock leg (BridgeTransferEvent) with the mint leg (BridgeSupplyEvent) of one
 * cross-chain message, keyed by {@code messageHash}. Whichever leg arrives first stores its side
 * and registers a 30-minute processing-time deadline; the second leg completes the pair, emits a
 * result, and cancels the deadline. If the deadline fires first, the surviving leg is emitted with
 * the matching one-sided pattern. A second event for a leg already held is conflicting evidence:
 * logged and dropped rather than silently overwriting the stored side.
 */
public class CrossChainCorrelationCoProcessFunction
    extends KeyedCoProcessFunction<String, BridgeTransferEvent, BridgeSupplyEvent,
    CrossChainCorrelationAccumulator> {

  @Serial
  private static final long serialVersionUID = 1L;

  private static final Logger LOG =
      LoggerFactory.getLogger(CrossChainCorrelationCoProcessFunction.class);

  private static final long DEADLINE_MS = 30L * 60L * 1_000L;

  private transient ValueState<CrossChainCorrelationAccumulator> transferState;
  private transient ValueState<CrossChainCorrelationAccumulator> supplyState;
  private transient ValueState<Long> deadlineState;

  @Override
  public void open(final OpenContext ctx) {
    this.transferState = getRuntimeContext().getState(
        new ValueStateDescriptor<>("transfer-leg", CrossChainCorrelationAccumulator.class));
    this.supplyState = getRuntimeContext().getState(
        new ValueStateDescriptor<>("supply-leg", CrossChainCorrelationAccumulator.class));
    this.deadlineState = getRuntimeContext().getState(
        new ValueStateDescriptor<>("correlation-deadline", Long.class));
  }

  @Override
  public void processElement1(
      final BridgeTransferEvent event,
      final Context ctx,
      final Collector<CrossChainCorrelationAccumulator> out) throws Exception {

    if (this.transferState.value() != null) {
      LOG.warn("Conflicting evidence: duplicate lock leg for messageHash={}", ctx.getCurrentKey());
      return;
    }

    final CrossChainCorrelationAccumulator lock = new CrossChainCorrelationAccumulator();
    lock.messageHash = event.getMessageHash();
    lock.bridgeAddress = event.getBridgeAddress();
    lock.protocol = event.getProtocol().toString();
    lock.hasLock = true;
    lock.lockChain = event.getChain();
    lock.lockAmount = event.getAmount().unscaledValue();
    lock.lockTimestamp = event.getBlockTimestamp() * 1_000L;
    this.transferState.update(lock);

    final CrossChainCorrelationAccumulator supply = this.supplyState.value();
    if (supply != null) {
      emitPair(lock, supply, ctx.timerService().currentProcessingTime(), out);
      cancelDeadline(ctx);
      this.transferState.clear();
      this.supplyState.clear();
    } else {
      registerDeadline(ctx);
    }
  }

  @Override
  public void processElement2(
      final BridgeSupplyEvent event,
      final Context ctx,
      final Collector<CrossChainCorrelationAccumulator> out) throws Exception {

    if (this.supplyState.value() != null) {
      LOG.warn("Conflicting evidence: duplicate supply leg for messageHash={}",
          ctx.getCurrentKey());
      return;
    }

    final CrossChainCorrelationAccumulator supply = new CrossChainCorrelationAccumulator();
    supply.messageHash = event.getMessageHash();
    supply.bridgeAddress = event.getBridgeAddress();
    supply.protocol = event.getProtocol().toString();
    supply.hasUnlock = true;
    supply.unlockChain = event.getChain();
    supply.unlockAmount = event.getAmount().unscaledValue();
    supply.unlockTimestamp = event.getBlockTimestamp() * 1_000L;
    this.supplyState.update(supply);

    final CrossChainCorrelationAccumulator lock = this.transferState.value();
    if (lock != null) {
      emitPair(lock, supply, ctx.timerService().currentProcessingTime(), out);
      cancelDeadline(ctx);
      this.transferState.clear();
      this.supplyState.clear();
    } else {
      registerDeadline(ctx);
    }
  }

  @Override
  public void onTimer(
      final long timestamp,
      final OnTimerContext ctx,
      final Collector<CrossChainCorrelationAccumulator> out) throws Exception {

    final CrossChainCorrelationAccumulator lock = this.transferState.value();
    final CrossChainCorrelationAccumulator supply = this.supplyState.value();
    if (lock == null && supply == null) {
      // Completed pair already emitted; the deadline could not be cancelled in time.
      return;
    }

    final CrossChainCorrelationAccumulator result = new CrossChainCorrelationAccumulator();
    if (lock != null) {
      copyLeg(lock, result);
      result.patterns.add(CrossChainPattern.CROSS_CHAIN_LOCK_WITHOUT_UNLOCK);
    } else {
      copyLeg(supply, result);
      result.patterns.add(CrossChainPattern.CROSS_CHAIN_UNLOCK_WITHOUT_LOCK);
    }
    result.windowEnd = timestamp;
    out.collect(result);

    this.transferState.clear();
    this.supplyState.clear();
    this.deadlineState.clear();
  }

  private void registerDeadline(final Context ctx) throws Exception {
    if (this.deadlineState.value() != null) {
      return;
    }
    final long deadline = ctx.timerService().currentProcessingTime() + DEADLINE_MS;
    ctx.timerService().registerProcessingTimeTimer(deadline);
    this.deadlineState.update(deadline);
  }

  private void cancelDeadline(final Context ctx) throws Exception {
    final Long deadline = this.deadlineState.value();
    if (deadline != null) {
      ctx.timerService().deleteProcessingTimeTimer(deadline);
      this.deadlineState.clear();
    }
  }

  private static void copyLeg(
      final CrossChainCorrelationAccumulator from,
      final CrossChainCorrelationAccumulator to) {
    to.messageHash = from.messageHash;
    to.bridgeAddress = from.bridgeAddress;
    to.protocol = from.protocol;
    to.hasLock = from.hasLock;
    to.hasUnlock = from.hasUnlock;
    to.lockChain = from.lockChain;
    to.unlockChain = from.unlockChain;
    to.lockAmount = from.lockAmount;
    to.unlockAmount = from.unlockAmount;
    to.lockTimestamp = from.lockTimestamp;
    to.unlockTimestamp = from.unlockTimestamp;
    to.windowStart = from.hasLock ? from.lockTimestamp : from.unlockTimestamp;
  }

  private static void emitPair(
      final CrossChainCorrelationAccumulator lock,
      final CrossChainCorrelationAccumulator supply,
      final long now,
      final Collector<CrossChainCorrelationAccumulator> out) {

    final CrossChainCorrelationAccumulator result = new CrossChainCorrelationAccumulator();
    result.messageHash = lock.messageHash;
    result.bridgeAddress = lock.bridgeAddress;
    result.protocol = lock.protocol;
    result.hasLock = true;
    result.hasUnlock = true;
    result.lockChain = lock.lockChain;
    result.unlockChain = supply.unlockChain;
    result.lockAmount = lock.lockAmount;
    result.unlockAmount = supply.unlockAmount;
    result.lockTimestamp = lock.lockTimestamp;
    result.unlockTimestamp = supply.unlockTimestamp;
    result.windowStart = Math.min(lock.lockTimestamp, supply.unlockTimestamp);
    result.windowEnd = now;

    if (lock.lockChain != null && lock.lockChain.equals(supply.unlockChain)) {
      result.patterns.add(CrossChainPattern.CROSS_CHAIN_SAME_CHAIN);
    } else if (lock.lockAmount.subtract(supply.unlockAmount).abs()
        .compareTo(BigInteger.ONE) > 0) {
      result.patterns.add(CrossChainPattern.CROSS_CHAIN_AMOUNT_MISMATCH);
    }
    // Amounts equal within one native unit on distinct chains: matched pair, no pattern.

    out.collect(result);
  }
}
