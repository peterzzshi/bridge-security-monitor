package io.github.peterzzshi.bridge.functions;

import io.github.peterzzshi.bridge.model.BridgeActivity;
import io.github.peterzzshi.bridge.model.CrossChainFlowAccumulator;
import java.io.Serial;
import java.math.BigInteger;
import org.apache.flink.api.common.functions.AggregateFunction;

public class CrossChainFlowAggregateFunction implements
    AggregateFunction<BridgeActivity, CrossChainFlowAccumulator, CrossChainFlowAccumulator> {

  @Serial
  private static final long serialVersionUID = 1L;

  /**
   * Calculate imbalance as abs(net) / total
   * Where net = locks + mints - unlocks - burns
   * Balanced flow (500 lock, 500 unlock) = net 0, ratio 0
   * Imbalanced (700 lock, 300 unlock) = net 400, ratio 0.4
   */
  private static double calculateImbalanceRatio(final BigInteger inflow, final BigInteger outflow) {
    final BigInteger total = inflow.add(outflow);
    if (total.equals(BigInteger.ZERO)) {
      return 0.0;
    }
    final BigInteger net = inflow.subtract(outflow).abs();
    return Math.round(net.doubleValue() / total.doubleValue() * 10_000.0) / 10_000.0;
  }

  @Override
  public CrossChainFlowAccumulator createAccumulator() {
    return new CrossChainFlowAccumulator();
  }

  @Override
  public CrossChainFlowAccumulator add(
      final BridgeActivity activity,
      final CrossChainFlowAccumulator acc) {

    if (acc.bridgeAddress == null) {
      acc.bridgeAddress = activity.bridgeAddress();
      acc.protocol = activity.protocol();
    }

    switch (activity.kind()) {
      case LOCK, MINT -> acc.totalInflow = acc.totalInflow.add(activity.amount());
      case UNLOCK, BURN -> acc.totalOutflow = acc.totalOutflow.add(activity.amount());
    }

    return acc;
  }

  @Override
  public CrossChainFlowAccumulator getResult(final CrossChainFlowAccumulator acc) {
    final BigInteger netFlow = acc.totalInflow.subtract(acc.totalOutflow);
    final double imbalanceRatio = calculateImbalanceRatio(acc.totalInflow, acc.totalOutflow);
    final CrossChainFlowAccumulator result = new CrossChainFlowAccumulator(
        acc.bridgeAddress, acc.protocol, acc.windowEnd);
    result.totalInflow = acc.totalInflow;
    result.totalOutflow = acc.totalOutflow;
    result.netFlow = netFlow;
    result.imbalanceRatio = imbalanceRatio;
    return result;
  }

  @Override
  public CrossChainFlowAccumulator merge(
      final CrossChainFlowAccumulator a,
      final CrossChainFlowAccumulator b) {
    final CrossChainFlowAccumulator merged = new CrossChainFlowAccumulator(
        a.bridgeAddress,
        a.protocol,
        a.windowEnd
    );

    merged.totalInflow = a.totalInflow.add(b.totalInflow);
    merged.totalOutflow = a.totalOutflow.add(b.totalOutflow);
    merged.netFlow = merged.totalInflow.subtract(merged.totalOutflow);
    merged.imbalanceRatio = calculateImbalanceRatio(merged.totalInflow, merged.totalOutflow);

    return merged;
  }
}
