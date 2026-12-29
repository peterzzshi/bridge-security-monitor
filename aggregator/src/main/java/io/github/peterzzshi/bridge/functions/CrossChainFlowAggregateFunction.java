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
   * Imbalance as abs(net) / total where net = inflow - outflow and total = inflow + outflow.
   * A window with no observed volume yields 0.0 rather than a division by zero.
   */
  static double calculateImbalanceRatio(final BigInteger inflow, final BigInteger outflow) {
    final BigInteger total = inflow.add(outflow);
    if (total.signum() == 0) {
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
      acc.token = activity.token();
    }

    switch (activity.kind()) {
      case LOCK -> acc.totalInflow = acc.totalInflow.add(activity.amount());
      case BURN -> acc.totalOutflow = acc.totalOutflow.add(activity.amount());
      case UNLOCK, MINT -> {
        // Destination operations are ignored to avoid double-counting.
      }
    }

    return acc;
  }

  @Override
  public CrossChainFlowAccumulator getResult(final CrossChainFlowAccumulator acc) {
    final BigInteger netFlow = acc.totalInflow.subtract(acc.totalOutflow);
    final double imbalanceRatio = calculateImbalanceRatio(acc.totalInflow, acc.totalOutflow);
    final CrossChainFlowAccumulator result = new CrossChainFlowAccumulator(
        acc.bridgeAddress, acc.protocol, acc.windowEnd);
    result.token = acc.token;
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

    merged.token = a.token != null ? a.token : b.token;
    merged.totalInflow = a.totalInflow.add(b.totalInflow);
    merged.totalOutflow = a.totalOutflow.add(b.totalOutflow);
    merged.netFlow = merged.totalInflow.subtract(merged.totalOutflow);
    merged.imbalanceRatio = calculateImbalanceRatio(merged.totalInflow, merged.totalOutflow);

    return merged;
  }
}
