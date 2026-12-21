package io.github.peterzzshi.bridge.mappers;

import io.github.peterzzshi.bridge.model.CrossChainCorrelationAccumulator;
import io.github.peterzzshi.bridge.model.CrossChainFlowAccumulator;
import io.github.peterzzshi.bridge.model.ExploitDetectionAccumulator;
import io.github.peterzzshi.bridge.model.ReentrancyAccumulator;
import io.github.peterzzshi.bridge.model.SupplyTrackingAccumulator;
import io.github.peterzzshi.bridge.model.TransferVolumeAccumulator;
import io.github.peterzzshi.bridge.model.UnusualSizeAccumulator;
import io.github.peterzzshi.bridge.schema.alert.Severity;
import java.math.BigInteger;

/**
 * Computes alert severity from aggregated data. Thresholds are calibrated for demonstration
 * purposes and would need tuning based on actual bridge activity patterns.
 *
 * All thresholds are scaled to 18 decimals to match normalized amounts.
 */
public final class AlertSeverity {

  private static final BigInteger TRANSFER_CRITICAL = new BigInteger("1000000000000000000000000");
  private static final BigInteger TRANSFER_HIGH = new BigInteger("100000000000000000000000");
  private static final BigInteger TRANSFER_MEDIUM = new BigInteger("10000000000000000000000");

  private static final BigInteger SUPPLY_CRITICAL = new BigInteger("500000000000000000000000");
  private static final BigInteger SUPPLY_HIGH = new BigInteger("50000000000000000000000");
  private static final BigInteger SUPPLY_MEDIUM = new BigInteger("5000000000000000000000");

  private AlertSeverity() {
  }

  public static Severity compute(final TransferVolumeAccumulator acc) {
    final BigInteger totalVolume = acc.totalLockAmount.add(acc.totalUnlockAmount);
    if (totalVolume.compareTo(TRANSFER_CRITICAL) > 0) {
      return Severity.CRITICAL;
    }
    if (totalVolume.compareTo(TRANSFER_HIGH) > 0) {
      return Severity.HIGH;
    }
    if (totalVolume.compareTo(TRANSFER_MEDIUM) > 0) {
      return Severity.MEDIUM;
    }
    return Severity.LOW;
  }

  public static Severity compute(final SupplyTrackingAccumulator acc) {
    final BigInteger absNetMinted = acc.netMinted.abs();
    if (acc.mintCount == 0 && acc.burnCount > 0 && absNetMinted.compareTo(SUPPLY_CRITICAL) > 0) {
      return Severity.CRITICAL;
    }
    if (absNetMinted.compareTo(SUPPLY_CRITICAL) > 0) {
      return Severity.CRITICAL;
    }
    if (absNetMinted.compareTo(SUPPLY_HIGH) > 0) {
      return Severity.HIGH;
    }
    if (absNetMinted.compareTo(SUPPLY_MEDIUM) > 0) {
      return Severity.MEDIUM;
    }
    return Severity.LOW;
  }

  public static Severity compute(final CrossChainFlowAccumulator acc) {
    if (acc.imbalanceRatio > 0.5) {
      return Severity.CRITICAL;
    }
    if (acc.imbalanceRatio > 0.3) {
      return Severity.HIGH;
    }
    if (acc.imbalanceRatio > 0.15) {
      return Severity.MEDIUM;
    }
    return Severity.LOW;
  }

  public static Severity compute(final ExploitDetectionAccumulator acc) {
    final int patternCount = acc.suspiciousPatterns.size();
    if (patternCount > 2) {
      return Severity.CRITICAL;
    }
    if (patternCount == 2) {
      return Severity.HIGH;
    }
    if (patternCount == 1) {
      return Severity.MEDIUM;
    }
    return Severity.LOW;
  }

  public static Severity compute(final ReentrancyAccumulator acc) {
    final int maxCalls = Math.max(acc.lockCount, acc.unlockCount);
    if (maxCalls > 5) {
      return Severity.CRITICAL;
    }
    if (maxCalls > 2) {
      return Severity.HIGH;
    }
    if (maxCalls == 2) {
      return Severity.MEDIUM;
    }
    return Severity.LOW;
  }

  /**
   * A missing leg scores above a matching pair: value appearing with no lock behind it, or a lock
   * that never unlocks, outranks an amount discrepancy between two legs that do exist.
   */
  public static Severity compute(final CrossChainCorrelationAccumulator acc) {
    if (!acc.hasLock || !acc.hasUnlock) {
      return Severity.HIGH;
    }
    if (!acc.patterns.isEmpty()) {
      return Severity.CRITICAL;
    }
    return Severity.LOW;
  }

  public static Severity compute(final UnusualSizeAccumulator acc) {
    if (acc.count < 100) {
      return Severity.LOW;
    }
    return Severity.MEDIUM;
  }
}
