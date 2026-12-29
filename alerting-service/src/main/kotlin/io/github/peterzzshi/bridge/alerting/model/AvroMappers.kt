package io.github.peterzzshi.bridge.alerting.model

import java.math.BigInteger
import io.github.peterzzshi.bridge.schema.alert.CrossChainCorrelationAlert as AvroCrossChainCorrelationAlert
import io.github.peterzzshi.bridge.schema.alert.CrossChainFlowAlert as AvroCrossChainFlowAlert
import io.github.peterzzshi.bridge.schema.alert.ExploitDetectionAlert as AvroExploitDetectionAlert
import io.github.peterzzshi.bridge.schema.alert.ReentrancyAlert as AvroReentrancyAlert
import io.github.peterzzshi.bridge.schema.alert.SupplyTrackingAlert as AvroSupplyTrackingAlert
import io.github.peterzzshi.bridge.schema.alert.TransferVolumeAlert as AvroTransferVolumeAlert
import io.github.peterzzshi.bridge.schema.alert.UnusualSizeAlert as AvroUnusualSizeAlert

fun AvroTransferVolumeAlert.toKotlinAlert(): TransferVolumeAlert =
    TransferVolumeAlert(
        bridgeAddress = this.bridgeAddress.toString(),
        chain = this.chain.toString(),
        protocol = BridgeProtocol.valueOf(this.protocol.name),
        windowStart = this.windowStart,
        windowEnd = this.windowEnd,
        severity = Severity.valueOf(this.severity.name),
        alertType = this.alertType.toString(),
        lockCount = this.lockCount,
        unlockCount = this.unlockCount,
        totalLockAmount = BigInteger(this.totalLockAmount.toString()),
        totalUnlockAmount = BigInteger(this.totalUnlockAmount.toString()),
        token = this.token?.toString(),
        tokenSymbol = this.tokenSymbol?.toString(),
    )

fun AvroSupplyTrackingAlert.toKotlinAlert(): SupplyTrackingAlert =
    SupplyTrackingAlert(
        bridgeAddress = this.bridgeAddress.toString(),
        chain = this.chain.toString(),
        protocol = BridgeProtocol.valueOf(this.protocol.name),
        windowStart = this.windowStart,
        windowEnd = this.windowEnd,
        severity = Severity.valueOf(this.severity.name),
        alertType = this.alertType.toString(),
        mintCount = this.mintCount,
        burnCount = this.burnCount,
        totalMinted = BigInteger(this.totalMinted.toString()),
        totalBurned = BigInteger(this.totalBurned.toString()),
        netMinted = BigInteger(this.netMinted.toString()),
        wrappedToken = this.wrappedToken?.toString(),
        tokenSymbol = this.tokenSymbol?.toString(),
    )

fun AvroCrossChainFlowAlert.toKotlinAlert(): CrossChainFlowAlert =
    CrossChainFlowAlert(
        bridgeAddress = this.bridgeAddress.toString(),
        protocol = BridgeProtocol.valueOf(this.protocol.name),
        windowStart = this.windowStart,
        windowEnd = this.windowEnd,
        severity = Severity.valueOf(this.severity.name),
        alertType = this.alertType.toString(),
        totalInflow = BigInteger(this.totalInflow.toString()),
        totalOutflow = BigInteger(this.totalOutflow.toString()),
        netFlow = BigInteger(this.netFlow.toString()),
        imbalanceRatio = this.imbalanceRatio,
        token = this.token?.toString(),
        tokenSymbol = this.tokenSymbol?.toString(),
    )

fun AvroExploitDetectionAlert.toKotlinAlert(): ExploitDetectionAlert =
    ExploitDetectionAlert(
        bridgeAddress = this.bridgeAddress.toString(),
        chain = this.chain.toString(),
        protocol = BridgeProtocol.valueOf(this.protocol.name),
        windowStart = this.windowStart,
        windowEnd = this.windowEnd,
        severity = Severity.valueOf(this.severity.name),
        alertType = this.alertType.toString(),
        token = this.token?.toString(),
        suspiciousPatterns =
            this.suspiciousPatterns.mapNotNull { pattern ->
                runCatching { SuspiciousPattern.valueOf(pattern.name) }.getOrNull()
            },
        largestSingleTransfer = BigInteger(this.largestSingleTransfer.toString()),
        rapidTransferCount = this.rapidTransferCount,
        totalLocked = BigInteger(this.totalLocked.toString()),
        totalUnlocked = BigInteger(this.totalUnlocked.toString()),
        totalMinted = BigInteger(this.totalMinted.toString()),
        totalBurned = BigInteger(this.totalBurned.toString()),
    )

fun AvroReentrancyAlert.toKotlinAlert(): ReentrancyAlert =
    ReentrancyAlert(
        bridgeAddress = this.bridgeAddress.toString(),
        chain = this.chain.toString(),
        windowStart = this.windowStart,
        windowEnd = this.windowEnd,
        severity = Severity.valueOf(this.severity.name),
        alertType = this.alertType.toString(),
        transactionHash = this.transactionHash.toString(),
        lockCount = this.lockCount,
        unlockCount = this.unlockCount,
    )

fun AvroCrossChainCorrelationAlert.toKotlinAlert(): CrossChainCorrelationAlert =
    CrossChainCorrelationAlert(
        messageHash = this.messageHash.toString(),
        bridgeAddress = this.bridgeAddress.toString(),
        protocol = BridgeProtocol.valueOf(this.protocol.name),
        windowStart = this.windowStart,
        windowEnd = this.windowEnd,
        severity = Severity.valueOf(this.severity.name),
        alertType = this.alertType.toString(),
        patterns = this.patterns.map { CrossChainPattern.valueOf(it.name) },
        lockChain = this.lockChain,
        unlockChain = this.unlockChain,
        lockAmount = this.lockAmount?.let { BigInteger(it.toString()) },
        unlockAmount = this.unlockAmount?.let { BigInteger(it.toString()) },
        timeDelta = this.timeDelta,
    )

fun AvroUnusualSizeAlert.toKotlinAlert(): UnusualSizeAlert =
    UnusualSizeAlert(
        bridgeAddress = this.bridgeAddress.toString(),
        chain = this.chain.toString(),
        token = this.token?.toString(),
        tokenSymbol = this.tokenSymbol?.toString(),
        windowStart = this.windowStart,
        windowEnd = this.windowEnd,
        severity = Severity.valueOf(this.severity.name),
        alertType = this.alertType.toString(),
        count = this.count,
        mean = this.mean,
        stddev = this.stddev,
    )
