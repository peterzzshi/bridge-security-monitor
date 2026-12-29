package io.github.peterzzshi.bridge.alerting.model

import java.time.Instant

/**
 * The identity of an alert within a window. A replay re-emits the same window, so two alerts
 * with equal keys are the same alert, regardless of the aggregates they carry.
 *
 * [token] identifies the asset for local-window alert types; null for cross-chain types.
 * [transactionHash] is set only for reentrancy alerts, where identity is per transaction
 * rather than per time window; for those alerts windowStart and windowEnd are set to EPOCH.
 */
data class AlertIdentity(
    val alertType: String,
    val bridgeAddress: String,
    val token: String?,
    val windowStart: Instant,
    val windowEnd: Instant,
    val transactionHash: String? = null,
)

val Alert.identity: AlertIdentity
    get() =
        when (this) {
            is TransferVolumeAlert ->
                AlertIdentity(
                    alertType,
                    bridgeAddress,
                    token,
                    windowStart,
                    windowEnd,
                )
            is SupplyTrackingAlert ->
                AlertIdentity(
                    alertType,
                    bridgeAddress,
                    wrappedToken,
                    windowStart,
                    windowEnd,
                )
            is CrossChainFlowAlert ->
                AlertIdentity(alertType, bridgeAddress, null, windowStart, windowEnd)
            is ExploitDetectionAlert ->
                AlertIdentity(alertType, bridgeAddress, token, windowStart, windowEnd)
            is ReentrancyAlert ->
                AlertIdentity(alertType, bridgeAddress, null, Instant.EPOCH, Instant.EPOCH, transactionHash)
            is UnusualSizeAlert ->
                AlertIdentity(alertType, bridgeAddress, token, windowStart, windowEnd)
            is CrossChainCorrelationAlert ->
                AlertIdentity(alertType, bridgeAddress, null, windowStart, windowEnd, messageHash)
        }
