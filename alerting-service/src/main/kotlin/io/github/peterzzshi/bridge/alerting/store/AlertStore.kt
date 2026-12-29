package io.github.peterzzshi.bridge.alerting.store

import io.github.peterzzshi.bridge.alerting.model.Alert
import io.github.peterzzshi.bridge.alerting.model.AlertDelivery
import io.github.peterzzshi.bridge.alerting.model.classifyDelivery

interface AlertStore {
    suspend fun storeAlert(alert: Alert)

    /** Alerts already stored for this bridge and chain at the same [Alert.windowEnd]. */
    suspend fun alertsAt(alert: Alert): List<Alert>

    suspend fun getRecentAlerts(
        bridgeAddress: String,
        chain: String,
        limit: Int = 100
    ): List<Alert>

    /**
     * Classify, store and notify in one step so that the lookup-classify-write sequence is
     * not split across concurrent deliveries of the same alert.
     */
    suspend fun storeIfNew(
        alert: Alert,
        onFresh: suspend (Alert) -> Unit = {},
    ): AlertDelivery {
        val delivery = classifyDelivery(alertsAt(alert), alert)
        if (delivery is AlertDelivery.Fresh) {
            storeAlert(delivery.alert)
            onFresh(delivery.alert)
        }
        return delivery
    }
}
