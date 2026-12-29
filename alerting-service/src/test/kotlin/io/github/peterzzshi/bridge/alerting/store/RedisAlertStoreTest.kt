package io.github.peterzzshi.bridge.alerting.store

import io.github.peterzzshi.bridge.alerting.model.Alert
import io.github.peterzzshi.bridge.alerting.model.AlertDelivery
import io.github.peterzzshi.bridge.alerting.model.BridgeProtocol
import io.github.peterzzshi.bridge.alerting.model.CrossChainCorrelationAlert
import io.github.peterzzshi.bridge.alerting.model.CrossChainFlowAlert
import io.github.peterzzshi.bridge.alerting.model.ExploitDetectionAlert
import io.github.peterzzshi.bridge.alerting.model.ReentrancyAlert
import io.github.peterzzshi.bridge.alerting.model.Severity
import io.github.peterzzshi.bridge.alerting.model.SupplyTrackingAlert
import io.github.peterzzshi.bridge.alerting.model.TransferVolumeAlert
import io.github.peterzzshi.bridge.alerting.model.UnusualSizeAlert
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.math.BigInteger
import java.time.Instant

class RedisAlertStoreTest {
    private lateinit var store: MockRedisAlertStore

    @BeforeEach
    fun setup() {
        store = MockRedisAlertStore()
    }

    @Test
    fun `storeAlert stores alert`() =
        runBlocking {
            val alert = createTransferVolumeAlert()
            store.storeAlert(alert)

            val stored = store.getRecentAlerts("0xBridge123", "ethereum", 10)
            assertEquals(1, stored.size)
        }

    @Test
    fun `getRecentAlerts returns alerts in reverse chronological order`() =
        runBlocking {
            val older =
                createTransferVolumeAlert().copy(
                    windowEnd = Instant.now().minusSeconds(600)
                )
            val newer =
                createTransferVolumeAlert().copy(
                    windowEnd = Instant.now().minusSeconds(300)
                )
            val newest =
                createTransferVolumeAlert().copy(
                    windowEnd = Instant.now()
                )

            store.storeAlert(older)
            store.storeAlert(newer)
            store.storeAlert(newest)

            val alerts = store.getRecentAlerts("0xBridge123", "ethereum", 10)
            assertEquals(3, alerts.size)
            assertEquals(newest.windowEnd, alerts[0].windowEnd)
            assertEquals(newer.windowEnd, alerts[1].windowEnd)
            assertEquals(older.windowEnd, alerts[2].windowEnd)
        }

    @Test
    fun `storeAlert caps at limit`() =
        runBlocking {
            repeat(150) { i ->
                val alert =
                    createTransferVolumeAlert().copy(
                        windowEnd = Instant.now().plusSeconds(i.toLong())
                    )
                store.storeAlert(alert)
            }

            val alerts = store.getRecentAlerts("0xBridge123", "ethereum", 200)
            assertEquals(100, alerts.size)
        }

    @Test
    fun `getRecentAlerts filters by bridgeAddress and chain`() =
        runBlocking {
            val ethAlert = createTransferVolumeAlert()
            val solAlert = createSupplyTrackingAlert()

            store.storeAlert(ethAlert)
            store.storeAlert(solAlert)

            val ethAlerts = store.getRecentAlerts("0xBridge123", "ethereum", 10)
            assertEquals(1, ethAlerts.size)
            assertTrue(ethAlerts.first() is TransferVolumeAlert)
            assertEquals("0xBridge123", ethAlerts.first().bridgeAddress)

            val solAlerts = store.getRecentAlerts("0xBridge456", "solana", 10)
            assertEquals(1, solAlerts.size)
            assertTrue(solAlerts.first() is SupplyTrackingAlert)
        }

    private fun createTransferVolumeAlert() =
        TransferVolumeAlert(
            bridgeAddress = "0xBridge123",
            chain = "ethereum",
            protocol = BridgeProtocol.wormhole,
            windowStart = Instant.now().minusSeconds(300),
            windowEnd = Instant.now(),
            severity = Severity.HIGH,
            lockCount = 5,
            unlockCount = 3,
            totalLockAmount = BigInteger.valueOf(1000000),
            totalUnlockAmount = BigInteger.valueOf(500000),
            token = null,
            tokenSymbol = "USDC"
        )

    private fun createSupplyTrackingAlert() =
        SupplyTrackingAlert(
            bridgeAddress = "0xBridge456",
            chain = "solana",
            protocol = BridgeProtocol.layerzero,
            windowStart = Instant.now().minusSeconds(300),
            windowEnd = Instant.now(),
            severity = Severity.MEDIUM,
            mintCount = 10,
            burnCount = 8,
            totalMinted = BigInteger.valueOf(2000000),
            totalBurned = BigInteger.valueOf(1800000),
            netMinted = BigInteger.valueOf(200000),
            wrappedToken = null,
            tokenSymbol = "USDT"
        )

    @Test
    fun `storeIfNew stores fresh alert and invokes callback`() =
        runBlocking {
            var callbackAlert: Alert? = null
            val alert = createTransferVolumeAlert()
            val delivery = store.storeIfNew(alert) { callbackAlert = it }

            assertInstanceOf(AlertDelivery.Fresh::class.java, delivery)
            assertEquals(alert, callbackAlert)
            assertEquals(1, store.getRecentAlerts("0xBridge123", "ethereum", 10).size)
        }

    @Test
    fun `storeIfNew returns Replay and skips callback for duplicate`() =
        runBlocking {
            val alert = createTransferVolumeAlert()
            store.storeIfNew(alert) {}
            var callbackInvoked = false
            val delivery = store.storeIfNew(alert) { callbackInvoked = true }

            assertInstanceOf(AlertDelivery.Replay::class.java, delivery)
            assertEquals(false, callbackInvoked)
        }

    @Test
    fun `storeIfNew uses token in identity so same window different tokens both store`() =
        runBlocking {
            val usdc = createTransferVolumeAlert().copy(token = "0xUSDC", tokenSymbol = "USDC")
            val weth = createTransferVolumeAlert().copy(token = "0xWETH", tokenSymbol = "WETH")
            store.storeIfNew(usdc) {}
            val delivery = store.storeIfNew(weth) {}

            assertInstanceOf(AlertDelivery.Fresh::class.java, delivery)
            assertEquals(2, store.getRecentAlerts("0xBridge123", "ethereum", 10).size)
        }

    class MockRedisAlertStore : AlertStore {
        private val storage = mutableMapOf<String, MutableList<Pair<Double, Alert>>>()

        override suspend fun storeAlert(alert: Alert) {
            val key = "bridge:alerts:${alert.bridgeAddress}:${getChain(alert)}"
            val score = alert.windowEnd.toEpochMilli().toDouble()

            val list = storage.getOrPut(key) { mutableListOf() }
            list.add(score to alert)
            storage[key] =
                list
                    .sortedByDescending { it.first }
                    .take(100)
                    .toMutableList()
        }

        override suspend fun alertsAt(alert: Alert): List<Alert> {
            val key = "bridge:alerts:${alert.bridgeAddress}:${getChain(alert)}"
            val score = alert.windowEnd.toEpochMilli().toDouble()

            return storage[key]
                ?.filter { it.first == score }
                ?.map { it.second }
                ?: emptyList()
        }

        override suspend fun getRecentAlerts(
            bridgeAddress: String,
            chain: String,
            limit: Int
        ): List<Alert> {
            val key = "bridge:alerts:$bridgeAddress:$chain"
            return storage[key]
                ?.take(limit)
                ?.map { it.second }
                ?: emptyList()
        }

        private fun getChain(alert: Alert): String =
            when (alert) {
                is TransferVolumeAlert -> alert.chain
                is SupplyTrackingAlert -> alert.chain
                is ExploitDetectionAlert -> alert.chain
                is ReentrancyAlert -> alert.chain
                is UnusualSizeAlert -> alert.chain
                is CrossChainFlowAlert -> "cross-chain"
                is CrossChainCorrelationAlert -> "cross-chain"
            }
    }
}
