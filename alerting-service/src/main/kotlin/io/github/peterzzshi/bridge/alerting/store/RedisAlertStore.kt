package io.github.peterzzshi.bridge.alerting.store

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import io.github.peterzzshi.bridge.alerting.model.Alert
import io.github.peterzzshi.bridge.alerting.model.AlertDelivery
import io.github.peterzzshi.bridge.alerting.model.CrossChainCorrelationAlert
import io.github.peterzzshi.bridge.alerting.model.CrossChainFlowAlert
import io.github.peterzzshi.bridge.alerting.model.ExploitDetectionAlert
import io.github.peterzzshi.bridge.alerting.model.ReentrancyAlert
import io.github.peterzzshi.bridge.alerting.model.SupplyTrackingAlert
import io.github.peterzzshi.bridge.alerting.model.TransferVolumeAlert
import io.github.peterzzshi.bridge.alerting.model.UnusualSizeAlert
import io.github.peterzzshi.bridge.alerting.model.classifyDelivery
import io.github.peterzzshi.bridge.alerting.model.identity
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import redis.clients.jedis.JedisPool
import redis.clients.jedis.params.ZAddParams

class RedisAlertStore(
    private val jedisPool: JedisPool,
    private val mapper: ObjectMapper,
    private val retentionLimit: Int = 100,
    private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO
) : AlertStore {
    private val logger = LoggerFactory.getLogger(javaClass)

    // Single writer mutex to serialize all alert storage operations
    private val writeMutex = Mutex()

    override suspend fun storeAlert(alert: Alert): Unit =
        writeMutex.withLock {
            withContext(ioDispatcher) {
                val key = buildKey(alert)
                val score = alert.windowEnd.toEpochMilli().toDouble()
                val json = mapper.writeValueAsString(alert)

                jedisPool.resource.use { jedis ->
                    val pipeline = jedis.pipelined()
                    pipeline.zadd(key, score, json, ZAddParams().gt())
                    pipeline.zremrangeByRank(key, 0, -(retentionLimit + 1).toLong())
                    pipeline.sync()
                }
            }
        }

    /**
     * Lookup, classify and write happen inside the write mutex in a single pipeline, so two
     * concurrent deliveries of the same alert cannot both classify as Fresh. The broadcast
     * callback runs after the mutex is released.
     */
    override suspend fun storeIfNew(
        alert: Alert,
        onFresh: suspend (Alert) -> Unit
    ): AlertDelivery {
        val delivery =
            writeMutex.withLock {
                withContext(ioDispatcher) {
                    val key = buildKey(alert)
                    val score = alert.windowEnd.toEpochMilli().toDouble()
                    val json = mapper.writeValueAsString(alert)

                    jedisPool.resource.use { jedis ->
                        val existing =
                            jedis
                                .zrange(key, 0, -1)
                                .mapNotNull { stored ->
                                    runCatching { deserializeAlert(stored) }
                                        .onFailure { e ->
                                            logger.warn("Failed to deserialize alert from Redis: ${e.message}")
                                        }.getOrNull()
                                }
                        val classified = classifyDelivery(existing, alert)
                        if (classified is AlertDelivery.Fresh) {
                            val staleMembers =
                                existing
                                    .filter { it.identity == alert.identity }
                                    .map { mapper.writeValueAsString(it) }
                            val pipeline = jedis.pipelined()
                            staleMembers.forEach { pipeline.zrem(key, it) }
                            pipeline.zadd(key, score, json)
                            pipeline.zremrangeByRank(key, 0, -(retentionLimit + 1).toLong())
                            pipeline.sync()
                        }
                        classified
                    }
                }
            }
        if (delivery is AlertDelivery.Fresh) {
            onFresh(delivery.alert)
        }
        return delivery
    }

    override suspend fun alertsAt(alert: Alert): List<Alert> =
        withContext(ioDispatcher) {
            val key = buildKey(alert)
            jedisPool.resource.use { jedis ->
                val deserialized =
                    jedis.zrange(key, 0, -1).mapNotNull { json ->
                        runCatching {
                            deserializeAlert(json)
                        }.onFailure { e ->
                            logger.warn("Failed to deserialize alert from Redis: ${e.message}")
                        }.getOrNull()
                    }
                deserialized.filter { existing ->
                    existing.bridgeAddress == alert.bridgeAddress &&
                        existing.alertType == alert.alertType
                }
            }
        }

    override suspend fun getRecentAlerts(
        bridgeAddress: String,
        chain: String,
        limit: Int
    ): List<Alert> =
        withContext(ioDispatcher) {
            val key = "bridge:alerts:$bridgeAddress:$chain"
            jedisPool.resource.use { jedis ->
                val jsons = jedis.zrevrange(key, 0, (limit - 1).toLong())
                jsons.mapNotNull { json ->
                    runCatching {
                        deserializeAlert(json)
                    }.onFailure { e ->
                        logger.warn("Failed to deserialize alert from Redis: ${e.message}")
                    }.getOrNull()
                }
            }
        }

    private fun buildKey(alert: Alert): String {
        val chain =
            when (alert) {
                is TransferVolumeAlert -> alert.chain
                is SupplyTrackingAlert -> alert.chain
                is ExploitDetectionAlert -> alert.chain
                is ReentrancyAlert -> alert.chain
                is UnusualSizeAlert -> alert.chain
                is CrossChainFlowAlert -> "cross-chain"
                is CrossChainCorrelationAlert -> "cross-chain"
            }
        return "bridge:alerts:${alert.bridgeAddress}:$chain"
    }

    private fun deserializeAlert(json: String): Alert {
        val tree = mapper.readTree(json)
        // Jackson writes snake_case due to PropertyNamingStrategies.SNAKE_CASE
        val alertType =
            tree["alert_type"]?.asText()
                ?: throw IllegalArgumentException("Missing alert_type field in stored JSON")

        return when (alertType) {
            "TRANSFER_VOLUME" -> mapper.readValue<TransferVolumeAlert>(json)
            "SUPPLY_TRACKING" -> mapper.readValue<SupplyTrackingAlert>(json)
            "CROSS_CHAIN_FLOW" -> mapper.readValue<CrossChainFlowAlert>(json)
            "EXPLOIT_DETECTION" -> mapper.readValue<ExploitDetectionAlert>(json)
            "REENTRANCY" -> mapper.readValue<ReentrancyAlert>(json)
            "UNUSUAL_SIZE" -> mapper.readValue<UnusualSizeAlert>(json)
            "CROSS_CHAIN_CORRELATION" -> mapper.readValue<CrossChainCorrelationAlert>(json)
            else -> throw IllegalArgumentException("Unknown alert type: $alertType")
        }
    }
}
