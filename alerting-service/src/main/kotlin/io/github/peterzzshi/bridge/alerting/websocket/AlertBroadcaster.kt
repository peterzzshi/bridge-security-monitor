package io.github.peterzzshi.bridge.alerting.websocket

import com.fasterxml.jackson.databind.ObjectMapper
import io.github.peterzzshi.bridge.alerting.model.Alert
import io.ktor.websocket.CloseReason
import io.ktor.websocket.DefaultWebSocketSession
import io.ktor.websocket.Frame
import io.ktor.websocket.close
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.ClosedSendChannelException
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.withTimeout
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap

data class Connection(
    val session: DefaultWebSocketSession,
    val filters: AlertFilters?
)

open class AlertBroadcaster(
    private val mapper: ObjectMapper
) {
    private val logger = LoggerFactory.getLogger(javaClass)
    private val connections = ConcurrentHashMap<String, Connection>()

    fun addConnection(
        sessionId: String,
        session: DefaultWebSocketSession,
        filters: AlertFilters?
    ) {
        connections[sessionId] = Connection(session, filters)
        logger.info("WebSocket connected: $sessionId (total: ${connections.size})")
    }

    suspend fun removeConnection(sessionId: String) {
        val connection = connections.remove(sessionId)
        if (connection != null) {
            runCatching {
                connection.session.close(CloseReason(CloseReason.Codes.NORMAL, "Connection removed"))
            }.onFailure { e ->
                logger.warn("Error closing session $sessionId: ${e.message}")
            }
        }
        logger.info("WebSocket disconnected: $sessionId (total: ${connections.size})")
    }

    open suspend fun broadcast(alert: Alert) {
        val json = mapper.writeValueAsString(alert)
        val frame = Frame.Text(json)
        val deadConnections = mutableListOf<String>()

        supervisorScope {
            val jobs =
                connections.map { (sessionId, connection) ->
                    sessionId to
                        async {
                            if (connection.filters == null || connection.filters.matches(alert)) {
                                try {
                                    withTimeout(5000L) {
                                        connection.session.send(frame)
                                    }
                                } catch (e: TimeoutCancellationException) {
                                    logger.warn("Timeout sending to $sessionId")
                                    synchronized(deadConnections) { deadConnections.add(sessionId) }
                                } catch (e: CancellationException) {
                                    throw e
                                } catch (e: ClosedSendChannelException) {
                                    logger.warn("Dead connection detected: $sessionId")
                                    synchronized(deadConnections) { deadConnections.add(sessionId) }
                                } catch (e: Exception) {
                                    logger.error("Failed to send to $sessionId", e)
                                    synchronized(deadConnections) { deadConnections.add(sessionId) }
                                }
                            }
                        }
                }
            jobs.forEach { (_, deferred) -> deferred.await() }
        }

        deadConnections.forEach { removeConnection(it) }
    }

    fun connectionCount(): Int = connections.size
}
