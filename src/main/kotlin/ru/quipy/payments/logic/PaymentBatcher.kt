package ru.quipy.payments.logic

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.reactor.awaitSingle
import reactor.core.publisher.Mono
import reactor.netty.http.client.HttpClient
import java.time.Duration
import java.util.UUID

internal data class ProviderResponse(val status: Int, val body: ExternalSysResponse?)

internal class PaymentBatcher(
    scope: CoroutineScope,
    private val client: HttpClient,
    private val endpoint: String,
    private val account: PaymentAccountProperties,
    private val acquirePermit: suspend () -> Unit,
    private val onSent: (Int) -> Unit,
) {
    private data class Request(val paymentId: UUID, val transactionId: UUID, val amount: Int)
    private data class Batch(val serviceName: String, val accountName: String, val requests: List<Request>)
    private data class Response(val responses: List<ExternalSysResponse>)
    private data class Call(val request: Request, val deadline: Long, val result: CompletableDeferred<ProviderResponse>)

    private val mapper = jacksonObjectMapper()
    private val queue = Channel<Call>(BATCH_SIZE)

    init {
        scope.launch {
            for (first in queue) {
                val calls = mutableListOf(first)
                drain(calls)
                if (calls.size < BATCH_SIZE) {
                    delay(BATCH_WAIT_MS)
                    drain(calls)
                }
                for (group in calls.groupBy { it.deadline / RESULT_RESERVE_MILLIS }.values) {
                    launch { dispatch(group) }
                }
            }
        }
    }

    private fun drain(calls: MutableList<Call>) {
        while (calls.size < BATCH_SIZE) calls.add(queue.tryReceive().getOrNull() ?: break)
    }

    suspend fun send(id: UUID, transactionId: UUID, amount: Int, deadline: Long): ProviderResponse {
        val result = CompletableDeferred<ProviderResponse>()
        try {
            queue.send(Call(Request(id, transactionId, amount), deadline, result))
            return result.await()
        } finally {
            result.cancel()
        }
    }

    private suspend fun dispatch(calls: List<Call>) {
        acquirePermit()
        val start = now()
        val active = calls.filter { it.result.isActive && it.deadline > start }
        if (active.isEmpty()) return
        val budget = active.minOf { it.deadline } - start
        try {
            val batch = Batch(account.serviceName, account.accountName, active.map { it.request })
            val payload = mapper.writeValueAsBytes(batch)
            val (status, data) = withTimeout(budget) {
                client.doAfterRequest { _, _ -> onSent(active.size) }
                    .headers { it.set("Content-Type", "application/json") }
                    .put()
                    .uri("$endpoint?timeout=${Duration.ofMillis(budget)}")
                    .send { _, out -> out.sendByteArray(Mono.just(payload)) }
                    .responseSingle { res, body ->
                        body.asByteArray().defaultIfEmpty(byteArrayOf()).map {
                            res.status().code() to it
                        }
                    }
                    .awaitSingle()
            }
            val items = runCatching { mapper.readValue(data, Response::class.java).responses }
                .getOrDefault(emptyList()).associateBy { it.transactionId }
            for (call in active) {
                val item = items[call.request.transactionId.toString()]
                call.result.complete(ProviderResponse(status, item))
            }
        } catch (e: Exception) {
            active.forEach { it.result.completeExceptionally(e) }
        }
    }

    private companion object {
        const val BATCH_WAIT_MS = 50L
        const val BATCH_SIZE = 100
    }
}
