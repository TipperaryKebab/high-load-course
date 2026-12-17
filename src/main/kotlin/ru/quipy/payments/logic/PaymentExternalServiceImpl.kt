package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.reactor.awaitSingle
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import reactor.netty.http.client.HttpClient
import ru.quipy.common.utils.LeakingBucketRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.time.Duration
import java.util.UUID

internal const val RESULT_RESERVE_MILLIS = 300L
private const val TARGET_RPS = 1_000

class PaymentExternalSystemAdapterImpl(
    override val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val client: HttpClient,
    private val endpoint: String,
    private val mapper: ObjectMapper,
    private val meterRegistry: MeterRegistry,
) : PaymentExternalSystemAdapter {
    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val rate = minOf(TARGET_RPS, properties.rateLimitPerSec)
    private val rateLimiter = LeakingBucketRateLimiter(
        rate.toLong(), Duration.ofSeconds(1), (properties.rateLimitPerSec - rate).coerceAtLeast(1)
    )

    override suspend fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        val transactionId = UUID.randomUUID()
        val submittedAt = now()
        paymentESService.update(paymentId) {
            it.logSubmission(true, transactionId, submittedAt, Duration.ofMillis(submittedAt - paymentStartedAt))
        }

        val sendDeadline = deadline - RESULT_RESERVE_MILLIS
        var timer: Timer.Sample? = null
        var outcome = "cancelled"
        try {
            outcome = withTimeoutOrNull(sendDeadline - now()) {
                rateLimiter.acquire()
                val remaining = sendDeadline - now()
                if (remaining <= 0) return@withTimeoutOrNull "not_sent"
                timer = Timer.start()
                sendPayment(paymentId, transactionId, amount, Duration.ofMillis(remaining))
            } ?: if (timer == null) "not_sent" else "client_timeout"
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            outcome = "transport_error"
        } finally {
            val success = outcome == "success"
            timer?.let {
                val tags = arrayOf("service", serviceName, "account", accountName, "outcome", outcome)
                it.stop(meterRegistry.timer("shop.payment.provider.call", *tags))
                meterRegistry.counter("shop.payment.provider.calls", *tags).increment()
            }
            meterRegistry.counter(
                "shop.payment.attempts", "service", serviceName, "account", accountName,
                "result", if (success) "success" else "failed", "attempts", if (timer == null) "0" else "1"
            ).increment()
            withContext(NonCancellable) {
                paymentESService.update(paymentId) {
                    it.logProcessing(success, now(), transactionId, reason = outcome.takeUnless { success })
                }
            }
        }
    }

    private suspend fun sendPayment(paymentId: UUID, transactionId: UUID, amount: Int, timeout: Duration): String {
        val (status, payload) = client.post()
            .uri("$endpoint&transactionId=$transactionId&paymentId=$paymentId&amount=$amount&timeout=$timeout")
            .responseSingle { res, body ->
                body.asString().defaultIfEmpty("").map { res.status().code() to it }
            }
            .awaitSingle()

        val response = runCatching { mapper.readValue(payload, ExternalSysResponse::class.java) }.getOrNull()
        return when {
            status == 408 || response?.message == "Timeout" -> "provider_timeout"
            status == 429 -> "rate_limited"
            status == 509 -> "parallel_limited"
            response == null || response.paymentId != paymentId.toString() ||
                response.transactionId != transactionId.toString() -> "invalid_response"
            status in 200..299 && response.result -> "success"
            response.message == "Temporary error" -> "temporary_error"
            else -> "rejected"
        }
    }

    override fun price() = properties.price
    override fun isEnabled() = properties.enabled
    override fun name() = properties.accountName
}

fun now() = System.currentTimeMillis()
