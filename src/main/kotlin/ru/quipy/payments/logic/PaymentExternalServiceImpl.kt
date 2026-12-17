package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.reactor.awaitSingle
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withTimeoutOrNull
import reactor.netty.http.client.HttpClient
import ru.quipy.common.utils.LeakingBucketRateLimiter
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit

internal const val RESULT_RESERVE_MILLIS = 300L

class PaymentExternalSystemAdapterImpl(
    override val properties: PaymentAccountProperties,
    paymentProviderHostPort: String,
    token: String,
    private val meterRegistry: MeterRegistry,
    client: HttpClient,
    batchScope: CoroutineScope? = null,
) : PaymentExternalSystemAdapter {

    companion object {
        private val mapper = ObjectMapper().registerKotlinModule()
        private const val TARGET_RPS = 1_000

        internal fun paymentRateLimiter(limit: Int): LeakingBucketRateLimiter {
            val spare = (limit - TARGET_RPS).coerceAtLeast(0)
            val rate = limit - spare / 2
            val burst = (spare / 4).coerceAtLeast(1)
            return LeakingBucketRateLimiter(rate.toLong(), Duration.ofSeconds(1), burst)
        }

        private fun encode(value: String) = URLEncoder.encode(value, StandardCharsets.UTF_8)
    }

    private data class AttemptResult(val outcome: String) {
        val success: Boolean get() = outcome == "success"
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val endpoint = "http://$paymentProviderHostPort/external/process" +
        "?serviceName=${encode(serviceName)}&token=${encode(token)}&accountName=${encode(accountName)}"
    private val rateLimiter = paymentRateLimiter(properties.rateLimitPerSec)
    private val sent = meterRegistry.counter("shop.payment.provider.sent", "service", serviceName, "account", accountName)
    private val protocolCounters = ConcurrentHashMap<String, Counter>()
    private val client = client.doOnResponse { response, _ ->
        protocolCounters.computeIfAbsent(response.version().text()) {
            meterRegistry.counter("shop.payment.provider.protocol.calls", "service", serviceName, "account", accountName, "protocol", it)
        }.increment()
    }.doAfterRequest { _, _ -> if (batchScope == null) sent.increment() }
    private val batcher = batchScope?.let { scope ->
        PaymentBatcher(
            scope, this.client, "http://$paymentProviderHostPort/external/process/bulk", properties, rateLimiter::acquire,
        ) {
            sent.increment(it.toDouble())
        }
    }
    private val queueTime = meterRegistry.timer("shop.payment.queue", "service", serviceName, "account", accountName)
    private val resultTime = meterRegistry.timer("shop.payment.result", "service", serviceName, "account", accountName)
    private val ongoingWindow = Semaphore(properties.parallelRequests)
    private val callCounters = ConcurrentHashMap<String, Counter>()
    private val callTimers = ConcurrentHashMap<String, Timer>()

    @Volatile
    private var timeoutMillis = 0L

    init {
        Gauge.builder("shop.payment.provider.active", ongoingWindow) { (properties.parallelRequests - it.availablePermits).toDouble() }
            .tag("service", serviceName).tag("account", accountName).register(meterRegistry)
        Gauge.builder("shop.payment.provider.timeout.seconds", this) { it.timeoutMillis / 1000.0 }
            .tag("service", serviceName).tag("account", accountName).register(meterRegistry)
        meterRegistry.counter("shop.payment.provider.retries", "service", serviceName, "account", accountName)
    }

    override suspend fun performPaymentAsync(payment: Payment) {
        val transactionId = UUID.randomUUID()
        var callStartedAt: Long? = null
        val sendDeadline = payment.deadline - RESULT_RESERVE_MILLIS
        var result: AttemptResult? = null
        try {
            result = withTimeoutOrNull(sendDeadline - now()) {
                ongoingWindow.withPermit {
                    if (now() >= sendDeadline) return@withPermit AttemptResult("not_sent")

                    payment.submit(transactionId)
                    if (batcher == null) rateLimiter.acquire()
                    val startedAt = now()
                    val providerBudget = sendDeadline - startedAt
                    if (providerBudget <= 0) return@withPermit AttemptResult("not_sent")
                    queueTime.record(startedAt - payment.startedAt, TimeUnit.MILLISECONDS)
                    timeoutMillis = providerBudget
                    callStartedAt = System.nanoTime()
                    sendPayment(payment.id, transactionId, payment.amount, sendDeadline)
                }
            } ?: AttemptResult(if (callStartedAt == null) "not_sent" else "client_timeout")
        } finally {
            val outcome = result ?: AttemptResult(if (callStartedAt == null) "not_sent" else "cancelled")
            recordResult(payment, transactionId, callStartedAt, outcome)
        }
    }

    private suspend fun recordResult(payment: Payment, transactionId: UUID, callStartedAt: Long?, result: AttemptResult) {
        callStartedAt?.let { startedAt ->
            callCounter(result.outcome).increment()
            callTimer(result.outcome).record(System.nanoTime() - startedAt, TimeUnit.NANOSECONDS)
        }
        val sample = Timer.start()
        payment.finish(transactionId, result.success, result.outcome.takeUnless { result.success })
        sample.stop(resultTime)
        meterRegistry.counter(
            "shop.payment.attempts", "service", serviceName, "account", accountName,
            "result", if (result.success) "success" else "failed",
            "attempts", if (callStartedAt == null) "0" else "1",
        ).increment()
    }

    private suspend fun sendPayment(
        paymentId: UUID,
        transactionId: UUID,
        amount: Int,
        deadline: Long,
    ): AttemptResult {
        val response = try {
            batcher?.send(paymentId, transactionId, amount, deadline) ?: client.post()
                .uri("$endpoint&transactionId=$transactionId&paymentId=$paymentId&amount=$amount&timeout=${Duration.ofMillis(deadline - now())}")
                .responseSingle { status, body ->
                    body.asString().defaultIfEmpty("").map {
                        val item = runCatching { mapper.readValue(it, ExternalSysResponse::class.java) }.getOrNull()
                        ProviderResponse(status.status().code(), item)
                    }
                }
                .awaitSingle()
        } catch (_: kotlinx.coroutines.TimeoutCancellationException) {
            return AttemptResult("client_timeout")
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            return AttemptResult("transport_error")
        }

        val body = response.body
        return AttemptResult(
            when {
                response.status == 408 || body?.message == "Timeout" -> "provider_timeout"
                response.status == 429 -> "rate_limited"
                response.status == 509 -> "parallel_limited"
                body == null || body.paymentId != paymentId.toString() || body.transactionId != transactionId.toString() -> "invalid_response"
                response.status in 200..299 && body.result -> "success"
                body.message == "Temporary error" -> "temporary_error"
                else -> "rejected"
            },
        )
    }

    private fun callCounter(outcome: String) = callCounters.computeIfAbsent(outcome) {
        meterRegistry.counter("shop.payment.provider.calls", "service", serviceName, "account", accountName, "outcome", it)
    }

    private fun callTimer(outcome: String) = callTimers.computeIfAbsent(outcome) {
        Timer.builder("shop.payment.provider.call")
            .tag("service", serviceName).tag("account", accountName).tag("outcome", it)
            .publishPercentiles(0.5, 0.85, 0.95, 0.99)
            .register(meterRegistry)
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName
}

fun now() = System.currentTimeMillis()
