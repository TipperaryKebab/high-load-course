package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.reactor.awaitSingle
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import reactor.netty.http.client.HttpClient
import ru.quipy.common.utils.LeakingBucketRateLimiter
import ru.quipy.common.utils.newUuid
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit

class PaymentExternalSystemAdapterImpl(
    override val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    paymentProviderHostPort: String,
    token: String,
    private val meterRegistry: MeterRegistry,
    private val client: HttpClient,
) : PaymentExternalSystemAdapter {

    companion object {
        private val mapper = ObjectMapper().registerKotlinModule()
        private const val RESPONSE_GRACE_MILLIS = 300L

        private fun encode(value: String) = URLEncoder.encode(value, StandardCharsets.UTF_8)
    }

    private data class AttemptResult(val outcome: String) {
        val success: Boolean get() = outcome == "success"
    }

    private data class ProviderResponse(val status: Int, val protocol: String, val payload: String)

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val endpoint = "http://$paymentProviderHostPort/external/process" +
        "?serviceName=${encode(serviceName)}&token=${encode(token)}&accountName=${encode(accountName)}"
    private val rateLimiter = LeakingBucketRateLimiter(
        (properties.rateLimitPerSec - 1).coerceAtLeast(1).toLong(),
        Duration.ofSeconds(1),
        properties.parallelRequests,
    )
    private val ongoingWindow = Semaphore(properties.parallelRequests)
    private val callCounters = ConcurrentHashMap<String, Counter>()
    private val callTimers = ConcurrentHashMap<String, Timer>()
    private val protocolCounters = ConcurrentHashMap<String, Counter>()

    @Volatile
    private var timeoutMillis = 0L

    init {
        Gauge.builder("shop.payment.provider.timeout.seconds", this) { it.timeoutMillis / 1000.0 }
            .tag("service", serviceName).tag("account", accountName).register(meterRegistry)
        meterRegistry.counter("shop.payment.provider.retries", "service", serviceName, "account", accountName)
    }

    override suspend fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        val transactionId = newUuid()
        var callStartedAt: Long? = null
        val result = withTimeoutOrNull(deadline - now()) {
            ongoingWindow.withPermit {
                if (deadline - now() <= RESPONSE_GRACE_MILLIS) return@withPermit AttemptResult("not_sent")

                withContext(Dispatchers.IO) {
                    val submittedAt = now()
                    paymentESService.update(paymentId) {
                        it.logSubmission(true, transactionId, submittedAt, Duration.ofMillis(submittedAt - paymentStartedAt))
                    }
                }

                val wait = rateLimiter.reserve()
                if (!wait.isZero) delay((wait.toNanos() + 999_999) / 1_000_000)
                val providerBudget = deadline - now() - RESPONSE_GRACE_MILLIS
                if (providerBudget <= 0) return@withPermit AttemptResult("not_sent")
                timeoutMillis = providerBudget
                callStartedAt = System.nanoTime()
                sendPayment(paymentId, transactionId, amount, Duration.ofMillis(providerBudget))
            }
        } ?: AttemptResult(if (callStartedAt == null) "not_sent" else "client_timeout")

        callStartedAt?.let { startedAt ->
            callCounter(result.outcome).increment()
            callTimer(result.outcome).record(System.nanoTime() - startedAt, TimeUnit.NANOSECONDS)
        }
        withContext(Dispatchers.IO) {
            paymentESService.update(paymentId) {
                it.logProcessing(result.success, now(), transactionId, reason = result.outcome.takeUnless { result.success })
            }
        }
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
        timeout: Duration,
    ): AttemptResult {
        val response = try {
            client.post()
                .uri("$endpoint&transactionId=$transactionId&paymentId=$paymentId&amount=$amount&timeout=$timeout")
                .responseSingle { status, body ->
                    body.asString().defaultIfEmpty("").map {
                        ProviderResponse(status.status().code(), status.version().text(), it)
                    }
                }
                .awaitSingle()
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            return AttemptResult("transport_error")
        }

        protocolCounters.computeIfAbsent(response.protocol) {
            meterRegistry.counter("shop.payment.provider.protocol.calls", "service", serviceName, "account", accountName, "protocol", it)
        }.increment()
        val body = try {
            mapper.readValue(response.payload, ExternalSysResponse::class.java)
        } catch (_: Exception) {
            null
        }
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
