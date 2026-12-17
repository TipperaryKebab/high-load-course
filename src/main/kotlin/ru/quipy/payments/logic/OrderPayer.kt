package ru.quipy.payments.logic

import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import jakarta.annotation.PreDestroy
import java.time.Duration
import java.util.UUID
import kotlin.math.ceil
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withTimeoutOrNull
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import ru.quipy.apigateway.APIController.Order
import ru.quipy.apigateway.APIController.OrderStatus
import ru.quipy.orders.repository.OrderRepository

@Service
class OrderPayer(
    private val journal: PaymentJournal,
    private val paymentService: PaymentService,
    private val orderRepository: OrderRepository,
    paymentAccounts: List<PaymentExternalSystemAdapter>,
    meterRegistry: MeterRegistry,
    @Value("\${payment.service-name}") serviceName: String,
    @Value("\${payment.receipt-grace:0ms}") private val receiptGrace: Duration = Duration.ZERO,
) {
    private val accounts = paymentAccounts.map { it.properties }.also {
        require(it.isNotEmpty())
        require(it.all { account -> account.rateLimitPerSec > 0 && account.parallelRequests > 0 })
    }
    private val providerBudget = 2 * accounts.maxOf { it.averageProcessingTime.toMillis() } + RESULT_RESERVE_MILLIS
    private val rateLimit = accounts.minOf { it.rateLimitPerSec }
    private val maxPending = accounts.minOf { it.parallelRequests } + rateLimit * (1 + receiptGrace.seconds.toInt())
    private val pending = Semaphore(maxPending)
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val creation = Timer.builder("shop.payment.creation").tag("service", serviceName).register(meterRegistry)

    val retryAfterMillis = ceil(1_000.0 / rateLimit).toLong()

    init {
        Gauge.builder("shop.payment.pending", pending) { (maxPending - it.availablePermits).toDouble() }
            .tag("service", serviceName)
            .register(meterRegistry)
    }

    suspend fun processPayment(order: Order, paymentId: UUID, deadline: Long, receipt: Deferred<Boolean>): Long? {
        val acceptedAt = now()
        if (deadline <= acceptedAt + RESULT_RESERVE_MILLIS || !pending.tryAcquire()) return null

        val payment = Payment(paymentId, order.price, acceptedAt, deadline, journal)
        var job: Job? = null
        try {
            val sample = Timer.start()
            payment.create(order.id)
            sample.stop(creation)
            orderRepository.save(order.copy(status = OrderStatus.PAYMENT_IN_PROGRESS))
            job = scope.launch {
                val delivered = withTimeoutOrNull(deadline - now()) { receipt.await() } == true
                if (!delivered) return@launch payment.finish(UUID.randomUUID(), false, "not_sent")
                delay(receiptWaitMillis(receiptGrace.toMillis(), deadline - now(), providerBudget))
                paymentService.submitPaymentRequest(payment)
            }
            return acceptedAt
        } finally {
            job?.invokeOnCompletion { pending.release() } ?: pending.release()
        }
    }

    @PreDestroy
    fun shutdown() {
        runBlocking { scope.coroutineContext.job.cancelAndJoin() }
    }
}

internal fun receiptWaitMillis(grace: Long, remaining: Long, providerBudget: Long): Long =
    minOf(grace, remaining - providerBudget).coerceAtLeast(0)
