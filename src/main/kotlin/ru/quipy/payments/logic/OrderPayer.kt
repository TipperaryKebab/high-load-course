package ru.quipy.payments.logic

import jakarta.annotation.PreDestroy
import kotlinx.coroutines.*
import kotlinx.coroutines.sync.Semaphore
import org.springframework.stereotype.Service
import ru.quipy.apigateway.APIController.Order
import ru.quipy.apigateway.APIController.OrderStatus
import ru.quipy.core.EventSourcingService
import ru.quipy.orders.repository.OrderRepository
import ru.quipy.payments.api.PaymentAggregate
import java.util.UUID
import kotlin.math.ceil

@Service
class OrderPayer(
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentService: PaymentService,
    private val orderRepository: OrderRepository,
    paymentAccounts: List<PaymentExternalSystemAdapter>,
) {
    private val accounts = paymentAccounts.map { it.properties }.also { accounts ->
        require(accounts.isNotEmpty())
        require(accounts.all { it.rateLimitPerSec > 0 && it.parallelRequests > 0 })
    }
    private val pending = Semaphore(accounts.minOf { it.parallelRequests })
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    val retryAfterMillis = ceil(1_000.0 / accounts.minOf { it.rateLimitPerSec }).toLong()

    suspend fun processPayment(order: Order, paymentId: UUID, deadline: Long, receipt: Deferred<Boolean>): Long? {
        val createdAt = now()
        if (deadline <= createdAt + RESULT_RESERVE_MILLIS || !pending.tryAcquire()) return null

        var job: Job? = null
        try {
            withContext(Dispatchers.IO) {
                paymentESService.create { it.create(paymentId, order.id, order.price) }
            }
            orderRepository.save(order.copy(status = OrderStatus.PAYMENT_IN_PROGRESS))
            job = scope.launch {
                val delivered = withTimeoutOrNull(deadline - now()) { receipt.await() }
                if (delivered == true) {
                    paymentService.submitPaymentRequest(paymentId, order.price, createdAt, deadline)
                } else {
                    paymentESService.update(paymentId) { it.logProcessing(false, now(), reason = "not_sent") }
                }
            }
            return createdAt
        } finally {
            job?.invokeOnCompletion { pending.release() } ?: pending.release()
        }
    }

    @PreDestroy
    fun shutdown() {
        runBlocking { scope.coroutineContext.job.cancelAndJoin() }
    }
}
