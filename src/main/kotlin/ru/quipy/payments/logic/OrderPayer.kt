package ru.quipy.payments.logic

import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import org.springframework.beans.factory.annotation.Value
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
    meterRegistry: MeterRegistry,
    @Value("\${payment.service-name}") serviceName: String,
) {
    private val accounts = paymentAccounts.map { it.properties }.also {
        require(it.isNotEmpty())
        require(it.all { account -> account.rateLimitPerSec > 0 && account.parallelRequests > 0 })
    }
    private val maxPending = accounts.minOf { it.parallelRequests } + 8_000
    private val pending = Semaphore(maxPending)
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

    val retryAfterMillis = ceil(1_000.0 / accounts.minOf { it.rateLimitPerSec }).toLong()

    init {
        Gauge.builder("shop.payment.pending", pending) { (maxPending - it.availablePermits).toDouble() }
            .tag("service", serviceName)
            .register(meterRegistry)
    }

    fun processPayment(order: Order, paymentId: UUID, deadline: Long): Long? {
        val acceptedAt = System.currentTimeMillis()
        if (deadline <= acceptedAt || !pending.tryAcquire()) return null

        try {
            paymentESService.create { it.create(paymentId, order.id, order.price) }
            orderRepository.save(order.copy(status = OrderStatus.PAYMENT_IN_PROGRESS))
        } catch (error: Exception) {
            pending.release()
            throw error
        }

        val payment = scope.launch {
            paymentService.submitPaymentRequest(paymentId, order.price, acceptedAt, deadline)
        }
        payment.invokeOnCompletion { pending.release() }
        return acceptedAt
    }

    @PreDestroy
    fun shutdown() {
        scope.cancel()
    }
}
