package ru.quipy.apigateway

import com.fasterxml.jackson.databind.ObjectMapper
import io.micrometer.core.instrument.MeterRegistry
import jakarta.servlet.http.HttpServletResponse
import kotlinx.coroutines.CompletableDeferred
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.web.bind.annotation.*
import ru.quipy.orders.repository.OrderRepository
import ru.quipy.payments.logic.OrderPayer
import java.util.*

@RestController
class APIController(
    meterRegistry: MeterRegistry,
    private val mapper: ObjectMapper,
    @Value("\${payment.service-name}") serviceName: String,
) {

    private val acceptedPayments = meterRegistry.counter("shop.payment.requests", "service", serviceName, "result", "accepted")
    private val throttledPayments = meterRegistry.counter("shop.payment.requests", "service", serviceName, "result", "throttled")

    val logger: Logger = LoggerFactory.getLogger(APIController::class.java)

    @Autowired
    private lateinit var orderRepository: OrderRepository

    @Autowired
    private lateinit var orderPayer: OrderPayer

    @PostMapping("/users")
    fun createUser(@RequestBody req: CreateUserRequest): User {
        return User(UUID.randomUUID(), req.name)
    }

    data class CreateUserRequest(val name: String, val password: String)

    data class User(val id: UUID, val name: String)

    @PostMapping("/orders")
    fun createOrder(@RequestParam userId: UUID, @RequestParam price: Int): Order {
        val order = Order(
            UUID.randomUUID(),
            userId,
            System.currentTimeMillis(),
            OrderStatus.COLLECTING,
            price,
        )
        return orderRepository.save(order)
    }

    data class Order(
        val id: UUID,
        val userId: UUID,
        val timeCreated: Long,
        val status: OrderStatus,
        val price: Int,
    )

    enum class OrderStatus {
        COLLECTING,
        PAYMENT_IN_PROGRESS,
        PAID,
    }

    @PostMapping("/orders/{orderId}/payment")
    suspend fun payOrder(@PathVariable orderId: UUID, @RequestParam deadline: Long, response: HttpServletResponse) {
        val order = orderRepository.findById(orderId) ?: throw IllegalArgumentException("No such order $orderId")
        val paymentId = UUID.randomUUID()
        val written = CompletableDeferred<Boolean>()
        val createdAt = orderPayer.processPayment(order, paymentId, deadline, written)
        if (createdAt == null) {
            throttledPayments.increment()
            response.status = HttpStatus.TOO_MANY_REQUESTS.value()
            response.setHeader(HttpHeaders.RETRY_AFTER, (System.currentTimeMillis() + orderPayer.retryAfterMillis).toString())
            return
        }

        acceptedPayments.increment()
        try {
            response.contentType = MediaType.APPLICATION_JSON_VALUE
            val body = mapper.writeValueAsBytes(PaymentSubmissionDto(createdAt, paymentId))
            response.setContentLength(body.size)
            response.outputStream.use { it.write(body) }
            written.complete(true)
        } catch (e: Exception) {
            written.complete(false)
            throw e
        }
    }

    class PaymentSubmissionDto(
        val timestamp: Long,
        val transactionId: UUID
    )
}
