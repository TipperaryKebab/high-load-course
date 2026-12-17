package ru.quipy.orders.subscribers

import jakarta.annotation.PostConstruct
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.api.PaymentProcessedEvent
import ru.quipy.streams.AggregateSubscriptionsManager
import ru.quipy.streams.annotation.RetryConf
import ru.quipy.streams.annotation.RetryFailedStrategy

@Service
class PaymentSubscriber(private val subscriptionsManager: AggregateSubscriptionsManager) {
    private val logger = LoggerFactory.getLogger(PaymentSubscriber::class.java)

    @PostConstruct
    fun init() {
        if (!logger.isTraceEnabled) return

        subscriptionsManager.createSubscriber(
            PaymentAggregate::class,
            "orders:payment-subscriber",
            retryConf = RetryConf(1, RetryFailedStrategy.SKIP_EVENT)
        ) {
            `when`(PaymentProcessedEvent::class) { event ->
                logger.trace(
                    "Order {} success={} tx={} reason={} durationMs={} queueMs={}",
                    event.orderId, event.success, event.transactionId, event.reason,
                    if (event.submittedAt > 0) event.processedAt - event.submittedAt else null,
                    event.spentInQueueDuration.toMillis()
                )
            }
        }
    }
}
