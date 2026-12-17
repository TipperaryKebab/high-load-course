package ru.quipy.payments.logic

import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.withContext
import ru.quipy.domain.Event
import ru.quipy.payments.api.PaymentAggregate
import java.time.Duration
import java.util.UUID

class Payment(
    val id: UUID,
    val amount: Int,
    val startedAt: Long,
    val deadline: Long,
    private val journal: PaymentJournal,
) {
    private val state = PaymentAggregateState()
    private var version = 0L

    suspend fun create(orderId: UUID) {
        val event = state.create(id, orderId, amount)
        append(event)
        state.paymentCreatedApply(event)
    }

    suspend fun submit(transactionId: UUID) {
        val submittedAt = now()
        val event = state.logSubmission(true, transactionId, submittedAt, Duration.ofMillis(submittedAt - startedAt))
        append(event)
        state.paymentSubmittedApply(event)
    }

    suspend fun finish(transactionId: UUID, success: Boolean, reason: String?) {
        append(state.logProcessing(success, now(), transactionId, reason))
    }

    private suspend fun append(event: Event<PaymentAggregate>) = withContext(NonCancellable) {
        event.version = version + 1
        journal.append(id, event)
        version = event.version
    }
}
