package ru.quipy.payments.logic

import jakarta.annotation.PreDestroy
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import org.springframework.stereotype.Service
import org.springframework.transaction.support.TransactionTemplate
import ru.quipy.database.EventStore
import ru.quipy.domain.Event
import ru.quipy.domain.EventRecord
import ru.quipy.mapper.EventMapper
import ru.quipy.payments.api.PaymentAggregate
import java.util.UUID

fun interface PaymentJournal {
    suspend fun append(id: UUID, event: Event<PaymentAggregate>)
}

@Service
class PostgresPaymentJournal(
    private val store: EventStore,
    private val mapper: EventMapper,
    private val transaction: TransactionTemplate,
) : PaymentJournal {
    private data class Write(val record: EventRecord, val done: CompletableDeferred<Unit>)

    private val writes = Channel<Write>(BATCH_SIZE)
    private val writers = List(2) {
        CoroutineScope(Dispatchers.IO).launch { writeBatches() }
    }

    private suspend fun writeBatches() {
        for (first in writes) {
            val batch = mutableListOf(first)
            while (batch.size < BATCH_SIZE) batch.add(writes.tryReceive().getOrNull() ?: break)
            val result = runCatching {
                transaction.executeWithoutResult {
                    store.insertEventRecords("aggregate-payment", batch.map { it.record })
                }
            }
            batch.forEach { it.done.completeWith(result) }
        }
    }

    override suspend fun append(id: UUID, event: Event<PaymentAggregate>) {
        val record = EventRecord(
            "$id-${event.version}", id, event.version, event.name,
            mapper.eventToString(event), event.sagaContext,
        )
        val write = Write(record, CompletableDeferred())
        writes.send(write)
        write.done.await()
    }

    @PreDestroy
    fun shutdown() {
        writes.close()
        runBlocking { writers.joinAll() }
    }

    private companion object {
        const val BATCH_SIZE = 512
    }
}
