package ru.quipy.common.utils

import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.time.Duration
import kotlin.math.ceil
import kotlin.time.Duration.Companion.nanoseconds

class LeakingBucketRateLimiter(
    rate: Long,
    window: Duration,
    bucketSize: Int,
) : RateLimiter {
    init {
        require(rate > 0 && !window.isNegative && !window.isZero && bucketSize > 0)
    }

    private val intervalNanos = ceil(window.toNanos().toDouble() / rate).toLong()
    private val capacityDelayNanos = (bucketSize - 1L) * intervalNanos
    private val queue = Mutex()
    private var nextPermitAt = System.nanoTime()

    override fun tick() = tick(Duration.ofNanos(capacityDelayNanos))

    @Synchronized
    fun tick(maxWait: Duration): Boolean {
        val now = System.nanoTime()
        val wait = (nextPermitAt - now).coerceAtLeast(0)
        if (wait > minOf(maxWait.toNanos(), capacityDelayNanos)) return false
        nextPermitAt = now + wait + intervalNanos
        return true
    }

    suspend fun acquire() = queue.withLock {
        while (true) {
            val wait = tryAcquire(System.nanoTime())
            if (wait == 0L) return@withLock
            delay(wait.nanoseconds)
        }
    }

    @Synchronized
    internal fun tryAcquire(now: Long): Long {
        val wait = nextPermitAt - now
        if (wait > 0) return wait
        nextPermitAt = now + wait.coerceAtLeast(-capacityDelayNanos) + intervalNanos
        return 0
    }
}
