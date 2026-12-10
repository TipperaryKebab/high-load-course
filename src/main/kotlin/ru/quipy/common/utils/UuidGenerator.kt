package ru.quipy.common.utils

import java.nio.ByteBuffer
import java.security.SecureRandom
import java.util.UUID

private val uuidRandom = ThreadLocal.withInitial { SecureRandom.getInstance("DRBG") }

fun newUuid(): UUID {
    val bytes = ByteArray(16)
    uuidRandom.get().nextBytes(bytes)
    bytes[6] = ((bytes[6].toInt() and 0x0f) or 0x40).toByte()
    bytes[8] = ((bytes[8].toInt() and 0x3f) or 0x80).toByte()
    val value = ByteBuffer.wrap(bytes)
    return UUID(value.long, value.long)
}
