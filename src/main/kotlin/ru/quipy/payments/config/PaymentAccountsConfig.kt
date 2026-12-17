package ru.quipy.payments.config

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import io.micrometer.core.instrument.MeterRegistry
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.web.util.UriUtils
import reactor.netty.http.HttpProtocol
import reactor.netty.http.client.HttpClient
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.logic.*
import java.time.Duration
import java.util.UUID

@Configuration
class PaymentAccountsConfig(
    @param:Value("\${payment.hostPort}") private val hostPort: String,
    @param:Value("\${payment.service-name}") private val serviceName: String,
    @param:Value("\${payment.token}") private val token: String,
    @param:Value("\${payment.accounts}") private val allowedAccounts: List<String>,
    @param:Value("\${payment.provider.protocol}") private val protocol: String,
) {
    @Bean
    fun accountAdapters(
        paymentService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
        meterRegistry: MeterRegistry,
        mapper: ObjectMapper,
    ): List<PaymentExternalSystemAdapter> {
        val client = HttpClient.create()
            .baseUrl("http://$hostPort/external")
            .protocol(HttpProtocol.valueOf(protocol.uppercase()))
            .disableRetry(true)

        fun encode(value: String) = UriUtils.encode(value, Charsets.UTF_8)
        val credentials = "serviceName=${encode(serviceName)}&token=${encode(token)}"
        val accounts = client.get()
            .uri("/accounts?$credentials")
            .responseSingle { response, body ->
                check(response.status().code() == 200) { "Cannot load payment accounts" }
                body.asString()
            }
            .block(Duration.ofSeconds(15))

        return mapper.readValue<List<PaymentAccountProperties>>(requireNotNull(accounts))
            .filter { it.accountName in allowedAccounts }
            .map { account ->
                val endpoint = "/process?$credentials&accountName=${encode(account.accountName)}"
                PaymentExternalSystemAdapterImpl(
                    account.copy(enabled = true), paymentService, client, endpoint, mapper, meterRegistry
                )
            }
    }
}
