package ru.quipy.payments.config

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.MeterRegistry
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.*
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import reactor.netty.http.HttpProtocol
import reactor.netty.http.client.Http2AllocationStrategy
import reactor.netty.http.client.HttpClient as NettyHttpClient
import reactor.netty.resources.ConnectionProvider
import ru.quipy.payments.logic.PaymentAccountProperties
import ru.quipy.payments.logic.PaymentExternalSystemAdapter
import ru.quipy.payments.logic.PaymentExternalSystemAdapterImpl

@Configuration
class PaymentAccountsConfig {
    companion object {
        private val mapper = ObjectMapper().registerKotlinModule().registerModules(JavaTimeModule())
    }

    @Value("\${payment.hostPort}")
    lateinit var paymentProviderHostPort: String

    @Value("\${payment.service-name}")
    lateinit var serviceName: String

    @Value("\${payment.token}")
    lateinit var token: String

    @Value("#{'\${payment.accounts}'.split(',')}")
    lateinit var allowedAccounts: List<String>

    @Value("\${payment.provider.protocol:h2c}")
    private lateinit var providerProtocol: String

    @Value("\${payment.provider.max-connections:20000}")
    private var maxConnections: Int = 0

    @Value("\${payment.provider.min-h2-connections:1}")
    private var minH2Connections: Int = 1

    @Value("\${payment.provider.bulk:true}")
    private var bulk: Boolean = true

    private val batchScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

    @PreDestroy
    fun shutdown() {
        batchScope.cancel()
    }

    private val protocol: HttpProtocol
        get() = when (providerProtocol.lowercase()) {
            "h2c" -> HttpProtocol.H2C
            "http11" -> HttpProtocol.HTTP11
            else -> error("payment.provider.protocol must be h2c or http11")
        }

    @Bean(destroyMethod = "dispose")
    fun paymentConnectionProvider(): ConnectionProvider {
        val builder = ConnectionProvider.builder("payments-$serviceName").metrics(true)
        if (protocol == HttpProtocol.H2C) {
            val allocation = Http2AllocationStrategy.builder()
                .minConnections(minH2Connections)
                .maxConnections(maxConnections)
                .maxConcurrentStreams(1_000)
                .build()
            builder.allocationStrategy(allocation)
        } else {
            builder.maxConnections(maxConnections)
        }
        return builder.build()
    }

    @Bean
    fun accountAdapters(
        meterRegistry: MeterRegistry,
        paymentConnectionProvider: ConnectionProvider,
    ): List<PaymentExternalSystemAdapter> {
        val client = NettyHttpClient.create(paymentConnectionProvider).protocol(protocol).disableRetry(true)
        val accounts = client.get()
            .uri("http://$paymentProviderHostPort/external/accounts?serviceName=$serviceName&token=$token")
            .responseSingle { status, body ->
                check(status.status().code() == 200) { "Cannot load payment accounts" }
                body.asString()
            }
            .block(java.time.Duration.ofSeconds(15))

        println("\nPayment accounts list:")
        return mapper.readValue<List<PaymentAccountProperties>>(
            requireNotNull(accounts),
            mapper.typeFactory.constructCollectionType(List::class.java, PaymentAccountProperties::class.java)
        )
            .filter { it.accountName in allowedAccounts }
            .map { it.copy(enabled = true) }
            .onEach(::println)
            .map {
                PaymentExternalSystemAdapterImpl(
                    it,
                    paymentProviderHostPort,
                    token,
                    meterRegistry,
                    client,
                    if (bulk && it.accountName == "acc-12") batchScope else null,
                )
            }
    }
}
