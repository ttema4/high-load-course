package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.DistributionSummary
import io.micrometer.core.instrument.MeterRegistry
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.net.URI
import java.net.http.*
import java.time.Duration
import java.util.*
import java.util.concurrent.*
import kotlin.time.DurationUnit
import kotlin.time.toKotlinDuration


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val meterRegistry: MeterRegistry
) : PaymentExternalSystemAdapter {

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)
        val mapper = ObjectMapper().registerKotlinModule()
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests
    override val estimatedCapacityRps = minOf(
        rateLimitPerSec.toDouble(),
        parallelRequests / requestAverageProcessingTime.toKotlinDuration().toDouble(DurationUnit.SECONDS)
    )

    private val processingReserveMillis = minOf(500L, maxOf(100L, requestAverageProcessingTime.toMillis() / 2))
    private val maxAttempts = 4
    private val attemptTimeoutMillis = maxOf(1500L, requestAverageProcessingTime.toMillis() * 2)
    private val rateLimiter = SlidingWindowRateLimiter(rate = maxOf(1L, minOf(rateLimitPerSec.toLong(), 1000L) / 10), window = Duration.ofMillis(100))
    // Ограничитель количества параллельных запросов к внешнему платежному движку
    private val inFlightRequests = Semaphore(parallelRequests, true)
    private val retriesCounter = meterRegistry.counter("shop.payment.retries", "account", accountName, "service", serviceName)
    private val httpLatencySummary = DistributionSummary.builder("shop.payment.http.latency.ms")
        .description("Duration of outgoing payment HTTP requests in milliseconds")
        .tag("account", accountName)
        .tag("service", serviceName)
        .publishPercentiles(0.50, 0.85, 0.90, 0.95, 0.99)
        .register(meterRegistry)
    private val httpExecutor = Executors.newFixedThreadPool(32, NamedThreadFactory("payment-http-executor"))
    private val responseExecutor = Executors.newFixedThreadPool(32, NamedThreadFactory("payment-response-executor"))
    private val client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_2).executor(httpExecutor).build()

    override fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        val remainingMillis = deadline - now() - processingReserveMillis
        if (remainingMillis <= 0 || !inFlightRequests.tryAcquire(remainingMillis, TimeUnit.MILLISECONDS)) {
            paymentESService.update(paymentId) {
                it.logProcessing(success = false, processedAt = now(), reason = "Deadline unreachable")
            }
            return
        }

        try {
            performPayment(paymentId, amount, paymentStartedAt, deadline).whenComplete { _, error ->
                inFlightRequests.release()
                if (error != null)
                    logger.error("[$accountName] Payment processing failed for payment $paymentId", error)
            }
        } catch (e: Exception) {
            inFlightRequests.release()
            logger.error("[$accountName] Payment submission failed for payment $paymentId", e)
            paymentESService.update(paymentId) {
                it.logProcessing(success = false, processedAt = now(), reason = e.message)
            }
        }
    }

    private fun performPayment(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long): CompletableFuture<ExternalSysResponse> {
        val transactionId = UUID.randomUUID()

        // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
        // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
        paymentESService.update(paymentId) {
            it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
        }

        logger.info("[$accountName] Submit: $paymentId , txId: $transactionId")

        val uri = URI.create("http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount")
        return performAttempt(uri, paymentId, transactionId, deadline, 1).whenCompleteAsync({ body, error ->
            val result = body ?: ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, error?.message)
            paymentESService.update(paymentId) {
                it.logProcessing(result.result, now(), transactionId, reason = result.message)
            }
            logger.info("[$accountName] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${result.result}, message: ${result.message}")
        }, responseExecutor)
    }

    private fun failed(transactionId: UUID, paymentId: UUID, reason: String?) =
        CompletableFuture.completedFuture(ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, reason))

    private fun performAttempt(uri: URI, paymentId: UUID, transactionId: UUID, deadline: Long, attempt: Int): CompletableFuture<ExternalSysResponse> {
        if (deadline - now() - processingReserveMillis <= 0)
            return failed(transactionId, paymentId, "Deadline unreachable")
        if (attempt == 1) {
            if (!rateLimiter.tickBlocking(deadlineMillis = deadline - processingReserveMillis))
                return failed(transactionId, paymentId, "Deadline unreachable")
        } else if (!rateLimiter.tick()) {
            return CompletableFuture.completedFuture(Unit).thenComposeAsync({
                performAttempt(uri, paymentId, transactionId, deadline, attempt)
            }, CompletableFuture.delayedExecutor(10, TimeUnit.MILLISECONDS, responseExecutor))
        }

        val timeoutMillis = minOf(deadline - now() - processingReserveMillis, attemptTimeoutMillis)
        if (timeoutMillis <= 0)
            return failed(transactionId, paymentId, "Deadline unreachable")
        val request = HttpRequest.newBuilder(uri)
            .header("X-Request-Deadline", deadline.toString())
            .timeout(Duration.ofMillis(timeoutMillis))
            .POST(HttpRequest.BodyPublishers.noBody())
            .build()
        if (attempt > 1)
            retriesCounter.increment()

        val startedAt = System.nanoTime()
        return client.sendAsync(request, HttpResponse.BodyHandlers.ofString()).handle { response, error ->
            httpLatencySummary.record((System.nanoTime() - startedAt) / 1_000_000.0)
            if (error != null) {
                val cause = (error as? CompletionException)?.cause ?: error
                val reason = if (cause is HttpTimeoutException || cause is CancellationException) "Request timeout." else cause.message
                logger.warn("[$accountName] Payment attempt failed for txId: $transactionId, payment: $paymentId, attempt: $attempt, reason: $reason")
                ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, reason)
            } else {
                try {
                    mapper.readValue(response.body(), ExternalSysResponse::class.java)
                } catch (e: Exception) {
                    logger.error("[$accountName] [ERROR] Payment processed for txId: $transactionId, payment: $paymentId, result code: ${response.statusCode()}", e)
                    ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, e.message)
                }
            }
        }.thenCompose { body ->
            if (body.result || (body.message != "Temporary error" && body.message != "Request timeout.") || attempt >= maxAttempts) {
                CompletableFuture.completedFuture(body)
            } else {
                performAttempt(uri, paymentId, transactionId, deadline, attempt + 1)
            }
        }
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()
