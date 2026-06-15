package com.payments.demo;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

@Service
public class PaymentProducerService {

    private static final Logger log = LoggerFactory.getLogger(PaymentProducerService.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String topic;
    private final String dltTopic;
    private final String producerName;
    private final String acksConfig;
    private final boolean idempotenceEnabled;

    private volatile ProducerMetrics lastMetrics;

    public PaymentProducerService(
            KafkaTemplate<String, Object> kafkaTemplate,
            @Value("${topic.payment-initiated}") String topic,
            @Value("${topic.dlt}")               String dltTopic,
            @Value("${app.producer-name}")       String producerName,
            @Value("${app.acks}")                String acksConfig,
            @Value("${app.idempotence}")         boolean idempotenceEnabled
    ) {
        this.kafkaTemplate      = kafkaTemplate;
        this.topic              = topic;
        this.dltTopic           = dltTopic;
        this.producerName       = producerName;
        this.acksConfig         = acksConfig;
        this.idempotenceEnabled = idempotenceEnabled;
    }

    /**
     * Send a single payment event and return immediately (async).
     * The callback fires on the Kafka I/O thread when the broker responds.
     */
    public String sendSingle(String fromAccount, String toAccount,
                              BigDecimal amount, String currency, String reference) {
        if (lastMetrics == null || lastMetrics.completedAt != null) {
            lastMetrics = new ProducerMetrics();
        }
        String eventId = UUID.randomUUID().toString();
        send(eventId, fromAccount, toAccount, amount, currency, reference, lastMetrics);
        return eventId;
    }

    /**
     * Send a burst of N messages asynchronously.
     * Returns immediately — poll /metrics to watch results arrive.
     */
    public void sendBurst(int count) {
        ProducerMetrics metrics = new ProducerMetrics();
        lastMetrics = metrics;

        log.info("╔══ BURST START producer={} acks={} idempotence={} count={}",
                producerName, acksConfig, idempotenceEnabled, count);

        CompletableFuture.runAsync(() -> {
            CountDownLatch latch = new CountDownLatch(count);
            for (int i = 0; i < count; i++) {
                String eventId     = UUID.randomUUID().toString();
                String fromAccount = "ACC-" + String.format("%03d", (i % 5) + 1);
                String toAccount   = "ACC-" + String.format("%03d", (i % 5) + 10);
                metrics.sent.incrementAndGet();
                send(eventId, fromAccount, toAccount,
                        BigDecimal.valueOf(100 + i), "ZAR", "REF-" + i, metrics);
            }
            metrics.completedAt = Instant.now();
            log.info("╚══ BURST COMPLETE producer={} sent={} acked={} failed={} avgLatency={}ms successRate={}%",
                    producerName, metrics.sent.get(), metrics.acked.get(), metrics.failed.get(),
                    String.format("%.1f", metrics.avgLatency()),
                    String.format("%.1f", metrics.successRate()));
        });
    }

    private void send(String eventId, String fromAccount, String toAccount,
                      BigDecimal amount, String currency, String reference,
                      ProducerMetrics metrics) {
        long sentAt = System.currentTimeMillis();

        PaymentEvent event = new PaymentEvent(
                eventId, fromAccount, toAccount, amount, currency, reference,
                Instant.now(), producerName, acksConfig, idempotenceEnabled);

        ProducerRecord<String, Object> record =
                new ProducerRecord<>(topic, fromAccount, event);

        log.info("[SEND] producer={} eventId={} from={} to={} amount={} acks={} idempotence={}",
                producerName, eventId, fromAccount, toAccount, amount, acksConfig, idempotenceEnabled);

        kafkaTemplate.send(record).whenComplete((result, ex) -> {
            long latency = System.currentTimeMillis() - sentAt;
            if (ex == null) {
                metrics.recordAck(latency);
                log.info("[ACK ✅] producer={} eventId={} partition={} offset={} latency={}ms",
                        producerName, eventId,
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset(), latency);
            } else {
                metrics.failed.incrementAndGet();
                log.error("[FAIL ❌] producer={} eventId={} error={} latency={}ms — routing to DLT",
                        producerName, eventId, ex.getMessage(), latency);
                sendToDlt(event, ex);
            }
        });
    }

    private void sendToDlt(PaymentEvent event, Throwable error) {
        try {
            ProducerRecord<String, Object> dlt = new ProducerRecord<>(dltTopic, event.fromAccount(), event);
            dlt.headers()
               .add("x-error-type",    error.getClass().getSimpleName().getBytes())
               .add("x-error-message", error.getMessage().getBytes())
               .add("x-producer",      producerName.getBytes())
               .add("x-acks",          acksConfig.getBytes())
               .add("x-failed-at",     Instant.now().toString().getBytes());
            kafkaTemplate.send(dlt);
            log.warn("[DLT] Written eventId={} producer={}", event.eventId(), producerName);
        } catch (Exception dltEx) {
            log.error("DLT_FALLBACK eventId={} dltError={}", event.eventId(), dltEx.getMessage());
        }
    }

    public ProducerMetrics getLastMetrics() { return lastMetrics; }
    public String getProducerName()         { return producerName; }
    public String getAcksConfig()           { return acksConfig; }
    public boolean isIdempotenceEnabled()   { return idempotenceEnabled; }
}
