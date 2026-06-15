package com.payments.demo;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.*;

@RestController
@RequestMapping("/producer")
public class ProducerController {

    private final PaymentProducerService producerService;

    public ProducerController(PaymentProducerService producerService) {
        this.producerService = producerService;
    }

    /** GET /producer/info — shows this producer's hardcoded config */
    @GetMapping("/info")
    public ResponseEntity<Map<String, Object>> info() {
        return ResponseEntity.ok(Map.of(
                "producerName",      producerService.getProducerName(),
                "acks",              producerService.getAcksConfig(),
                "idempotence",       producerService.isIdempotenceEnabled(),
                "whatThisMeans",     explain(producerService.getAcksConfig(), producerService.isIdempotenceEnabled()),
                "riskOfDataLoss",    riskLevel(producerService.getAcksConfig()),
                "riskOfDuplicates",  producerService.isIdempotenceEnabled() ? "LOW — broker deduplicates retries" : "HIGH — retries can produce duplicates"
        ));
    }

    /**
     * POST /producer/send
     * Body: { "fromAccount":"ACC-001", "toAccount":"ACC-002",
     *         "amount":"500.00", "currency":"ZAR", "reference":"INV-001" }
     *
     * Sends ONE message and returns the eventId.
     * Watch the application logs immediately — you will see either:
     *   [ACK ✅]  — broker confirmed
     *   [FAIL ❌] — delivery failed (routes to DLT)
     */
    @PostMapping("/send")
    public ResponseEntity<Map<String, Object>> send(@RequestBody PaymentRequest req) {
        String eventId = producerService.sendSingle(
                req.fromAccount(), req.toAccount(),
                new BigDecimal(req.amount()), req.currency(), req.reference());

        return ResponseEntity.accepted().body(Map.of(
                "eventId",      eventId,
                "producer",     producerService.getProducerName(),
                "acks",         producerService.getAcksConfig(),
                "idempotence",  producerService.isIdempotenceEnabled(),
                "status",       "queued — watch logs for [ACK ✅] or [FAIL ❌]"
        ));
    }

    /**
     * POST /producer/burst?count=50
     * Sends N messages as fast as possible.
     * Returns immediately — poll /producer/metrics to watch acks arrive.
     *
     * Use this to:
     *  - Compare throughput across the 3 producers
     *  - Observe that acks=0 shows 100% success even when messages are lost
     *  - Observe that acks=all shows real failures when broker is unavailable
     */
    @PostMapping("/burst")
    public ResponseEntity<Map<String, Object>> burst(
            @RequestParam(defaultValue = "50") int count) {
        producerService.sendBurst(count);
        return ResponseEntity.accepted().body(Map.of(
                "producer",    producerService.getProducerName(),
                "acks",        producerService.getAcksConfig(),
                "idempotence", producerService.isIdempotenceEnabled(),
                "count",       count,
                "status",      "running — poll GET /producer/metrics",
                "warning",     warningFor(producerService.getAcksConfig())
        ));
    }

    /**
     * GET /producer/metrics
     * Results from the most recent send or burst.
     * Key fields to watch and compare across producers:
     *   - avgLatencyMs     : acks=all > acks=1 > acks=0
     *   - successRate      : acks=0 shows 100% even when broker drops messages
     *   - failed           : only acks=all and acks=1 can detect failures
     */
    @GetMapping("/metrics")
    public ResponseEntity<Map<String, Object>> metrics() {
        ProducerMetrics m = producerService.getLastMetrics();
        if (m == null) return ResponseEntity.ok(Map.of(
                "message", "No send yet. POST /producer/send or /producer/burst"));

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("producer",       producerService.getProducerName());
        resp.put("acks",           producerService.getAcksConfig());
        resp.put("idempotence",    producerService.isIdempotenceEnabled());
        resp.put("sent",           m.sent.get());
        resp.put("acked",          m.acked.get());
        resp.put("failed",         m.failed.get());
        resp.put("successRate",    String.format("%.1f%%", m.successRate()));
        resp.put("avgLatencyMs",   String.format("%.2f", m.avgLatency()));
        resp.put("minLatencyMs",   m.minLatencyMs.get() == Long.MAX_VALUE ? 0 : m.minLatencyMs.get());
        resp.put("maxLatencyMs",   m.maxLatencyMs.get());
        resp.put("inProgress",     m.completedAt == null);
        if (m.completedAt != null) {
            long secs = Duration.between(m.startedAt, m.completedAt).toSeconds();
            resp.put("durationSeconds",  secs);
            resp.put("throughputPerSec", secs > 0
                    ? String.format("%.0f msg/s", (double) m.sent.get() / secs) : "< 1s");
        }
        resp.put("interpretation", interpret(producerService.getAcksConfig(),
                m.acked.get(), m.failed.get(), m.successRate()));
        return ResponseEntity.ok(resp);
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private String explain(String acks, boolean idempotence) {
        return switch (acks) {
            case "all"  -> "Leader waits for ALL in-sync replicas before acking. " +
                           (idempotence ? "Retries are deduplicated — exactly-once per session." :
                                         "Retries enabled but duplicates possible.");
            case "1"    -> "Only the partition leader acks. If the leader crashes before followers " +
                           "replicate, the message is lost despite the producer receiving success.";
            case "0"    -> "No ack at all. Producer sends and moves on immediately. " +
                           "Data loss is silent — the producer reports success regardless.";
            default     -> "Unknown acks config: " + acks;
        };
    }

    private String riskLevel(String acks) {
        return switch (acks) {
            case "all"  -> "LOW — all ISRs confirmed the write";
            case "1"    -> "MEDIUM — leader confirmed, followers may not have replicated yet";
            case "0"    -> "HIGH — no confirmation at all, loss is undetectable";
            default     -> "UNKNOWN";
        };
    }

    private String warningFor(String acks) {
        return switch (acks) {
            case "0"    -> "⚠️ acks=0: successRate will show 100% even if Kafka drops every message. The producer CANNOT detect failures.";
            case "1"    -> "⚠️ acks=1: losses during leader failover will NOT appear as failures here — they are silently gone.";
            case "all"  -> "✅ acks=all: any failure to commit will appear as a failed message and route to DLT.";
            default     -> "";
        };
    }

    private String interpret(String acks, int acked, int failed, double successRate) {
        if ("0".equals(acks)) {
            return "⚠️ acks=0: This 100% success rate is MISLEADING. The producer never waited " +
                   "for broker confirmation. Messages may have been dropped silently.";
        }
        if (failed > 0) {
            return "❌ " + failed + " messages failed and were routed to DLT. " +
                   "Check logs for [FAIL ❌] entries and inspect the DLT topic.";
        }
        return "✅ All " + acked + " messages confirmed by broker with acks=" + acks + ".";
    }

    public record PaymentRequest(String fromAccount, String toAccount,
                                  String amount, String currency, String reference) {}
}
