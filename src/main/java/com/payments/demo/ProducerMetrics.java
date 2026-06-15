package com.payments.demo;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class ProducerMetrics {
    public final Instant        startedAt     = Instant.now();
    public volatile Instant     completedAt;
    public final AtomicInteger  sent          = new AtomicInteger();
    public final AtomicInteger  acked         = new AtomicInteger();
    public final AtomicInteger  failed        = new AtomicInteger();
    public final AtomicLong     totalLatencyMs= new AtomicLong();
    public final AtomicLong     minLatencyMs  = new AtomicLong(Long.MAX_VALUE);
    public final AtomicLong     maxLatencyMs  = new AtomicLong();

    public void recordAck(long ms) {
        acked.incrementAndGet();
        totalLatencyMs.addAndGet(ms);
        minLatencyMs.accumulateAndGet(ms, Math::min);
        maxLatencyMs.accumulateAndGet(ms, Math::max);
    }
    public double avgLatency() {
        int a = acked.get(); return a == 0 ? 0 : (double) totalLatencyMs.get() / a;
    }
    public double successRate() {
        int s = sent.get(); return s == 0 ? 0 : (double) acked.get() / s * 100;
    }
}
