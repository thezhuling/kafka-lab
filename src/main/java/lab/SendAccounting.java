package lab;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Where every record went. Three outcomes are kept apart because they fail differently:
 * <ul>
 *   <li><b>thrown</b> — {@code send()} itself threw (serialization, a closed producer, ...);</li>
 *   <li><b>failed</b> — {@code send()} returned, the callback later got an exception. Most client-side
 *       failures land here, including a full buffer pool ({@code BufferExhaustedException}) and
 *       an oversized record: {@code send()} does not throw them, it hands back a failed future.
 *       Discard the future and pass no callback, and these vanish without a trace;</li>
 *   <li><b>acked</b> — the broker accepted it under the configured {@code acks}.</li>
 * </ul>
 * Also measures how long the {@code send()} call itself blocked the caller — the part of
 * {@code max.block.ms} a business thread actually pays (metadata wait + buffer-pool wait).
 */
final class SendAccounting {

    /** A send() call slower than this counts as having blocked. */
    static final long BLOCKED_NANOS = 5_000_000;

    private final LongAdder sent = new LongAdder();
    private final LongAdder sentBytes = new LongAdder();
    private final LongAdder acked = new LongAdder();
    private final LongAdder failed = new LongAdder();
    private final LongAdder thrown = new LongAdder();
    private final LongAdder blockedCalls = new LongAdder();
    private final AtomicLong sendCallMaxNanos = new AtomicLong();
    private final Map<String, LongAdder> errors = new ConcurrentHashMap<>();
    private final LatencyHistogram ackLatency = new LatencyHistogram();
    private final LatencyHistogram failLatency = new LatencyHistogram();
    private final Map<String, String> firstMessages = new ConcurrentHashMap<>();

    // Per-interval views, swapped out by snapshot().
    private volatile LatencyHistogram intervalAck = new LatencyHistogram();
    private final AtomicLong intervalSendMaxNanos = new AtomicLong();

    void sendReturned(long callNanos, int bytes) {
        sent.increment();
        sentBytes.add(bytes);
        sendCallMaxNanos.accumulateAndGet(callNanos, Math::max);
        intervalSendMaxNanos.accumulateAndGet(callNanos, Math::max);
        if (callNanos > BLOCKED_NANOS) {
            blockedCalls.increment();
        }
    }

    void sendThrew(Exception e) {
        thrown.increment();
        errors.computeIfAbsent("thrown:" + e.getClass().getSimpleName(), k -> new LongAdder()).increment();
        firstMessages.putIfAbsent("thrown:" + e.getClass().getSimpleName(), String.valueOf(e.getMessage()));
    }

    void completed(long sendStartNanos, Exception e) {
        long latency = System.nanoTime() - sendStartNanos;
        if (e == null) {
            acked.increment();
            ackLatency.record(latency);
            intervalAck.record(latency);
        } else {
            failed.increment();
            failLatency.record(latency);
            errors.computeIfAbsent(e.getClass().getSimpleName(), k -> new LongAdder()).increment();
            firstMessages.putIfAbsent(e.getClass().getSimpleName(), String.valueOf(e.getMessage()));
        }
    }

    long sent() {
        return sent.sum();
    }

    long sentBytes() {
        return sentBytes.sum();
    }

    long acked() {
        return acked.sum();
    }

    long failed() {
        return failed.sum();
    }

    long thrown() {
        return thrown.sum();
    }

    long blockedCalls() {
        return blockedCalls.sum();
    }

    double sendCallMaxMs() {
        return sendCallMaxNanos.get() / 1e6;
    }

    LatencyHistogram ackLatency() {
        return ackLatency;
    }

    /** The message of the first exception seen for each entry of {@link #errors()}. */
    Map<String, String> firstMessages() {
        return new TreeMap<>(firstMessages);
    }

    /** send() to failure callback, for the records that failed. */
    LatencyHistogram failLatency() {
        return failLatency;
    }

    Map<String, Long> errors() {
        var m = new TreeMap<String, Long>();
        errors.forEach((k, v) -> m.put(k, v.sum()));
        return m;
    }

    /** Ack latency and max send() block time since the previous call. */
    Interval interval() {
        var h = intervalAck;
        intervalAck = new LatencyHistogram();
        long sendMax = intervalSendMaxNanos.getAndSet(0);
        return new Interval(h, sendMax / 1e6);
    }

    record Interval(LatencyHistogram ack, double sendCallMaxMs) {}
}
