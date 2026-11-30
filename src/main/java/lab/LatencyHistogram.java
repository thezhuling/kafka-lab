package lab;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;

/**
 * Lock-free log-linear histogram over microseconds: 8 sub-buckets per power of two, so any
 * percentile is within 12.5 % of the true value — enough to tell 5 ms from 50 ms from 2 s.
 */
final class LatencyHistogram {

    private static final int SUB_BITS = 3;
    private static final int SUB = 1 << SUB_BITS;
    private static final int BUCKETS = 64 * SUB;

    private final AtomicLongArray counts = new AtomicLongArray(BUCKETS);
    private final AtomicLong count = new AtomicLong();
    private final AtomicLong sumNanos = new AtomicLong();
    private final AtomicLong maxNanos = new AtomicLong();

    void record(long nanos) {
        long micros = Math.max(0, nanos / 1000);
        counts.incrementAndGet(index(micros));
        count.incrementAndGet();
        sumNanos.addAndGet(nanos);
        maxNanos.accumulateAndGet(nanos, Math::max);
    }

    long count() {
        return count.get();
    }

    double meanMs() {
        long c = count.get();
        return c == 0 ? 0 : sumNanos.get() / 1e6 / c;
    }

    double maxMs() {
        return maxNanos.get() / 1e6;
    }

    /** Upper bound of the bucket holding the q-quantile (capped at the observed max), in ms. */
    double percentileMs(double q) {
        long total = count.get();
        if (total == 0) {
            return 0;
        }
        long rank = (long) Math.ceil(q * total);
        long seen = 0;
        for (int i = 0; i < BUCKETS; i++) {
            seen += counts.get(i);
            if (seen >= rank) {
                return Math.min(upperMicros(i) / 1000.0, maxMs());
            }
        }
        return maxMs();
    }

    private static int index(long micros) {
        if (micros < SUB) {
            return (int) micros;
        }
        int exp = 63 - Long.numberOfLeadingZeros(micros);
        int sub = (int) ((micros >>> (exp - SUB_BITS)) & (SUB - 1));
        return Math.min(BUCKETS - 1, (exp - SUB_BITS + 1) * SUB + sub);
    }

    private static long upperMicros(int index) {
        if (index < SUB) {
            return index + 1;
        }
        int exp = index / SUB + SUB_BITS - 1;
        int sub = index % SUB;
        return (long) (SUB + sub + 1) << (exp - SUB_BITS);
    }
}
