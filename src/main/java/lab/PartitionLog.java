package lab;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * Which partition the i-th sent record landed on, in send order. With a null key the partition
 * is only known once the record is acknowledged (the built-in partitioner picks it inside
 * {@code send()}, the callback reports it), so the callback fills the slot for index i.
 *
 * <p>The send loop allocates chunks; the producer's I/O thread writes into them; the summary is
 * read after {@code close()}, which joins that thread.
 */
final class PartitionLog {

    private static final int CHUNK_BITS = 20;
    private static final int CHUNK = 1 << CHUNK_BITS;
    private final AtomicReferenceArray<int[]> chunks = new AtomicReferenceArray<>(4096);

    void ensure(long index) {
        int c = (int) (index >>> CHUNK_BITS);
        if (chunks.get(c) == null) {
            int[] chunk = new int[CHUNK];
            Arrays.fill(chunk, -1);
            chunks.set(c, chunk);
        }
    }

    void set(long index, int partition) {
        chunks.get((int) (index >>> CHUNK_BITS))[(int) (index & (CHUNK - 1))] = partition;
    }

    /** Consecutive same-partition runs over the first n records; failed records are skipped. */
    Summary summarize(long n, double avgRecordBytes) {
        var runs = new ArrayList<Integer>();
        var perPartition = new TreeMap<Integer, Long>();
        int current = -2;
        int length = 0;
        for (long i = 0; i < n; i++) {
            int[] chunk = chunks.get((int) (i >>> CHUNK_BITS));
            int p = chunk == null ? -1 : chunk[(int) (i & (CHUNK - 1))];
            if (p < 0) {
                continue;
            }
            perPartition.merge(p, 1L, Long::sum);
            if (p == current) {
                length++;
            } else {
                if (length > 0) {
                    runs.add(length);
                }
                current = p;
                length = 1;
            }
        }
        if (length > 0) {
            runs.add(length);
        }
        return new Summary(runs, perPartition, avgRecordBytes);
    }

    record Summary(List<Integer> runs, TreeMap<Integer, Long> perPartition, double avgRecordBytes) {

        String render() {
            if (runs.isEmpty()) {
                return "partition runs: no acknowledged records";
            }
            var sorted = new ArrayList<>(runs);
            Collections.sort(sorted);
            double mean = runs.stream().mapToInt(Integer::intValue).average().orElse(0);
            // The last run is cut off by the end of the experiment, so it is reported but the
            // "complete runs" mean excludes it (and the first, which started mid-stream for no one).
            double completeMean = runs.size() > 2
                    ? runs.subList(1, runs.size() - 1).stream().mapToInt(Integer::intValue).average().orElse(0)
                    : mean;
            return String.format(
                    "partition runs: %d runs; records/run mean %.1f (complete runs %.1f), median %d, max %d;"
                            + " ≈ %.1f KB/run (complete runs)%n  records per partition: %s",
                    runs.size(), mean, completeMean, sorted.get(sorted.size() / 2), sorted.getLast(),
                    completeMean * avgRecordBytes / 1024, perPartition);
        }
    }
}
