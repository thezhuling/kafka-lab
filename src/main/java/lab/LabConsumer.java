package lab;

import java.time.Duration;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.FencedInstanceIdException;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/**
 * N consumer group members in one JVM (one thread and one KafkaConsumer each, like spring-kafka's
 * {@code concurrency=N}), with a slow record handler and the error handling of a spring-kafka 2.8
 * record listener built from plain client calls, so every step shows in the log:
 *
 * <ul>
 *   <li>{@code --commit=record}: {@code commitSync} after each record ({@code AckMode.MANUAL_IMMEDIATE});
 *       {@code batch}: once after the whole poll batch; {@code tick:<ms>}: {@code commitSync} of every
 *       owned partition's position whenever {@code epoch ms / <ms>} changes, so all members in all JVMs
 *       commit at the same moment (a Flink source committing on checkpoint); {@code auto}:
 *       {@code enable.auto.commit=true}, no commit of our own.
 *   <li>{@code --quiet=true}: no per-record or per-poll lines; a {@code pos} line every {@code --pos-ms}
 *       (each owned partition's position) and a {@code start-pos} line on every assignment instead.
 *   <li>A failed commit is handled like {@code DefaultErrorHandler} with {@code FixedBackOff}: seek
 *       back to the failed record, back off, poll again; after {@code --retries} back-offs the record
 *       is "recovered" (where the DLT publish would be), its offset committed, and the rest go on.
 *   <li>{@code --backoff=sleep}: back off by sleeping on the consumer thread, no poll() meanwhile
 *       (2.8's only way; 2.9's default {@code DefaultBackOffHandler}). {@code pause}: pause the
 *       partitions and keep polling ({@code ContainerPausingBackOffHandler}, 2.9+). {@code none}:
 *       a failed commit is not retried at all (a common fix: mark CommitFailedException not
 *       retryable): skip it and poll again at once.
 * </ul>
 *
 * The handler never fails by itself: the only errors are commits refused because the member was
 * kicked out or the group is rebalancing — exactly the rebalance-storm scenario. Every handled record is
 * logged ({@code done p0@123}) so duplicates can be counted across members afterwards.
 *
 * <p>{@code --instance-id=<prefix>} makes the members static ({@code group.instance.id=<prefix>-<i>},
 * the way spring-kafka appends {@code -n} per child container). SIGTERM stops gracefully, like a
 * spring container's stop(): each member finishes the record in hand, commits it and closes (a static
 * member's close() sends no LeaveGroup); only if that takes over 15 s are the threads interrupted.
 * {@link FencedInstanceIdException} (another JVM took this instance id) ends the member's thread.
 *
 * <p>{@code --recommit=blind} (with {@code --commit=batch}): a batch commit that failed is not dropped
 * but kept and sent again after every later poll() until it goes through, whatever the member owns by
 * then: the naive "just retry the commit" that CommitFailedException's javadoc warns against. The safe
 * variant above (deferred commits after RebalanceInProgressException) checks ownership first.
 *
 * <p>{@code --metrics-ms=<ms>}: a {@code metrics} line per member every that many ms with the fetch
 * metrics (cumulative fetch requests, bytes, records; averages over the client's 30 s window), our own
 * poll() count, and the end-to-end delay (handled minus CreateTime) of the records handled since the
 * previous line.
 */
final class LabConsumer {

    private static final Map<String, String> OPTIONS = new LinkedHashMap<>();

    static {
        OPTIONS.put("topic", "topic (default lab-consumer)");
        OPTIONS.put("members", "group members in this JVM, one thread each (default 1)");
        OPTIONS.put("name", "member name prefix, used as client.id <name>-<i> (default m)");
        OPTIONS.put("instance-id", "static membership: group.instance.id <prefix>-<i> (default: dynamic members)");
        OPTIONS.put("process-ms", "time to handle one record (default 0)");
        OPTIONS.put("commit", "record (commitSync per record, MANUAL_IMMEDIATE) | batch | tick:<ms> (commitSync all"
                + " positions on a wall-clock tick shared by every member) | auto (enable.auto.commit) (default record)");
        OPTIONS.put("quiet", "true = no per-record/per-poll lines, a pos line every --pos-ms instead (default false)");
        OPTIONS.put("pos-ms", "with --quiet: ms between pos lines (default 1000)");
        OPTIONS.put("backoff", "sleep | pause | none: what a failed commit does, see the class comment (default sleep)");
        OPTIONS.put("backoff-ms", "back-off per retry (default 500)");
        OPTIONS.put("retries", "back-offs before the record is recovered, like FixedBackOff maxAttempts (default 3)");
        OPTIONS.put("t0", "epoch ms that log times are relative to (default: JVM start)");
        OPTIONS.put("recommit", "none | blind: with --commit=batch, resend a failed batch commit after every later"
                + " poll() until it succeeds, without checking ownership (default none)");
        OPTIONS.put("metrics-ms", "ms between metrics lines (fetch metrics, polls, end-to-end delay); 0 = none"
                + " (default 0)");
        OPTIONS.put("e2e-from", "epoch ms from which records count in the summary's end-to-end delay (default 0)");
        OPTIONS.put("start-at", "epoch ms before which assigned partitions stay paused: members join (and keep"
                + " polling) but fetch nothing, so JVMs started apart begin work together (default: no gate)");
    }

    private static final DateTimeFormatter CLOCK = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

    private static volatile boolean running = true;
    private static long t0;
    private static long startAt;
    private static long e2eFrom;

    private LabConsumer() {}

    static void run(String[] argv) throws Exception {
        var args = Args.parse(argv, ConsumerConfig.configNames(), OPTIONS);
        String topic = args.str("topic", "lab-consumer");
        int members = args.integer("members", 1);
        String name = args.str("name", "m");
        String instanceId = args.str("instance-id", "");
        long processMs = args.lng("process-ms", 0);
        String commit = args.str("commit", "record");
        long tickMs = 0;
        if (commit.startsWith("tick:")) {
            tickMs = Long.parseLong(commit.substring(5));
            commit = "tick";
        } else if (!List.of("record", "batch", "auto").contains(commit)) {
            throw new Args.Usage("--commit must be record, batch, tick:<ms> or auto");
        }
        boolean quiet = Boolean.parseBoolean(args.str("quiet", "false"));
        long posMs = args.lng("pos-ms", 1000);
        String backoff = args.str("backoff", "sleep");
        if (!List.of("sleep", "pause", "none").contains(backoff)) {
            throw new Args.Usage("--backoff must be sleep, pause or none");
        }
        long backoffMs = args.lng("backoff-ms", 500);
        int retries = args.integer("retries", 3);
        String recommit = args.str("recommit", "none");
        if (!List.of("none", "blind").contains(recommit)) {
            throw new Args.Usage("--recommit must be none or blind");
        }
        if (recommit.equals("blind") && !commit.equals("batch")) {
            throw new Args.Usage("--recommit=blind needs --commit=batch");
        }
        long metricsMs = args.lng("metrics-ms", 0);
        t0 = args.lng("t0", System.currentTimeMillis());
        startAt = args.lng("start-at", 0);
        e2eFrom = args.lng("e2e-from", 0);

        var workers = new CopyOnWriteArrayList<Member>();
        var threads = new ArrayList<Thread>();
        for (int i = 1; i <= members; i++) {
            var props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:9092");
            props.put(ConsumerConfig.GROUP_ID_CONFIG, "lab-consumer");
            props.put(ConsumerConfig.CLIENT_ID_CONFIG, name + "-" + i);
            if (!instanceId.isEmpty()) {
                props.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, instanceId + "-" + i);
            }
            props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, Boolean.toString(commit.equals("auto")));
            props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
            props.putAll(args.client());
            var m = new Member(name + "-" + i, topic, props, processMs, commit, tickMs, quiet, posMs, backoff,
                    backoffMs, retries, recommit.equals("blind"), metricsMs);
            workers.add(m);
            var t = new Thread(m::loop, m.id);
            threads.add(t);
        }
        log("-", "start", String.format(Locale.ROOT,
                "topic=%s members=%d instance-id=%s process-ms=%d commit=%s backoff=%s backoff-ms=%d retries=%d"
                        + " recommit=%s metrics-ms=%d overrides=%s",
                topic, members, instanceId.isEmpty() ? "-" : instanceId + "-<i>", processMs,
                commit.equals("tick") ? "tick:" + tickMs : commit, backoff, backoffMs, retries, recommit, metricsMs,
                args.client()));

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            // graceful, like a spring container's stop(): finish (and commit) the record in hand, close
            running = false;
            log("-", "stop", "SIGTERM: finish the record in hand, commit, close()");
            long deadline = System.currentTimeMillis() + 15_000;
            try {
                for (Thread t : threads) {
                    t.join(Math.max(1, deadline - System.currentTimeMillis()));
                }
                if (threads.stream().anyMatch(Thread::isAlive)) {
                    log("-", "stop", "still running after 15 s: interrupt");
                    workers.forEach(Member::wakeup);
                    threads.forEach(Thread::interrupt);
                    for (Thread t : threads) {
                        t.join(10_000);
                    }
                }
            } catch (InterruptedException e) {
                return;
            }
            workers.forEach(Member::summary);
        }));
        threads.forEach(Thread::start);
        for (Thread t : threads) {
            t.join();
        }
    }

    static void log(String member, String event, String detail) {
        long now = System.currentTimeMillis();
        String line = String.format(Locale.ROOT, "%s t=%7.1f %-6s %-9s %s",
                LocalTime.now().format(CLOCK), (now - t0) / 1000.0, member, event, detail);
        synchronized (System.out) {
            System.out.println(line);
            System.out.flush();
        }
    }

    private static String parts(Collection<TopicPartition> tps) {
        return tps.stream().map(tp -> "p" + tp.partition()).sorted().toList().toString();
    }

    /** One group member: its own thread and KafkaConsumer. */
    private static final class Member {

        final String id;
        private final String topic;
        private final KafkaConsumer<byte[], byte[]> consumer;
        private final long processMs;
        private final String commit;
        private final long tickMs;
        private final boolean quiet;
        private final long posMs;
        private long lastTick;
        private long lastPos;
        private final String backoff;
        private final long backoffMs;
        private final int retries;
        private final boolean blindRecommit;
        private final long metricsMs;
        private long lastMetrics;

        /** --recommit=blind: offsets of a failed batch commit, resent after every poll() until accepted. */
        private final Map<TopicPartition, OffsetAndMetadata> stash = new HashMap<>();
        private long stashedAt;
        private int stashTries;

        private long polls;
        private long polledRecords;
        /** End-to-end delay of the records handled since the last metrics line, and over the whole run. */
        private LatencyHistogram e2e = new LatencyHistogram();
        private final LatencyHistogram e2eAll = new LatencyHistogram();

        /** Failed attempts per record ("p0@123"), like FailedRecordTracker. */
        private final Map<String, Integer> failures = new HashMap<>();
        /** Offsets whose commit hit RebalanceInProgressException, like 2.8's commitsDuringRebalance. */
        private final Map<TopicPartition, OffsetAndMetadata> deferred = new HashMap<>();
        private long pausedUntil;

        private long handled;
        private long commitsOk;
        private final Map<String, Integer> commitErrors = new TreeMap<>();
        private int assignments;
        private int lost;
        private int pollErrors;

        Member(String id, String topic, Properties props, long processMs, String commit, long tickMs,
                boolean quiet, long posMs, String backoff, long backoffMs, int retries, boolean blindRecommit,
                long metricsMs) {
            this.id = id;
            this.topic = topic;
            this.consumer = new KafkaConsumer<>(props);
            this.processMs = processMs;
            this.commit = commit;
            this.tickMs = tickMs;
            this.quiet = quiet;
            this.posMs = posMs;
            this.lastTick = tickMs > 0 ? System.currentTimeMillis() / tickMs : 0;
            this.backoff = backoff;
            this.backoffMs = backoffMs;
            this.retries = retries;
            this.blindRecommit = blindRecommit;
            this.metricsMs = metricsMs;
        }

        void wakeup() {
            consumer.wakeup();
        }

        void loop() {
            consumer.subscribe(List.of(topic), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> tps) {
                    log(id, "revoked", parts(tps));
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> tps) {
                    assignments++;
                    pausedUntil = 0;
                    log(id, "assigned", parts(tps) + " (now " + parts(consumer.assignment()) + ") generation "
                            + consumer.groupMetadata().generationId());
                    if (System.currentTimeMillis() < startAt) {
                        consumer.pause(tps); // start gate: stay in the group, fetch nothing yet
                    }
                    if (!tps.isEmpty()) {
                        log(id, "start-pos", "epoch=" + System.currentTimeMillis() + " " + positions(tps));
                    }
                }

                @Override
                public void onPartitionsLost(Collection<TopicPartition> tps) {
                    lost++;
                    log(id, "lost", parts(tps) + " (left the group without revoking: no commit possible)");
                }
            });
            try {
                boolean gated = startAt > 0;
                while (running) {
                    if (gated && System.currentTimeMillis() >= startAt) {
                        gated = false;
                        consumer.resume(consumer.paused());
                        log(id, "go", "start gate open, generation " + consumer.groupMetadata().generationId()
                                + ", own " + parts(consumer.assignment()));
                    }
                    ConsumerRecords<byte[], byte[]> records;
                    try {
                        records = consumer.poll(Duration.ofMillis(100));
                    } catch (IllegalStateException e) {
                        // 4.2.1 AsyncKafkaConsumer (group.protocol=consumer) after a poll timeout: buffered
                        // records of the lost partition -> "No current assignment for partition". A spring
                        // container logs exceptions from poll() and keeps looping; so do we.
                        pollErrors++;
                        if (pollErrors <= 3 || pollErrors % 100 == 0) {
                            log(id, "poll-error", "#" + pollErrors + " " + e.getClass().getSimpleName() + ": "
                                    + firstLine(e) + " -> poll again");
                        }
                        continue;
                    }
                    polls++;
                    polledRecords += records.count();
                    if (!stash.isEmpty()) {
                        recommitStash();
                    }
                    if (pausedUntil > 0 && System.currentTimeMillis() >= pausedUntil) {
                        pausedUntil = 0;
                        consumer.resume(consumer.paused());
                        log(id, "resume", "back-off over, partitions resumed");
                    }
                    if (!deferred.isEmpty()) {
                        commitDeferred();
                    }
                    if (!records.isEmpty()) {
                        var batch = new ArrayList<ConsumerRecord<byte[], byte[]>>();
                        records.forEach(batch::add);
                        trace("poll", batch.size() + " records " + ranges(batch));
                        switch (commit) {
                            case "record" -> handlePerRecord(batch);
                            case "batch" -> handleBatch(batch);
                            default -> handleNoCommit(batch);
                        }
                    }
                    if (commit.equals("tick")) {
                        maybeTick();
                    }
                    if (metricsMs > 0 && System.currentTimeMillis() - lastMetrics >= metricsMs) {
                        lastMetrics = System.currentTimeMillis();
                        logMetrics();
                    }
                    if (quiet && System.currentTimeMillis() - lastPos >= posMs && !consumer.assignment().isEmpty()) {
                        lastPos = System.currentTimeMillis();
                        log(id, "pos", "epoch=" + lastPos + " " + positions(consumer.assignment()));
                    }
                }
            } catch (WakeupException e) {
                // shutting down
            } catch (FencedInstanceIdException e) {
                log(id, "fenced", "FencedInstanceIdException: " + firstLine(e) + " -> member thread ends");
            } catch (InterruptedException e) {
                // shutting down during a sleep
            } finally {
                Thread.interrupted();
                if (metricsMs > 0) {
                    try {
                        logMetrics(); // last counters, on this thread: the consumer is not thread-safe
                    } catch (RuntimeException e) {
                        log(id, "metrics", "failed: " + e);
                    }
                }
                try {
                    consumer.close(Duration.ofSeconds(5));
                    log(id, "close", "closed");
                } catch (KafkaException e) {
                    log(id, "close", "failed: " + e);
                }
            }
        }

        private void handlePerRecord(List<ConsumerRecord<byte[], byte[]>> batch) throws InterruptedException {
            for (int i = 0; i < batch.size() && running; i++) {
                var r = batch.get(i);
                process(r);
                var tp = new TopicPartition(r.topic(), r.partition());
                try {
                    consumer.commitSync(Map.of(tp, new OffsetAndMetadata(r.offset() + 1)));
                    commitsOk++;
                    trace("done", key(r) + " commit=ok" + lag(r));
                    failures.remove(key(r));
                } catch (WakeupException | FencedInstanceIdException e) {
                    throw e;
                } catch (RebalanceInProgressException e) {
                    // spring-kafka 2.8 doCommitSync: not an error, keep the offset and commit it again after
                    // the next poll() for partitions still owned (checkRebalanceCommits)
                    log(id, "done", key(r) + " commit=deferred RebalanceInProgressException" + lag(r));
                    countError(e);
                    deferred.put(tp, new OffsetAndMetadata(r.offset() + 1));
                    failures.remove(key(r));
                } catch (KafkaException e) {
                    log(id, "done", key(r) + " commit=FAIL " + e.getClass().getSimpleName() + lag(r));
                    countError(e);
                    onCommitFailed(batch.subList(i, batch.size()), e);
                    return;
                }
            }
        }

        private void handleBatch(List<ConsumerRecord<byte[], byte[]>> batch) throws InterruptedException {
            var offsets = new HashMap<TopicPartition, OffsetAndMetadata>();
            for (var r : batch) {
                if (!running) {
                    log(id, "stop", "batch abandoned, nothing committed: it is fetched again by the next owner");
                    return;
                }
                process(r);
                trace("done", key(r) + lag(r));
                offsets.put(new TopicPartition(r.topic(), r.partition()), new OffsetAndMetadata(r.offset() + 1));
            }
            try {
                consumer.commitSync(offsets);
                commitsOk++;
                log(id, "commit", "ok " + offsets.keySet().size() + " partition(s)");
            } catch (WakeupException | FencedInstanceIdException e) {
                throw e;
            } catch (KafkaException e) {
                countError(e);
                log(id, "commit", "FAIL " + e.getClass().getSimpleName() + " gen=" + generation() + " "
                        + positionsOf(offsets) + ": " + firstLine(e));
                if (blindRecommit) {
                    stash.putAll(offsets);
                    stashedAt = System.currentTimeMillis();
                    stashTries = 0;
                    log(id, "stash", "kept " + positionsOf(offsets) + ": resent after every poll() until accepted");
                }
            }
        }

        /** --recommit=blind: resend the failed batch commit, owned or not. */
        private void recommitStash() {
            stashTries++;
            String owned = parts(consumer.assignment());
            try {
                consumer.commitSync(stash);
                commitsOk++;
                log(id, "recommit", String.format(Locale.ROOT, "ok %s after %d tries / %d ms, gen=%d, own %s",
                        positionsOf(stash), stashTries, System.currentTimeMillis() - stashedAt, generation(), owned));
                stash.clear();
            } catch (WakeupException | FencedInstanceIdException e) {
                throw e;
            } catch (KafkaException e) {
                countError(e);
                if (stashTries == 1 || stashTries % 50 == 0) {
                    log(id, "recommit", "FAIL try " + stashTries + " " + e.getClass().getSimpleName() + " gen="
                            + generation() + " own " + owned + ": " + firstLine(e));
                }
            }
        }

        private int generation() {
            try {
                return consumer.groupMetadata().generationId();
            } catch (KafkaException | IllegalStateException e) {
                return -9;
            }
        }

        /** "p0=123 p1=456": the offsets to commit, by partition. */
        private static String positionsOf(Map<TopicPartition, OffsetAndMetadata> offsets) {
            var byPartition = new TreeMap<Integer, Long>();
            offsets.forEach((tp, om) -> byPartition.put(tp.partition(), om.offset()));
            var sb = new StringBuilder();
            byPartition.forEach((p, o) -> sb.append(sb.isEmpty() ? "" : " ").append('p').append(p).append('=').append(o));
            return sb.toString();
        }

        /** Cumulative fetch counters (client-wide, not per topic), polls, and the e2e delay since last time. */
        private void logMetrics() {
            var h = e2e;
            e2e = new LatencyHistogram();
            log(id, "metrics", String.format(Locale.ROOT,
                    "epoch=%d fetches=%.0f bytes=%.0f records=%.0f polls=%d polled=%d fetch-latency-avg=%.1f"
                            + " fetch-size-avg=%.0f records-per-request-avg=%.1f e2e n=%d mean=%.1f p50=%.1f p99=%.1f"
                            + " max=%.1f",
                    System.currentTimeMillis(), fetchMetric("fetch-total"), fetchMetric("bytes-consumed-total"),
                    fetchMetric("records-consumed-total"), polls, polledRecords, fetchMetric("fetch-latency-avg"),
                    fetchMetric("fetch-size-avg"), fetchMetric("records-per-request-avg"), h.count(), h.meanMs(),
                    h.percentileMs(0.50), h.percentileMs(0.99), h.maxMs()));
        }

        private double fetchMetric(String name) {
            for (var e : consumer.metrics().entrySet()) {
                var n = e.getKey();
                if (n.name().equals(name) && n.group().equals("consumer-fetch-manager-metrics")
                        && !n.tags().containsKey("topic") && !n.tags().containsKey("partition")) {
                    return e.getValue().metricValue() instanceof Number v ? v.doubleValue() : Double.NaN;
                }
            }
            return Double.NaN;
        }

        /** tick / auto: handle the records, commit nothing here. */
        private void handleNoCommit(List<ConsumerRecord<byte[], byte[]>> batch) throws InterruptedException {
            for (var r : batch) {
                if (!running) {
                    return;
                }
                process(r);
                trace("done", key(r) + lag(r));
            }
        }

        /** tick: on a new wall-clock tick, commitSync every owned partition's position. */
        private void maybeTick() {
            long now = System.currentTimeMillis();
            long tick = now / tickMs;
            if (tick == lastTick) {
                return;
            }
            lastTick = tick;
            var offsets = new HashMap<TopicPartition, OffsetAndMetadata>();
            for (var tp : consumer.assignment()) {
                offsets.put(tp, new OffsetAndMetadata(consumer.position(tp)));
            }
            if (offsets.isEmpty()) {
                return;
            }
            try {
                consumer.commitSync(offsets);
                commitsOk++;
                log(id, "commit", String.format(Locale.ROOT, "tick ok late=%d ms took=%d ms epoch=%d %s",
                        now - tick * tickMs, System.currentTimeMillis() - now, now, positions(offsets.keySet())));
            } catch (WakeupException | FencedInstanceIdException e) {
                throw e;
            } catch (KafkaException e) {
                countError(e);
                log(id, "commit", "tick FAIL " + e.getClass().getSimpleName() + ": " + firstLine(e));
            }
        }

        /** "sum=N p0=x p1=y": positions (next offset to read) of the given owned partitions. */
        private String positions(Collection<TopicPartition> tps) {
            var pos = new TreeMap<Integer, Long>();
            for (var tp : tps) {
                try {
                    pos.put(tp.partition(), consumer.position(tp));
                } catch (KafkaException | IllegalStateException e) {
                    pos.put(tp.partition(), -1L);
                }
            }
            long sum = pos.values().stream().mapToLong(Long::longValue).sum();
            var sb = new StringBuilder("sum=").append(sum);
            pos.forEach((p, o) -> sb.append(' ').append('p').append(p).append('=').append(o));
            return sb.toString();
        }

        private void trace(String event, String detail) {
            if (!quiet) {
                log(id, event, detail);
            }
        }

        /**
         * DefaultErrorHandler for a record listener: {@code remaining} starts with the failed record.
         * Retry = seek back to it and back off; out of retries = recover it (commit its offset) and seek
         * to the record after it.
         */
        private void onCommitFailed(List<ConsumerRecord<byte[], byte[]>> remaining, KafkaException e)
                throws InterruptedException {
            var failed = remaining.get(0);
            int attempts = failures.merge(key(failed), 1, Integer::sum);
            log(id, "error", e.getClass().getSimpleName() + ": " + firstLine(e));
            boolean recover = backoff.equals("none") || attempts > retries;
            if (recover) {
                failures.remove(key(failed));
                log(id, "recover", key(failed) + (backoff.equals("none")
                        ? " not retryable: skipped, no back-off"
                        : " retries exhausted (" + retries + "): DLT, then commit it"));
                var tp = new TopicPartition(failed.topic(), failed.partition());
                try {
                    consumer.commitSync(Map.of(tp, new OffsetAndMetadata(failed.offset() + 1)));
                    commitsOk++;
                } catch (WakeupException | FencedInstanceIdException we) {
                    throw we;
                } catch (KafkaException ce) {
                    countError(ce);
                    log(id, "error", "commit after recover failed too: " + ce.getClass().getSimpleName());
                }
                seekToFirst(remaining.subList(1, remaining.size()));
                return;
            }
            seekToFirst(remaining);
            if (backoff.equals("sleep")) {
                log(id, "backoff", "attempt " + attempts + "/" + retries + ": sleep " + backoffMs + " ms, no poll()");
                Thread.sleep(backoffMs);
            } else {
                log(id, "backoff", "attempt " + attempts + "/" + retries + ": pause " + backoffMs
                        + " ms, keep polling");
                consumer.pause(consumer.assignment());
                pausedUntil = System.currentTimeMillis() + backoffMs;
            }
        }

        /** Commits deferred by a rebalance: retried for partitions still owned, dropped for the rest. */
        private void commitDeferred() {
            var owned = new HashMap<TopicPartition, OffsetAndMetadata>();
            var gone = new ArrayList<String>();
            deferred.forEach((tp, om) -> {
                if (consumer.assignment().contains(tp)) {
                    owned.put(tp, om);
                } else {
                    gone.add("p" + tp.partition() + "@" + (om.offset() - 1));
                }
            });
            deferred.clear();
            if (!gone.isEmpty()) {
                log(id, "deferred", "lost during rebalance, never committed: " + gone);
            }
            if (owned.isEmpty()) {
                return;
            }
            try {
                consumer.commitSync(owned);
                commitsOk++;
                log(id, "deferred", "committed after rebalance: " + owned.keySet().stream()
                        .map(tp -> "p" + tp.partition() + "@" + (owned.get(tp).offset() - 1)).toList());
            } catch (WakeupException | FencedInstanceIdException e) {
                throw e;
            } catch (KafkaException e) {
                countError(e);
                log(id, "deferred", "commit failed again: " + e.getClass().getSimpleName());
            }
        }

        /** Seek each partition to its first record in {@code records} (the rest are fetched again). */
        private void seekToFirst(List<ConsumerRecord<byte[], byte[]>> records) {
            var first = new LinkedHashMap<TopicPartition, Long>();
            for (var r : records) {
                first.putIfAbsent(new TopicPartition(r.topic(), r.partition()), r.offset());
            }
            first.forEach((tp, offset) -> {
                try {
                    consumer.seek(tp, offset);
                } catch (IllegalStateException e) {
                    log(id, "seek", "p" + tp.partition() + " no longer assigned");
                }
            });
        }

        private void process(ConsumerRecord<?, ?> r) throws InterruptedException {
            if (processMs > 0) {
                Thread.sleep(processMs);
            }
            handled++;
            long delayNanos = (System.currentTimeMillis() - r.timestamp()) * 1_000_000L;
            e2e.record(delayNanos);
            if (System.currentTimeMillis() >= e2eFrom) {
                e2eAll.record(delayNanos); // the summary's whole-run figures skip the warm-up
            }
        }

        private void countError(KafkaException e) {
            commitErrors.merge(e.getClass().getSimpleName(), 1, Integer::sum);
        }

        void summary() {
            log(id, "summary", String.format(Locale.ROOT,
                    "handled=%d commits-ok=%d commit-errors=%s assignments=%d lost=%d poll-errors=%d polls=%d polled=%d"
                            + " e2e-mean=%.1f e2e-p50=%.1f e2e-p99=%.1f e2e-max=%.1f",
                    handled, commitsOk, commitErrors, assignments, lost, pollErrors, polls, polledRecords, e2eAll.meanMs(),
                    e2eAll.percentileMs(0.50), e2eAll.percentileMs(0.99), e2eAll.maxMs()));
        }

        private static String key(ConsumerRecord<?, ?> r) {
            return "p" + r.partition() + "@" + r.offset();
        }

        /** End-to-end delay of a record: now minus its CreateTime (producer and consumer share a clock). */
        private static String lag(ConsumerRecord<?, ?> r) {
            return " lag=" + (System.currentTimeMillis() - r.timestamp());
        }

        private static String ranges(List<ConsumerRecord<byte[], byte[]>> batch) {
            var range = new TreeMap<Integer, long[]>();
            for (var r : batch) {
                range.computeIfAbsent(r.partition(), p -> new long[] {r.offset(), r.offset()})[1] = r.offset();
            }
            var sb = new StringBuilder();
            range.forEach((p, o) -> sb.append(sb.isEmpty() ? "" : " ").append("p").append(p).append('@')
                    .append(o[0]).append("..").append(o[1]));
            return sb.toString();
        }

        private static String firstLine(Throwable e) {
            String m = String.valueOf(e.getMessage());
            return m.length() > 160 ? m.substring(0, 160) + "…" : m;
        }
    }
}
