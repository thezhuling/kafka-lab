# storm-replica (placeholder)

Reserved for experiments E2.2 and E6.4: reproduce the rebalance storm on a spring-kafka
stack and compare the two back-off handlers.

- **What amplified the storm** was spring-kafka 2.8's sleeping back-off: after an error the
  container slept without polling, so a member that had already overrun `max.poll.interval.ms`
  stayed out of the group and the rebalance passed from member to member.
- **spring-kafka 2.9** added `ContainerPausingBackOffHandler` (pause the container, keep
  polling). It is **not** the default: `DefaultErrorHandler` still uses the sleeping
  `DefaultBackOffHandler` unless the pausing one is configured. Whether a given service configures it
  is easy to get wrong; this module is meant to show the difference.

Why a separate module: it needs Spring Boot 2.7 (spring-kafka 2.8/2.9) and JDK 17, while the main
lab builds plain kafka-clients on Java 25. Build it on its own, see the comment in `pom.xml`.

Planned layout (stage 2):

| Class | Purpose |
|---|---|
| `StormApp` | one `@KafkaListener`, `--process-ms`, `--fail-every` |
| `BackOffConfig` | `DefaultBackOffHandler` vs `ContainerPausingBackOffHandler`, chosen by a property |

Run against the topic of experiment E2.1: 2 partitions, 6 members (2 JVMs × concurrency 3).
