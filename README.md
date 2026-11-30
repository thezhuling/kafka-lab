# kafka-lab

Experiments for learning Kafka from the client up, with plain `kafka-clients` (no Spring). Each
stage reproduces common production problems (producer buffer exhaustion, oversized batches, slow
replicas, rebalance storms, commit sawtooth, ...) on a local broker, and `notes/stage-<n>.md` records
what each experiment actually showed. The notes are in Chinese; scripts and code comments are in English.

## Prerequisites

- The broker from [bootcamp-framework](https://github.com/thezhuling/bootcamp-framework): `cd bootcamp-framework/doc/docker/kafka && docker compose up -d --wait`
  (three-node variant: `docker compose -f docker-compose.cluster.yml up -d --wait`). The scripts
  detect which one is running.
- Java 25, Maven 3.9. `bin/lab` builds on first use and whenever `src/` or `pom.xml` changed.
- E1.2 pulls `nicolaka/netshoot` once, to run `tc` next to the broker.

## Layout

| Path | What |
|---|---|
| `bin/lab` | `bin/lab topics`, `bin/lab producer --help` |
| `bin/k` | Kafka's own CLI tools inside the broker container: `bin/k kafka-topics --list`; adds `--bootstrap-server` and prints the full command; on the three-node cluster it uses whichever node is running |
| `bin/learn`, `learn/` | single-file Java programs for the beginner lessons, run without a build step: `bin/learn MyProducer 5`, `bin/learn MyConsumer` (lesson 5, topic `java-demo`), `bin/learn SyncProducer 5 1000` (lesson 6, topic `sync-demo`), `bin/learn AcksProducer replicas all 6` (lesson 7, three-node cluster), `bin/learn SlowConsumer 1500 10` and `bin/learn SilentProducer [callback]` (lesson 8, topics `slow-demo`, `silent-demo`) |
| `src/main/java/lab/` | `LabProducer` (fixed-rate producer), `MetricsDumper` (client metrics → console + CSV), `SendAccounting` (thrown / failed / acked, send() block time), `PartitionLog` (which partition each record went to), `TopicSetup` (Admin API) |
| `experiments/` | one script per experiment, `e<stage>-<n>-<name>.sh`; `lib.sh` holds the helpers |
| `experiments/guided/` | the same experiments split into single runs, for working through them step by step; logs go to `target/guided/` |
| `docs/` | lessons, deep-dive handouts, exams, glossary and summary (Chinese); start at [`docs/README.md`](docs/README.md) |
| `notes/stage-<n>.md` | what each experiment showed, in the hypothesis / setup / observation / conclusion form |
| `notes/data/` | raw output of the runs the notes quote |
| `storm-replica/` | placeholder: Boot 2.7 + spring-kafka 2.9.13 + kafka-clients 3.6.2, for the rebalance-storm experiments |

## Two client versions

| | kafka-clients | how |
|---|---|---|
| main line | 4.2.1 (what Spring Boot 4.1.1 manages) | `bin/lab ...` |
| prod-fidelity | 3.6.2 (older client) | `LAB_PROFILE=prod-fidelity bin/lab ...` |

Same code, built into `target/` and `target-prod-fidelity/`. The startup log prints
`Kafka version:` and the full `ProducerConfig values:` dump, defaults included, which is where the
two lines differ (for example `linger.ms` defaults to 5 on 4.2.1 and 0 on 3.6.2).

## Options

```shell
bin/lab producer --help
```

Any `--key=value` whose key is a producer config name goes to the client unchanged
(`--linger.ms=50 --batch.size=262144 --compression.type=zstd`). Everything else must be a lab
option (`--rate`, `--duration`, `--count`, `--size`, `--mode`, `--key`, `--csv`, ...). An unknown
key is an error, so a typo cannot silently run the experiment on a default.

## Running an experiment

```shell
bin/lab topics                                   # once per broker (idempotent)
experiments/e1-1-linger.sh | tee notes/data/e1-1-linger.txt
```

## License

[MIT](LICENSE)
