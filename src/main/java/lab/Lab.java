package lab;

import java.util.Arrays;

/** Entry point for bin/lab: {@code lab <command> [--key=value ...]}. */
public final class Lab {

    private Lab() {}

    public static void main(String[] argv) throws Exception {
        if (argv.length == 0) {
            usage();
            System.exit(2);
        }
        String[] rest = Arrays.copyOfRange(argv, 1, argv.length);
        try {
            switch (argv[0]) {
                case "topics" -> TopicSetup.run(rest);
                case "producer" -> LabProducer.run(rest);
                case "check" -> SeqCheck.run(rest);
                case "flip" -> ConfigFlip.run(rest);
                case "consumer" -> LabConsumer.run(rest);
                case "probe" -> GroupProbe.run(rest);
                default -> {
                    usage();
                    System.exit(2);
                }
            }
        } catch (Args.Usage e) {
            System.err.println(e.getMessage());
            System.exit(2);
        }
    }

    private static void usage() {
        System.err.println("""
                usage: bin/lab <command> [--key=value ...]
                  topics     create the lab-* topics (idempotent)
                  producer   rate-limited producer with metrics, send accounting and partition runs
                  check      read a topic written by producer --stamp=true: duplicates, out of order, missing
                  flip       flip a topic config back and forth on a timer (E1.7: min.insync.replicas)
                  consumer   N group members with a slow handler and spring-2.8-style commit error handling
                  probe      watch a consumer group from outside: state, owners, committed/end offsets
                run a command with --help for its options""");
    }
}
