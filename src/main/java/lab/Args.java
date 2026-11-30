package lab;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;

/**
 * {@code --key=value} arguments split in two: keys the Kafka client knows (e.g. {@code linger.ms})
 * become client properties untouched; the rest must be declared lab options. An unknown key is an
 * error rather than a silently ignored typo — a misspelt {@code --lingers.ms=2000} would otherwise
 * run the experiment on the default and "confirm" the wrong conclusion.
 */
final class Args {

    private final Map<String, String> lab = new LinkedHashMap<>();
    private final Properties client = new Properties();

    private Args() {}

    static Args parse(String[] argv, Set<String> clientKeys, Map<String, String> labOptions) {
        var args = new Args();
        for (String a : argv) {
            if (a.equals("--help") || a.equals("-h")) {
                throw new Usage(usage(labOptions));
            }
            if (!a.startsWith("--") || !a.contains("=")) {
                throw new Usage("expected --key=value, got: " + a + "\n\n" + usage(labOptions));
            }
            String key = a.substring(2, a.indexOf('='));
            String value = a.substring(a.indexOf('=') + 1);
            if (clientKeys.contains(key)) {
                args.client.setProperty(key, value);
            } else if (labOptions.containsKey(key)) {
                args.lab.put(key, value);
            } else {
                throw new Usage("unknown option --" + key
                        + " (neither a lab option nor a client config name)\n\n" + usage(labOptions));
            }
        }
        return args;
    }

    Properties client() {
        return client;
    }

    String str(String key, String def) {
        return lab.getOrDefault(key, def);
    }

    int integer(String key, int def) {
        return lab.containsKey(key) ? Integer.parseInt(lab.get(key)) : def;
    }

    long lng(String key, long def) {
        return lab.containsKey(key) ? Long.parseLong(lab.get(key)) : def;
    }

    double dbl(String key, double def) {
        return lab.containsKey(key) ? Double.parseDouble(lab.get(key)) : def;
    }

    private static String usage(Map<String, String> labOptions) {
        var sb = new StringBuilder("lab options:\n");
        new TreeSet<>(labOptions.keySet())
                .forEach(k -> sb.append(String.format("  --%-12s %s%n", k, labOptions.get(k))));
        sb.append("any other --<client.config>=<value> is passed to the Kafka client as-is");
        return sb.toString();
    }

    /** Bad arguments: printed without a stack trace. */
    static final class Usage extends RuntimeException {
        Usage(String message) {
            super(message);
        }
    }
}
