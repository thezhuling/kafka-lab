package lab;

import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Random;

/**
 * Synthetic flight-route-shaped JSON records of roughly a target size. Shape, not content: field
 * names repeat and values are drawn from small vocabularies the way real route records are, so the
 * codecs have something to work with — but the compression ratio is <em>not</em> a real-world
 * ratio. For codec numbers that should match real traffic, feed real samples.
 *
 * <p>A fixed pool is generated up front (seeded, so runs are repeatable) and cycled through, so the
 * send loop measures the client rather than JSON building.
 */
final class PayloadGenerator {

    private static final String[] CITIES = {"BKK", "SIN", "HKG", "NRT", "ICN", "KUL", "SGN", "MNL",
        "CGK", "DPS", "PVG", "PEK", "CAN", "SZX", "TPE", "SYD", "MEL", "LHR", "CDG", "FRA", "DXB"};
    private static final String[] CARRIERS = {"SQ", "TG", "CX", "MH", "VN", "PR", "GA", "CZ", "MU",
        "CA", "JL", "NH", "KE", "OZ", "QF", "EK", "BA", "AF", "LH"};
    private static final String[] CHANNELS = {"AGODADC", "TVLK", "TTN", "TONGCHENG", "EXPEDIA"};
    private static final String[] CABINS = {"Y", "Y", "Y", "W", "C"};
    private static final String[] RBD = {"K", "L", "M", "N", "Q", "S", "T", "V", "W", "H", "B", "Y"};

    private PayloadGenerator() {}

    static byte[][] pool(int targetBytes, long seed) {
        int poolSize = Math.max(16, Math.min(4096, (16 << 20) / Math.max(1, targetBytes)));
        var random = new Random(seed);
        var pool = new byte[poolSize][];
        for (int i = 0; i < poolSize; i++) {
            pool[i] = record(random, targetBytes, i).getBytes(StandardCharsets.UTF_8);
        }
        return pool;
    }

    private static String record(Random r, int targetBytes, int seq) {
        String dep = pick(r, CITIES);
        String arr = pick(r, CITIES);
        String date = String.format(Locale.ROOT, "2026-%02d-%02d", 10 + r.nextInt(3), 1 + r.nextInt(28));
        var sb = new StringBuilder(targetBytes + 512);
        sb.append("{\"searchId\":\"").append(Long.toHexString(r.nextLong())).append('-').append(seq)
                .append("\",\"channel\":\"").append(pick(r, CHANNELS))
                .append("\",\"supplierId\":").append(1000 + r.nextInt(400))
                .append(",\"tripType\":").append(1 + r.nextInt(2))
                .append(",\"depCity\":\"").append(dep).append("\",\"arrCity\":\"").append(arr)
                .append("\",\"depDate\":\"").append(date)
                .append("\",\"adultNum\":").append(1 + r.nextInt(2)).append(",\"childNum\":").append(r.nextInt(2))
                .append(",\"businessTime\":\"2026-10-10 09:").append(two(r.nextInt(60))).append(':')
                .append(two(r.nextInt(60))).append('.').append(r.nextInt(1000)).append("\",\"segments\":[");
        // Segments until the record is near the target; prices close the record.
        int s = 0;
        while (sb.length() < targetBytes - 260) {
            if (s++ > 0) {
                sb.append(',');
            }
            String carrier = pick(r, CARRIERS);
            int hh = r.nextInt(24);
            sb.append("{\"carrier\":\"").append(carrier).append("\",\"flightNo\":\"").append(carrier)
                    .append(100 + r.nextInt(900)).append("\",\"dep\":\"").append(pick(r, CITIES))
                    .append("\",\"arr\":\"").append(pick(r, CITIES)).append("\",\"depTime\":\"").append(date)
                    .append('T').append(two(hh)).append(':').append(two(5 * r.nextInt(12)))
                    .append("\",\"arrTime\":\"").append(date).append('T').append(two((hh + 1 + r.nextInt(8)) % 24))
                    .append(':').append(two(5 * r.nextInt(12))).append("\",\"cabin\":\"").append(pick(r, CABINS))
                    .append("\",\"rbd\":\"").append(pick(r, RBD)).append("\",\"fareBasis\":\"")
                    .append(pick(r, RBD)).append("LOW").append(dep.charAt(0)).append(arr.charAt(0))
                    .append("\",\"baggage\":\"").append(20 + 5 * r.nextInt(3)).append("K\",\"seats\":")
                    .append(1 + r.nextInt(9)).append('}');
        }
        sb.append("],\"prices\":[");
        String[] pax = {"ADT", "CHD"};
        for (int p = 0; p < pax.length; p++) {
            if (p > 0) {
                sb.append(',');
            }
            sb.append("{\"paxType\":\"").append(pax[p]).append("\",\"base\":")
                    .append(String.format(Locale.ROOT, "%.2f", 40 + r.nextDouble() * 900))
                    .append(",\"tax\":").append(String.format(Locale.ROOT, "%.2f", 5 + r.nextDouble() * 200))
                    .append(",\"currency\":\"USD\",\"ruleId\":").append(r.nextInt(100000)).append('}');
        }
        return sb.append("]}").toString();
    }

    private static String pick(Random r, String[] values) {
        return values[r.nextInt(values.length)];
    }

    private static String two(int v) {
        return v < 10 ? "0" + v : Integer.toString(v);
    }
}
