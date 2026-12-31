import java.util.*;

/**
 * A shard key can be judged before a single server exists. This program deals out one year of payments,
 * with a few very large merchants as in real life, and asks three questions: is the data even,
 * is today's traffic even, and how much must move when a server is added?
 */
public class ShardKeyChoice {
    static final int PAYMENTS = 5_000_000, CUSTOMERS = 1_000_000, MERCHANTS = 50_000, SHARDS = 8, BUCKETS = 1024;

    interface Key { int shard(int day, int customer, int merchant, int payment); }

    public static void main(String[] a) {
        double[] merchantCurve = zipf(MERCHANTS, 1.0);
        Map<String, Key> keys = new LinkedHashMap<>();
        keys.put("month (range)", (d, c, m, p) -> Math.min(d * 12 / 365, 11) * SHARDS / 12);
        keys.put("merchant (hash)", (d, c, m, p) -> bucket(m) % SHARDS);
        keys.put("customer (hash)", (d, c, m, p) -> bucket(c) % SHARDS);
        keys.put("merchant, big ones split", (d, c, m, p) -> bucket(m < 20 ? m * 1000 + p % 16 : 1_000_000 + m) % SHARDS);

        System.out.printf("An even share is %.1f%%%n%-26s %18s %22s%n", 100.0 / SHARDS, "shard key", "fullest shard", "busiest shard today");
        for (var k : keys.entrySet()) {
            Random r = new Random(7);
            long[] all = new long[SHARDS], today = new long[SHARDS];
            for (int p = 0; p < PAYMENTS; p++) {
                int day = p % 365, customer = r.nextInt(CUSTOMERS), merchant = pick(merchantCurve, r.nextDouble());
                int s = k.getValue().shard(day, customer, merchant, p);
                all[s]++;
                if (day == 364) today[s]++;
            }
            System.out.printf("%-26s %17.1f%% %21.1f%%%n", k.getKey(), share(all), share(today));
            if (k.getKey().startsWith("customer") && share(today) > 15) throw new AssertionError("customer hash should be even");
        }
        System.out.printf("largest merchant: %.1f%% of all payments%n", 100 * merchantCurve[0]);

        System.out.println("\nFrom 4 servers to 5: how many of 1,000,000 customers move?");
        TreeMap<Long, Integer> four = ring(4), five = ring(5);
        int[] map4 = new int[BUCKETS], map5 = new int[BUCKETS];
        for (int b = 0; b < BUCKETS; b++) map5[b] = map4[b] = b % 4;
        int[] load = {256, 256, 256, 256, 0};
        for (int b = 0; load[4] < BUCKETS / 5; b++) if (load[map5[b]] > BUCKETS / 5) { load[map5[b]]--; map5[b] = 4; load[4]++; }
        int mod = 0, consistent = 0, table = 0;
        for (int c = 0; c < CUSTOMERS; c++) {
            if (Long.remainderUnsigned(hash(c), 4) != Long.remainderUnsigned(hash(c), 5)) mod++;
            if (!owner(four, c).equals(owner(five, c))) consistent++;
            if (map4[bucket(c)] != map5[bucket(c)]) table++;
        }
        System.out.printf("hash %% servers:              %.1f%%%n", mod / 10_000.0);
        System.out.printf("consistent hashing:          %.1f%%%n", consistent / 10_000.0);
        System.out.printf("1,024 buckets and a map:     %.1f%%, in %d whole buckets%n", table / 10_000.0, load[4]);
        if (mod < 700_000 || table > 250_000) throw new AssertionError("unexpected movement");

        System.out.println("\n400 clinics on 8 servers, one of them has 30% of the traffic");
        double[] clinic = new double[400], curve = zipf(399, 0.7);
        clinic[0] = 0.30;
        for (int i = 1; i < 400; i++) clinic[i] = 0.70 * (curve[i - 1] - (i == 1 ? 0 : curve[i - 2]));
        giant("everybody by hash", clinic, 0);
        giant("the giant on 1 server of its own", clinic, 1);
        giant("the giant split over 3 servers", clinic, 3);

        System.out.println("\nOne question to N servers, each slow once in 100 (calculated)");
        for (int n : new int[]{1, 4, 16, 64, 100}) System.out.printf("%3d servers: %.0f%% of the questions are slow%n", n, 100 * (1 - Math.pow(0.99, n)));
    }

    /** Gives the giant (clinic 0) some servers of its own and places the others, largest first, on the emptiest of the rest. */
    static void giant(String name, double[] clinic, int own) {
        double[] load = new double[SHARDS];
        int neighbors = 0;
        for (int s = 0; s < own; s++) load[s] = clinic[0] / own;
        int home = bucket(0) % SHARDS;
        if (own == 0) load[home] = clinic[0];
        for (int i = 1; i < clinic.length; i++) {
            int s = own;
            if (own == 0) s = bucket(i) % SHARDS;
            else for (int x = own; x < SHARDS; x++) if (load[x] < load[s]) s = x;
            load[s] += clinic[i];
            if (own == 0 && s == home) neighbors++;
        }
        System.out.printf("%-34s busiest server %4.1f%%, clinics that share a server with the giant: %d, busiest server without the giant %4.1f%%%n", name,
                100 * Arrays.stream(load).max().getAsDouble(), neighbors,
                100 * java.util.stream.IntStream.range(0, SHARDS).filter(x -> own == 0 ? x != home : x >= own).mapToDouble(x -> load[x]).max().getAsDouble());
    }

    static int bucket(int key) { return (int) Long.remainderUnsigned(hash(key), BUCKETS); }

    /** A fixed, well-mixed hash (the finalizer of SplitMix64). Never use hashCode() for this: it must never change. */
    static long hash(long x) {
        x += 0x9E3779B97F4A7C15L;
        x = (x ^ (x >>> 30)) * 0xBF58476D1CE4E5B9L;
        x = (x ^ (x >>> 27)) * 0x94D049BB133111EBL;
        return x ^ (x >>> 31);
    }

    static TreeMap<Long, Integer> ring(int servers) {
        TreeMap<Long, Integer> r = new TreeMap<>();
        for (int s = 0; s < servers; s++) for (int v = 0; v < 256; v++) r.put(hash(s * 100_000L + v + 77_000_000_000L), s);
        return r;
    }
    static Integer owner(TreeMap<Long, Integer> ring, int key) {
        var e = ring.ceilingEntry(hash(key));
        return (e != null ? e : ring.firstEntry()).getValue();
    }

    /** Result[0] is the share of the largest; the rest is cumulative for picking. */
    static double[] zipf(int n, double s) {
        double sum = 0;
        for (int i = 1; i <= n; i++) sum += 1 / Math.pow(i, s);
        double[] c = new double[n];
        double run = 0;
        for (int i = 1; i <= n; i++) c[i - 1] = run += 1 / Math.pow(i, s) / sum;
        return c;
    }
    static int pick(double[] curve, double x) { int i = Arrays.binarySearch(curve, x); return Math.min(i < 0 ? -i - 1 : i, curve.length - 1); }
    static double share(long[] v) { return 100.0 * Arrays.stream(v).max().getAsLong() / Arrays.stream(v).sum(); }
}
