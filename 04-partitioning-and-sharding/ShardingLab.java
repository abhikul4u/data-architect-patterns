import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/**
 * Four independent PostgreSQL servers as shards. Moves a bucket of customers from one server to another while
 * they keep paying, shows what an outdated map does, asks all shards at once, and crashes a transfer in the middle.
 */
public class ShardingLab {
    static final String HOST = System.getenv().getOrDefault("LAB_HOST", "localhost");
    static final String CONTROL = System.getenv().getOrDefault("SHARDS_CONTROL",
            "docker compose exec -T ha bash /work/04-partitioning-and-sharding/servers.sh");
    static final int SERVERS = 4, BUCKETS = 64, WALLETS = 64_000, MOVING = 7;
    static final long START = 10_000_000;

    /** The seating chart: which server owns which bucket. In production it lives in a small, replicated store. */
    static final AtomicIntegerArray chart = new AtomicIntegerArray(BUCKETS);

    public static void main(String[] a) throws Exception {
        control("up");
        try {
            createShards();
            askOneOrAll();
            moveBucketWhilePaying();
            outdatedChart();
            crashedTransfer();
        } finally { control("down"); }
    }

    static int bucketOf(long wallet) { return (int) (wallet % BUCKETS); }     // wallet numbers here are already even

    static void createShards() throws Exception {
        for (int s = 0; s < SERVERS; s++) try (Connection c = open(s)) {
            run(c, "CREATE TABLE owned_bucket (bucket int PRIMARY KEY)");
            run(c, "CREATE TABLE wallet  (bucket int, id bigint, phone text NOT NULL, paise bigint NOT NULL CHECK (paise >= 0), PRIMARY KEY (bucket, id))");
            run(c, "CREATE TABLE payment (bucket int, id uuid, wallet bigint NOT NULL, paise bigint NOT NULL, PRIMARY KEY (bucket, id))");
            run(c, "INSERT INTO owned_bucket SELECT b FROM generate_series(0, " + (BUCKETS - 1) + ") b WHERE b % " + SERVERS + " = " + s);
            run(c, "INSERT INTO wallet SELECT w % " + BUCKETS + ", w, '9' || lpad(w::text, 9, '0'), " + START + " FROM generate_series(1, " + WALLETS + ") w WHERE (w % " + BUCKETS + ") % " + SERVERS + " = " + s);
            run(c, "CREATE INDEX ON wallet (phone)");
            if (s == MOVING % SERVERS)                                          // give the moving bucket a history
                run(c, "INSERT INTO payment SELECT " + MOVING + ", gen_random_uuid(), 7, 0 FROM generate_series(1, 500000)");
            run(c, "ANALYZE");
        }
        for (int b = 0; b < BUCKETS; b++) chart.set(b, b % SERVERS);
    }

    // ---------- 1. A question with the shard key, and one without
    static void askOneOrAll() throws Exception {
        title("1. Find a wallet by its number (one server) or by phone (all four)");
        Connection[] c = new Connection[SERVERS];
        for (int s = 0; s < SERVERS; s++) c[s] = open(s);
        try (ExecutorService pool = Executors.newFixedThreadPool(SERVERS)) {
            List<Double> one = new ArrayList<>(), all = new ArrayList<>();
            for (int i = 0; i < 3_000; i++) {
                long w = 1 + ThreadLocalRandom.current().nextLong(WALLETS), t = System.nanoTime();
                value(c[chart.get(bucketOf(w))], "SELECT paise FROM wallet WHERE bucket = " + bucketOf(w) + " AND id = " + w);
                one.add((System.nanoTime() - t) / 1e6);
                String phone = "9" + String.format("%09d", w);
                t = System.nanoTime();
                List<Future<String>> answers = new ArrayList<>();
                for (Connection x : c) answers.add(pool.submit(() -> value(x, "SELECT paise FROM wallet WHERE phone = '" + phone + "'")));
                for (Future<String> f : answers) f.get();
                all.add((System.nanoTime() - t) / 1e6);
            }
            System.out.printf("by number: median %.2f ms, slowest of 100 %.2f ms; by phone: median %.2f ms, slowest of 100 %.2f ms, and 4 times the work%n",
                    at(one, .5), at(one, .99), at(all, .5), at(all, .99));
        }
        for (Connection x : c) x.close();
    }

    // ---------- 2. Move one bucket to another server while its customers keep paying
    static void moveBucketWhilePaying() throws Exception {
        title("2. Move bucket " + MOVING + " with 500,000 old payments while 8 customers keep paying");
        int from = chart.get(MOVING), to = (from + 1) % SERVERS;
        Map<UUID, Long> confirmed = new ConcurrentHashMap<>();
        AtomicBoolean stop = new AtomicBoolean();
        AtomicLong slowest = new AtomicLong(), slowestBefore = new AtomicLong(), retried = new AtomicLong();
        AtomicReference<Throwable> error = new AtomicReference<>();
        ExecutorService customers = Executors.newFixedThreadPool(8);
        for (int i = 0; i < 8; i++) customers.submit(() -> {
            try (Shards s = new Shards()) {
                while (!stop.get()) {
                    boolean moving = ThreadLocalRandom.current().nextInt(4) == 0;       // one in four pays from the moving bucket
                    long w = moving ? MOVING + BUCKETS * (1 + ThreadLocalRandom.current().nextLong(900)) : 1 + ThreadLocalRandom.current().nextLong(WALLETS);
                    UUID id = UUID.randomUUID();
                    long t = System.nanoTime();
                    retried.addAndGet(s.pay(id, w, 100));
                    slowest.accumulateAndGet(System.nanoTime() - t, Math::max);
                    confirmed.put(id, w);
                }
            } catch (Throwable e) { error.compareAndSet(null, e); }
        });
        Thread.sleep(3_000);
        slowestBefore.set(slowest.getAndSet(0));
        long t0 = System.nanoTime(), pause;
        try (Connection old = open(from); Connection fresh = open(to)) {
            // Copy, then keep following. Customers notice nothing.
            run(old, "CREATE PUBLICATION move_7 FOR TABLE wallet WHERE (bucket = 7), payment WHERE (bucket = 7)");
            run(fresh, "CREATE SUBSCRIPTION move_7 CONNECTION 'host=127.0.0.1 port=" + (5461 + from) + " dbname=postgres user=lab password=lab' PUBLICATION move_7");
            while (!value(fresh, "SELECT count(*) FROM pg_subscription_rel WHERE srsubstate <> 'r'").equals("0")) Thread.sleep(50);
            waitUntilCopied(old);
            System.out.printf("copied after %.1f s%n", (System.nanoTime() - t0) / 1e9);

            // The switch: the old server gives the bucket up, the last changes arrive, the new server takes it.
            long s = System.nanoTime();
            run(old, "DELETE FROM owned_bucket WHERE bucket = 7");                       // waits for payments in progress
            waitUntilCopied(old);
            run(fresh, "INSERT INTO owned_bucket VALUES (7)");
            chart.set(MOVING, to);
            pause = System.nanoTime() - s;
            Thread.sleep(2_000);
            stop.set(true);
            customers.shutdown();
            customers.awaitTermination(10, TimeUnit.SECONDS);
            run(fresh, "DROP SUBSCRIPTION move_7");
            run(old, "DROP PUBLICATION move_7");
            run(old, "DELETE FROM payment WHERE bucket = 7");                            // only now is the old copy removed
            run(old, "DELETE FROM wallet WHERE bucket = 7");
        }
        if (error.get() != null) throw new AssertionError("a customer saw an error", error.get());
        System.out.printf("bucket closed for %.0f ms; slowest payment %.0f ms (before the move %.0f ms); %d attempts sent again%n",
                pause / 1e6, slowest.get() / 1e6, slowestBefore.get() / 1e6, retried.get());
        checkBooks(confirmed);
        check(slowest.get() < 3_000_000_000L, "nobody may wait longer than 3 seconds");
    }

    static void waitUntilCopied(Connection old) throws Exception {
        String end = value(old, "SELECT pg_current_wal_lsn()");
        while (!"t".equals(value(old, "SELECT replay_lsn >= '" + end + "'::pg_lsn FROM pg_stat_replication WHERE application_name = 'move_7'"))) Thread.sleep(2);
    }

    /** Every confirmed payment exists exactly once, and every balance equals its start minus its payments. */
    static void checkBooks(Map<UUID, Long> confirmed) throws Exception {
        Set<UUID> found = new HashSet<>();
        long rows = 0, wrong = 0;
        for (int s = 0; s < SERVERS; s++) try (Connection c = open(s); Statement st = c.createStatement()) {
            ResultSet r = st.executeQuery("SELECT id FROM payment WHERE paise > 0");
            while (r.next()) { found.add(r.getObject(1, UUID.class)); rows++; }
            wrong += Long.parseLong(value(c, "SELECT count(*) FROM wallet w WHERE paise <> " + START
                    + " - (SELECT coalesce(sum(paise), 0) FROM payment p WHERE p.bucket = w.bucket AND p.wallet = w.id)"));
        }
        System.out.printf("%,d payments confirmed, %d missing, %d stored twice, %d wrong balances%n", confirmed.size(),
                confirmed.keySet().stream().filter(x -> !found.contains(x)).count(), rows - found.size(), wrong);
        check(found.containsAll(confirmed.keySet()) && rows == found.size() && wrong == 0, "the books must agree after the move");
    }

    // ---------- 3. A service that still holds yesterday's chart
    static void outdatedChart() throws Exception {
        title("3. A service with yesterday's chart pays from bucket 7");
        int old = MOVING % SERVERS;
        long w = MOVING + BUCKETS;
        try (Connection c = open(old)) {
            run(c, "INSERT INTO wallet VALUES (7, " + w + ", 'left behind', " + START + ")");   // as if the old copy had not been cleaned up yet
            run(c, "UPDATE wallet SET paise = paise - 100 WHERE bucket = 7 AND id = " + w);
            System.out.println("no check on the server: accepted by the old server, invisible to everyone else");
            boolean accepted = Shards.payOn(c, UUID.randomUUID(), w, 100);
            System.out.println("with the ownership check: accepted = " + accepted + ", so the service reloads the chart and tries again");
            check(!accepted, "a server must refuse a bucket it does not own");
            run(c, "DELETE FROM wallet WHERE bucket = 7");
        }
    }

    // ---------- 4. Money that must leave one server and arrive on another
    static void crashedTransfer() throws Exception {
        title("4. Transfer Rs 500 between two servers, and crash in the middle");
        long asha = 1, ravi = 2;                                                       // buckets 1 and 2, servers 1 and 2
        try (Connection a = open(chart.get(1)); Connection r = open(chart.get(2)); Connection other = open(chart.get(1))) {
            List<Double> local = new ArrayList<>(), two = new ArrayList<>();
            for (int i = 0; i < 300; i++) {
                long t = System.nanoTime();
                run(a, "BEGIN; UPDATE wallet SET paise = paise - 1 WHERE bucket = 1 AND id = 1; UPDATE wallet SET paise = paise + 1 WHERE bucket = 1 AND id = 65; COMMIT");
                local.add((System.nanoTime() - t) / 1e6);
                t = System.nanoTime();
                run(a, "BEGIN; UPDATE wallet SET paise = paise - 1 WHERE bucket = 1 AND id = 1; PREPARE TRANSACTION 'out'");
                run(r, "BEGIN; UPDATE wallet SET paise = paise + 1 WHERE bucket = 2 AND id = 2; PREPARE TRANSACTION 'in'");
                run(a, "COMMIT PREPARED 'out'");
                run(r, "COMMIT PREPARED 'in'");
                two.add((System.nanoTime() - t) / 1e6);
            }
            System.out.printf("same server %.2f ms, two-phase commit %.2f ms (medians, no network distance)%n", at(local, .5), at(two, .5));

            run(a, "BEGIN; UPDATE wallet SET paise = paise - 50000 WHERE bucket = 1 AND id = 1; PREPARE TRANSACTION 'transfer-9'");
            // ... and the coordinator dies here. Nobody says commit, nobody says roll back.
            run(other, "SET lock_timeout = '2s'");
            boolean stuck = false;
            try { run(other, "UPDATE wallet SET paise = paise - 100 WHERE bucket = 1 AND id = 1"); }
            catch (SQLException e) { stuck = "55P03".equals(e.getSQLState()); }
            System.out.println("two-phase commit, coordinator gone: Asha's wallet stays locked until somebody decides: " + stuck);
            check(stuck, "a prepared transaction must keep its locks");
            run(a, "ROLLBACK PREPARED 'transfer-9'");

            // The alternative: two ordinary transactions with a note in between.
            for (Connection c : List.of(a, r)) {
                run(c, "CREATE TABLE outgoing (id uuid PRIMARY KEY, to_wallet bigint NOT NULL, paise bigint NOT NULL, delivered boolean NOT NULL DEFAULT false)");
                run(c, "CREATE TABLE received (id uuid PRIMARY KEY)");
            }
            long before = balance(a, 1, asha), ravisBefore = balance(r, 2, ravi);
            UUID id = UUID.randomUUID();
            sendMoney(a, id, asha, ravi, 50_000);
            // ... the service dies here. The note survives, and a worker delivers it, even twice.
            System.out.printf("note saved: Asha %+d, Ravi %+d, on the way %s%n", balance(a, 1, asha) - before, balance(r, 2, ravi) - ravisBefore,
                    value(a, "SELECT sum(paise) FROM outgoing WHERE NOT delivered"));
            receiveMoney(r, id, ravi, 50_000);
            receiveMoney(r, id, ravi, 50_000);                                         // the worker crashed and repeats
            run(a, "UPDATE outgoing SET delivered = true WHERE id = '" + id + "'");
            System.out.printf("delivered twice, counted once: Asha %+d, Ravi %+d%n", balance(a, 1, asha) - before, balance(r, 2, ravi) - ravisBefore);
            check(balance(a, 1, asha) - before == -50_000 && balance(r, 2, ravi) - ravisBefore == 50_000, "no paisa may appear or vanish");
        }
    }

    /** On the sender's server: take the money and write the note, together or not at all. */
    static void sendMoney(Connection c, UUID id, long from, long to, long paise) throws SQLException {
        run(c, "BEGIN; UPDATE wallet SET paise = paise - " + paise + " WHERE bucket = " + bucketOf(from) + " AND id = " + from
                + "; INSERT INTO outgoing (id, to_wallet, paise) VALUES ('" + id + "', " + to + ", " + paise + "); COMMIT");
    }

    /** On the receiver's server: the same note is counted only once, however often it arrives. */
    static void receiveMoney(Connection c, UUID id, long to, long paise) throws SQLException {
        run(c, "WITH first_time AS (INSERT INTO received VALUES ('" + id + "') ON CONFLICT DO NOTHING RETURNING id) "
                + "UPDATE wallet SET paise = paise + " + paise + " FROM first_time WHERE bucket = " + bucketOf(to) + " AND wallet.id = " + to);
    }
    static long balance(Connection c, int bucket, long id) throws SQLException {
        return Long.parseLong(value(c, "SELECT paise FROM wallet WHERE bucket = " + bucket + " AND id = " + id));
    }

    /** One connection per server, and the chart decides which one to use. */
    static class Shards implements AutoCloseable {
        final Connection[] c = new Connection[SERVERS];
        Shards() throws SQLException { for (int s = 0; s < SERVERS; s++) { c[s] = open(s); c[s].setAutoCommit(false); } }

        /** Returns how often it had to look at the chart again. */
        int pay(UUID id, long wallet, long paise) throws Exception {
            for (int again = 0; ; again++) {
                Connection server = c[chart.get(bucketOf(wallet))];
                if (payOn(server, id, wallet, paise)) return again;
                Thread.sleep(5);                                                       // the bucket is moving: wait a moment, look again
            }
        }

        static boolean payOn(Connection server, UUID id, long wallet, long paise) throws SQLException {
            int bucket = bucketOf(wallet);
            boolean auto = server.getAutoCommit();
            server.setAutoCommit(false);
            try {
                if (value(server, "SELECT bucket FROM owned_bucket WHERE bucket = " + bucket + " FOR KEY SHARE") == null) {
                    server.rollback();
                    return false;                                                      // not mine (any more)
                }
                run(server, "UPDATE wallet SET paise = paise - " + paise + " WHERE bucket = " + bucket + " AND id = " + wallet);
                run(server, "INSERT INTO payment VALUES (" + bucket + ", '" + id + "', " + wallet + ", " + paise + ")");
                server.commit();
                return true;
            } finally { server.setAutoCommit(auto); }
        }
        public void close() throws SQLException { for (Connection x : c) x.close(); }
    }

    static Connection open(int server) throws SQLException {
        return DriverManager.getConnection("jdbc:postgresql://" + HOST + ":" + (5461 + server) + "/postgres?user=lab&password=lab");
    }
    static void run(Connection c, String sql) throws SQLException { try (Statement s = c.createStatement()) { s.execute(sql); } }
    static String value(Connection c, String sql) throws SQLException {
        try (Statement s = c.createStatement(); ResultSet r = s.executeQuery(sql)) { return r.next() ? r.getString(1) : null; }
    }
    static double at(List<Double> v, double p) { Collections.sort(v); return v.get((int) (v.size() * p)); }
    static void title(String s) { System.out.println("\n" + s); }
    static void check(boolean ok, String rule) { if (!ok) throw new AssertionError(rule); }
    static void control(String what) throws Exception {
        List<String> cmd = new ArrayList<>(List.of(CONTROL.split(" ")));
        cmd.add(what);
        Process p = new ProcessBuilder(cmd).redirectInput(ProcessBuilder.Redirect.from(new java.io.File("/dev/null")))
                .redirectOutput(ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.INHERIT).start();
        check(p.waitFor() == 0, "servers.sh " + what + " failed");
    }
}
