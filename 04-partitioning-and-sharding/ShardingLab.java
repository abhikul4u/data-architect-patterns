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
    static final int SERVERS = 4, BUCKETS = 64, SPARE = 8, WALLETS = 64_000, MOVING = 7, GIANT = 9;
    static final long START = 10_000_000;

    /** The seating chart: which server owns which bucket. In production it lives in a small, replicated store. */
    static final AtomicIntegerArray chart = new AtomicIntegerArray(BUCKETS + SPARE);
    /** The short list of exceptions: customers with a bucket of their own, because they are large or because they pay for it. */
    static final Map<Long, Integer> ownBucket = new ConcurrentHashMap<>();

    public static void main(String[] a) throws Exception {
        control("up");
        try {
            createShards();
            askOneOrAll();
            priceOfTheDoor();
            moveBucketWhilePaying();
            outdatedChart();
            crashedTransfer();
            giantGetsItsOwnRoom();
        } finally { control("down"); }
    }

    /** Everyone follows the formula, except the few on the list. */
    static int bucketOf(long wallet) { return ownBucket.getOrDefault(wallet, (int) (wallet % BUCKETS)); }     // wallet numbers here are already even

    static void createShards() throws Exception {
        for (int s = 0; s < SERVERS; s++) try (Connection c = open(s)) {
            run(c, "CREATE TABLE owned_bucket (bucket int PRIMARY KEY)");
            run(c, "CREATE TABLE wallet  (bucket int, id bigint, phone text NOT NULL, paise bigint NOT NULL CHECK (paise >= 0), PRIMARY KEY (bucket, id))");
            run(c, "CREATE TABLE payment (bucket int, id uuid, wallet bigint NOT NULL, paise bigint NOT NULL, PRIMARY KEY (bucket, id))");
            // Notes about money between servers carry the bucket too, so that they move together with their customer.
            run(c, "CREATE TABLE outgoing (bucket int, id uuid, wallet bigint NOT NULL, to_wallet bigint NOT NULL, paise bigint NOT NULL, delivered boolean NOT NULL DEFAULT false, PRIMARY KEY (bucket, id))");
            run(c, "CREATE TABLE received (bucket int, id uuid, wallet bigint NOT NULL, paise bigint NOT NULL, PRIMARY KEY (bucket, id))");
            run(c, "INSERT INTO owned_bucket SELECT b FROM generate_series(0, " + (BUCKETS - 1) + ") b WHERE b % " + SERVERS + " = " + s);
            run(c, "INSERT INTO wallet SELECT w % " + BUCKETS + ", w, '9' || lpad(w::text, 9, '0'), " + START + " FROM generate_series(1, " + WALLETS + ") w WHERE (w % " + BUCKETS + ") % " + SERVERS + " = " + s);
            run(c, "CREATE INDEX ON wallet (phone)");
            if (s == MOVING % SERVERS)                                          // give the moving bucket a history
                run(c, "INSERT INTO payment SELECT " + MOVING + ", gen_random_uuid(), 7, 0 FROM generate_series(1, 500000)");
            if (s == GIANT % SERVERS)
                run(c, "INSERT INTO payment SELECT " + GIANT + ", gen_random_uuid(), " + GIANT + ", 0 FROM generate_series(1, 300000)");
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

    // ---------- 1b. What does the check at the door cost?
    static void priceOfTheDoor() throws Exception {
        title("1b. 8 customers of one bucket pay without a break for 4 seconds. After 1 second a mover wants the bucket");
        Map<String, String> movers = Map.of("row lock (FOR KEY SHARE)", "DELETE FROM owned_bucket WHERE bucket = 3", "advisory lock", "SELECT pg_advisory_xact_lock(3)");
        Map<String, String> doors = new LinkedHashMap<>();
        doors.put("no check", "SELECT 1");
        doors.put("row lock (FOR KEY SHARE)", "SELECT bucket FROM owned_bucket WHERE bucket = 3 FOR KEY SHARE");
        doors.put("advisory lock", "SELECT pg_advisory_xact_lock_shared(3); SELECT bucket FROM owned_bucket WHERE bucket = 3");
        for (int round = 0; round < 3; round++) for (var door : doors.entrySet()) {
            AtomicLong paid = new AtomicLong();
            AtomicReference<String> waited = new AtomicReference<>("");
            long end = System.nanoTime() + 4_000_000_000L;
            try (ExecutorService pool = Executors.newFixedThreadPool(8)) {
                for (int i = 0; i < 8; i++) pool.submit(() -> {
                    try (Connection c = open(3)) {
                        c.setAutoCommit(false);
                        while (System.nanoTime() < end) {
                            run(c, door.getValue());
                            long w = 3 + BUCKETS * ThreadLocalRandom.current().nextLong(900);
                            run(c, "UPDATE wallet SET paise = paise + 0 WHERE bucket = 3 AND id = " + w);
                            run(c, "INSERT INTO payment VALUES (3, gen_random_uuid(), " + w + ", 0)");
                            c.commit();
                            paid.incrementAndGet();
                        }
                    }
                    return null;
                });
                if (movers.containsKey(door.getKey())) try (Connection c = open(3)) {
                    c.setAutoCommit(false);
                    Thread.sleep(1_000);
                    long t = System.nanoTime();
                    run(c, movers.get(door.getKey()));
                    double ms = (System.nanoTime() - t) / 1e6;
                    waited.set(String.format(", the mover waited %.0f ms%s", ms, ms > 2_900 ? " (until the customers stopped)" : ""));
                    if (door.getKey().startsWith("advisory")) check(ms < 1_000, "a mover must get its turn");
                    c.rollback();
                }
            }
            System.out.printf("round %d  %-26s %6d payments a second%s%n", round + 1, door.getKey(), paid.get() / 4, waited.get());
        }
    }

    /** Every payment that a customer was told about. */
    static final Map<UUID, Long> allPayments = new ConcurrentHashMap<>();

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
        UUID note = UUID.randomUUID();                                                 // Rs 500 for a customer of the moving bucket
        long lucky = MOVING + BUCKETS;
        sendMoney(chart, note, 1, lucky, 50_000);
        check(receiveMoney(chart, note, lucky, 50_000), "the first delivery must count");
        long pause = moveBucket(MOVING, to);
        Thread.sleep(2_000);
        stop.set(true);
        customers.shutdown();
        customers.awaitTermination(10, TimeUnit.SECONDS);
        cleanUp(MOVING, from, to);
        System.out.println("the same note delivered again, now to the new server: counted = " + receiveMoney(chart, note, lucky, 50_000));
        try (Connection c = open(chart.get(1))) { run(c, "UPDATE outgoing SET delivered = true WHERE bucket = 1 AND id = '" + note + "'"); }
        if (error.get() != null) throw new AssertionError("a customer saw an error", error.get());
        System.out.printf("bucket closed for %.0f ms; slowest payment %.0f ms (before the move %.0f ms); %d attempts sent again%n",
                pause / 1e6, slowest.get() / 1e6, slowestBefore.get() / 1e6, retried.get());
        allPayments.putAll(confirmed);
        checkBooks(allPayments);
        check(slowest.get() < 3_000_000_000L, "nobody may wait longer than 3 seconds");
    }

    /** Copy a bucket to another server, follow its changes, close, switch, open. Returns how long it was closed, in nanoseconds. */
    static long moveBucket(int bucket, int to) throws Exception {
        int from = chart.get(bucket);
        long t0 = System.nanoTime();
        try (Connection old = open(from); Connection fresh = open(to)) {
            // Copy, then keep following. Customers notice nothing.
            String only = " WHERE (bucket = " + bucket + ")";
            run(old, "CREATE PUBLICATION move FOR TABLE wallet" + only + ", payment" + only + ", outgoing" + only + ", received" + only);
            run(fresh, "CREATE SUBSCRIPTION move CONNECTION 'host=127.0.0.1 port=" + (5461 + from) + " dbname=postgres user=lab password=lab' PUBLICATION move");
            while (!value(fresh, "SELECT count(*) FROM pg_subscription_rel WHERE srsubstate <> 'r'").equals("0")) Thread.sleep(50);
            waitUntilCopied(old);
            System.out.printf("copied after %.1f s%n", (System.nanoTime() - t0) / 1e9);

            // The switch: the old server gives the bucket up, the last changes arrive, the new server takes it.
            long s = System.nanoTime();
            run(old, "BEGIN; SELECT pg_advisory_xact_lock(" + bucket + "); DELETE FROM owned_bucket WHERE bucket = " + bucket + "; COMMIT");   // waits for payments in progress
            // If the mover died here, nobody would own the bucket: payments wait, and nothing is wrong. It can simply be resumed.
            waitUntilCopied(old);
            run(fresh, "INSERT INTO owned_bucket VALUES (" + bucket + ")");
            chart.set(bucket, to);
            return System.nanoTime() - s;
        }
    }

    /** Only when the new server has proven itself is the old copy removed. */
    static void cleanUp(int bucket, int from, int to) throws Exception {
        try (Connection old = open(from); Connection fresh = open(to)) {
            run(fresh, "DROP SUBSCRIPTION move");
            run(old, "DROP PUBLICATION move");
            for (String table : List.of("payment", "wallet", "outgoing", "received")) run(old, "DELETE FROM " + table + " WHERE bucket = " + bucket);
        }
    }

    static void waitUntilCopied(Connection old) throws Exception {
        String end = value(old, "SELECT pg_current_wal_lsn()");
        while (!"t".equals(value(old, "SELECT replay_lsn >= '" + end + "'::pg_lsn FROM pg_stat_replication WHERE application_name = 'move'"))) Thread.sleep(2);
    }

    /** Every confirmed payment exists exactly once, and every balance equals its start minus its payments. */
    static void checkBooks(Map<UUID, Long> confirmed) throws Exception {
        Set<UUID> found = new HashSet<>();
        long rows = 0, wrong = 0;
        for (int s = 0; s < SERVERS; s++) try (Connection c = open(s); Statement st = c.createStatement()) {
            ResultSet r = st.executeQuery("SELECT id FROM payment WHERE paise > 0");
            while (r.next()) { found.add(r.getObject(1, UUID.class)); rows++; }
            wrong += Long.parseLong(value(c, "SELECT count(*) FROM wallet w WHERE paise <> " + START
                    + " - (SELECT coalesce(sum(paise), 0) FROM payment p WHERE p.bucket = w.bucket AND p.wallet = w.id)"
                    + " - (SELECT coalesce(sum(paise), 0) FROM outgoing o WHERE o.bucket = w.bucket AND o.wallet = w.id)"
                    + " + (SELECT coalesce(sum(paise), 0) FROM received i WHERE i.bucket = w.bucket AND i.wallet = w.id)"));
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
            boolean accepted = Shards.payOn(c, UUID.randomUUID(), MOVING, w, 100);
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

            run(a, "UPDATE wallet SET paise = " + START + " - (SELECT coalesce(sum(paise), 0) FROM payment p WHERE p.bucket = wallet.bucket AND p.wallet = wallet.id)"
                    + " - (SELECT coalesce(sum(paise), 0) FROM outgoing o WHERE o.bucket = wallet.bucket AND o.wallet = wallet.id) WHERE bucket = 1 AND id IN (1, 65)");
            run(r, "UPDATE wallet SET paise = " + START + " - (SELECT coalesce(sum(paise), 0) FROM payment p WHERE p.bucket = 2 AND p.wallet = 2) WHERE bucket = 2 AND id = 2");
            // (the timing loop above moved money without notes, so the two lines before put the three balances right again)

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
            long before = balance(a, 1, asha), ravisBefore = balance(r, 2, ravi);
            UUID id = UUID.randomUUID();
            sendMoney(chart, id, asha, ravi, 50_000);
            // ... the service dies here. The note survives, and a worker delivers it, even twice.
            System.out.printf("note saved: Asha %+d, Ravi %+d, on the way %s%n", balance(a, 1, asha) - before, balance(r, 2, ravi) - ravisBefore,
                    value(a, "SELECT sum(paise) FROM outgoing WHERE NOT delivered"));
            receiveMoney(chart, id, ravi, 50_000);
            receiveMoney(chart, id, ravi, 50_000);                                      // the worker crashed and repeats
            run(a, "UPDATE outgoing SET delivered = true WHERE bucket = 1 AND id = '" + id + "'");
            System.out.printf("delivered twice, counted once: Asha %+d, Ravi %+d%n", balance(a, 1, asha) - before, balance(r, 2, ravi) - ravisBefore);
            check(balance(a, 1, asha) - before == -50_000 && balance(r, 2, ravi) - ravisBefore == 50_000, "no paisa may appear or vanish");
        }
    }

    // ---------- 5. One customer has become a giant: give it a bucket of its own, then a server of its own
    static void giantGetsItsOwnRoom() throws Exception {
        title("5. Customer " + GIANT + " makes half of all payments. First its own bucket, then another server");
        int own = BUCKETS, here = chart.get(GIANT), there = (here + 2) % SERVERS;
        Map<UUID, Long> confirmed = new ConcurrentHashMap<>();
        AtomicBoolean stop = new AtomicBoolean();
        AtomicLong slowest = new AtomicLong();
        AtomicReference<Throwable> error = new AtomicReference<>();
        ExecutorService customers = Executors.newFixedThreadPool(8);
        for (int i = 0; i < 8; i++) {
            boolean giant = i % 2 == 0;
            customers.submit(() -> {
                try (Shards s = new Shards()) {
                    while (!stop.get()) {
                        long w = giant ? GIANT : 1 + ThreadLocalRandom.current().nextLong(WALLETS), t = System.nanoTime();
                        UUID id = UUID.randomUUID();
                        s.pay(id, w, 100);
                        slowest.accumulateAndGet(System.nanoTime() - t, Math::max);
                        confirmed.put(id, w);
                    }
                } catch (Throwable e) { error.compareAndSet(null, e); }
            });
        }
        Thread.sleep(2_000);
        slowest.set(0);
        chart.set(own, here);
        try (Connection c = open(here)) {
            // The balance changes its bucket in one short transaction. From here on, new payments use the new bucket.
            long t = System.nanoTime();
            run(c, "BEGIN; INSERT INTO owned_bucket VALUES (" + own + ");"
                    + "UPDATE wallet   SET bucket = " + own + " WHERE bucket = " + GIANT + " AND id = " + GIANT + ";"
                    + "UPDATE received SET bucket = " + own + " WHERE bucket = " + GIANT + " AND wallet = " + GIANT + ";"
                    + "UPDATE outgoing SET bucket = " + own + " WHERE bucket = " + GIANT + " AND wallet = " + GIANT + "; COMMIT");
            ownBucket.put((long) GIANT, own);
            System.out.printf("own bucket after %.0f ms%n", (System.nanoTime() - t) / 1e6);
            // A service with the old list still asks for bucket 9. This server does own bucket 9, but the giant isn't in it any more.
            check(!Shards.payOn(c, UUID.randomUUID(), GIANT, GIANT, 100), "the old address must be refused");
            // The old payments follow in small steps. Until the last one, a statement reads both buckets.
            t = System.nanoTime();
            int steps = 0;
            try (Statement s = c.createStatement()) {
                while (s.executeUpdate("WITH old AS (DELETE FROM payment WHERE ctid = ANY (ARRAY(SELECT ctid FROM payment WHERE bucket = " + GIANT + " AND wallet = " + GIANT + " LIMIT 10000)) RETURNING *) "
                        + "INSERT INTO payment SELECT " + own + ", id, wallet, paise FROM old") > 0) steps++;
            }
            System.out.printf("old payments followed in %d steps, %.1f s%n", steps, (System.nanoTime() - t) / 1e9);
        }
        long pause = moveBucket(own, there);                                            // an ordinary bucket move from here on
        Thread.sleep(1_000);
        stop.set(true);
        customers.shutdown();
        customers.awaitTermination(10, TimeUnit.SECONDS);
        cleanUp(own, here, there);
        if (error.get() != null) throw new AssertionError("a customer saw an error", error.get());
        System.out.printf("bucket closed for %.0f ms; slowest payment %.0f ms%n", pause / 1e6, slowest.get() / 1e6);
        allPayments.putAll(confirmed);
        checkBooks(allPayments);
        check(slowest.get() < 3_000_000_000L, "nobody may wait longer than 3 seconds");
    }

    /** On the sender's server: take the money and write the note, together or not at all. */
    static void sendMoney(AtomicIntegerArray map, UUID id, long from, long to, long paise) throws SQLException {
        int bucket = bucketOf(from);
        try (Connection c = open(map.get(bucket)); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            if (!owns(c, bucket) || s.executeUpdate("UPDATE wallet SET paise = paise - " + paise + " WHERE bucket = " + bucket + " AND id = " + from) != 1)
                throw new SQLException("not here: look at the chart again");
            run(c, "INSERT INTO outgoing (bucket, id, wallet, to_wallet, paise) VALUES (" + bucket + ", '" + id + "', " + from + ", " + to + ", " + paise + ")");
            c.commit();
        }
    }

    /** On the receiver's server: true if the note was new. A repeat changes nothing, even after the bucket has moved. */
    static boolean receiveMoney(AtomicIntegerArray map, UUID id, long to, long paise) throws SQLException {
        int bucket = bucketOf(to);
        try (Connection c = open(map.get(bucket)); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            if (!owns(c, bucket)) throw new SQLException("not here: look at the chart again");
            boolean isNew = s.executeUpdate("INSERT INTO received VALUES (" + bucket + ", '" + id + "', " + to + ", " + paise + ") ON CONFLICT DO NOTHING") == 1;
            if (isNew && s.executeUpdate("UPDATE wallet SET paise = paise + " + paise + " WHERE bucket = " + bucket + " AND id = " + to) != 1)
                throw new SQLException("no such wallet: nothing is committed, the note stays open");
            c.commit();
            return isNew;
        }
    }

    /**
     * Is this bucket served here? The shared lock lasts until commit, so the bucket can't leave in the middle of a payment.
     * Two statements on purpose: the second one must look again after the wait. An advisory lock, because it queues fairly (see 1b).
     */
    static boolean owns(Connection server, int bucket) throws SQLException {
        run(server, "SELECT pg_advisory_xact_lock_shared(" + bucket + ")");
        return value(server, "SELECT bucket FROM owned_bucket WHERE bucket = " + bucket) != null;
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
            for (int again = 0; again < 1_000; again++) {
                int bucket = bucketOf(wallet);
                if (payOn(c[chart.get(bucket)], id, bucket, wallet, paise)) return again;
                Thread.sleep(5);                                                       // the bucket is moving: wait a moment, look again
            }
            throw new SQLException("nobody owns this bucket: wake somebody up");
        }

        static boolean payOn(Connection server, UUID id, int bucket, long wallet, long paise) throws SQLException {
            boolean auto = server.getAutoCommit();
            server.setAutoCommit(false);
            try (Statement s = server.createStatement()) {
                if (!owns(server, bucket)) {
                    server.rollback();
                    return false;                                                      // not mine (any more)
                }
                if (s.executeUpdate("UPDATE wallet SET paise = paise - " + paise + " WHERE bucket = " + bucket + " AND id = " + wallet) != 1) {
                    server.rollback();
                    return false;                                                      // the bucket is here, but this customer has left it
                }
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
