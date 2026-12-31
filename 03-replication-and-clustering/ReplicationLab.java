import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/**
 * Nine experiments on three real PostgreSQL servers (see lab.sh): what a copy costs, how stale it is,
 * what a failover loses, and how two primaries come to disagree.
 * It measures, and it fails when a rule from the post does not hold.
 */
public class ReplicationLab {
    static final String HOST = System.getenv().getOrDefault("LAB_HOST", "localhost");
    static final String CONTROL = System.getenv().getOrDefault("LAB_CONTROL",
            "docker compose exec -T ha bash /work/03-replication-and-clustering/lab.sh");
    static final double SAME_ZONE = 0, NEXT_ZONE = 1, FAR_CITY = 25;      // round trip in milliseconds

    public static void main(String[] a) throws Exception {
        try {
            commitLatency();
            hotWallet();
            readYourWrites();
            reportOnReplica();
            long lostInAll = 0;                       // one lucky run may lose nothing, three in a row will not
            for (int run = 1; run <= 3; run++) lostInAll += failover(run, false);
            check(lostInAll > 0, "expected the asynchronous copy to lose something");
            for (int run = 1; run <= 3; run++) failover(run, true);
            wrongStandby();
            splitBrain();
            standbyGone();
            twoPrimaries();
        } finally {
            lab("down");
        }
    }

    // ---------- 1. What does waiting for the copy add to one payment?
    static void commitLatency() throws Exception {
        title("1. One payment at a time, median commit in ms");
        lab("up");
        try (Connection c = open(1)) {
            createPayments(c);
            for (double rtt : new double[]{SAME_ZONE, NEXT_ZONE, FAR_CITY}) {
                distance("n2", rtt);
                distance("n3", rtt);
                for (String level : List.of("local", "remote_write", "on", "remote_apply"))
                    System.out.printf("round trip %4.0f ms  %-13s %7.2f%n", rtt, level, payMany(c, "FIRST 1 (n2)", level));
            }
            distance("n2", NEXT_ZONE);
            distance("n3", FAR_CITY);
            double both = payMany(c, "FIRST 2 (n2, n3)", "on"), any = payMany(c, "ANY 1 (n2, n3)", "on");
            System.out.printf("one near, one far: wait for both %.2f, wait for any one %.2f%n", both, any);
            check(any * 4 < both, "a quorum should follow the nearest copy, not the farthest");

            synchronous(c, "");
            long before = Long.parseLong(one(c, "SELECT pg_current_wal_lsn() - '0/0'::pg_lsn"));
            for (int i = 0; i < 20_000; i++) run(c, "INSERT INTO payment (wallet, paise) VALUES (1, 100)");   // one transaction each
            long after = Long.parseLong(one(c, "SELECT pg_current_wal_lsn() - '0/0'::pg_lsn"));
            System.out.printf("log sent to EACH copy per payment: %d bytes%n", (after - before) / 20_000);
        }
    }

    static double payMany(Connection c, String standbys, String level) throws SQLException {
        synchronous(c, standbys);
        run(c, "SET synchronous_commit = " + level);
        List<Double> ms = new ArrayList<>();
        for (int i = 0; i < 300; i++) {
            long t = System.nanoTime();
            run(c, "INSERT INTO payment (wallet, paise) VALUES (1, 100)");
            if (i >= 50) ms.add((System.nanoTime() - t) / 1e6);
        }
        run(c, "RESET synchronous_commit");
        return median(ms);
    }

    // ---------- 2. The row lock is held while the commit waits
    static void hotWallet() throws Exception {
        title("2. 16 customers pay for 5 seconds, payments per second");
        try (Connection c = open(1)) {
            run(c, "CREATE TABLE wallet (id int PRIMARY KEY, paise bigint NOT NULL)");
            run(c, "INSERT INTO wallet SELECT i, 100000000 FROM generate_series(1, 1000) i");
            double manyFar = 0, oneFar = 0;
            for (double rtt : new double[]{NEXT_ZONE, FAR_CITY}) {
                distance("n2", rtt);
                for (boolean wait : new boolean[]{false, true}) {
                    synchronous(c, wait ? "FIRST 1 (n2)" : "");
                    double many = paymentsPerSecond(1000), hot = paymentsPerSecond(1);
                    System.out.printf("round trip %2.0f ms, %-5s: 1,000 wallets %6.0f   one wallet %6.0f%n",
                            rtt, wait ? "sync" : "async", many, hot);
                    if (wait && rtt == FAR_CITY) { manyFar = many; oneFar = hot; }
                }
            }
            check(oneFar <= 1000 / FAR_CITY + 2, "one wallet cannot pay more often than once per round trip");
            check(manyFar > 5 * oneFar, "different wallets should not queue behind each other");
        }
    }

    static double paymentsPerSecond(int wallets) throws Exception {
        AtomicLong paid = new AtomicLong();
        long end = System.nanoTime() + 5_000_000_000L;
        inParallel(16, me -> {
            try (Connection c = open(1); PreparedStatement p = c.prepareStatement("UPDATE wallet SET paise = paise - 1 WHERE id = ?")) {
                while (System.nanoTime() < end) {
                    p.setInt(1, 1 + ThreadLocalRandom.current().nextInt(wallets));
                    paid.addAndGet(p.executeUpdate());
                }
            }
        });
        return paid.get() / 5.0;
    }

    // ---------- 3. Pay, then look at your own payment on the replica
    static void readYourWrites() throws Exception {
        title("3. Pay on the primary, read it at once on a replica, 500 times");
        lab("up");
        distance("n2", NEXT_ZONE);
        try (Connection primary = open(1); Connection replica = open(2)) {
            createPayments(primary);
            waitFor(replica, one(primary, "SELECT pg_current_wal_lsn()"), 5_000);
            int missing = 0, missingAfterWait = 0;
            List<Double> waited = new ArrayList<>();
            for (int i = 0; i < 500; i++) {
                String id = one(primary, "INSERT INTO payment (wallet, paise) VALUES (1, 100) RETURNING id");
                if (one(replica, "SELECT id FROM payment WHERE id = " + id) == null) missing++;
            }
            for (int i = 0; i < 500; i++) {
                String id = one(primary, "INSERT INTO payment (wallet, paise) VALUES (1, 100) RETURNING id");
                String position = one(primary, "SELECT pg_current_wal_lsn()");      // after the commit
                long t = System.nanoTime();
                boolean ready = waitFor(replica, position, 1_000);
                waited.add((System.nanoTime() - t) / 1e6);
                Connection source = ready ? replica : primary;                      // too late? ask the primary
                if (one(source, "SELECT id FROM payment WHERE id = " + id) == null) missingAfterWait++;
            }
            System.out.printf("my payment was missing: %d of 500%n", missing);
            System.out.printf("after waiting for its log position: %d of 500, median wait %.2f ms%n", missingAfterWait, median(waited));
            check(missing > 0, "expected at least one stale read");
            check(missingAfterWait == 0, "waiting for the position must give read-your-writes");
        }
    }

    /** True once the replica has replayed the log up to this position. PostgreSQL 19 has WAIT FOR LSN for this. */
    static boolean waitFor(Connection replica, String position, long timeoutMs) throws Exception {
        long end = System.nanoTime() + timeoutMs * 1_000_000;
        while (System.nanoTime() < end) {
            if (one(replica, "SELECT pg_last_wal_replay_lsn() >= '" + position + "'::pg_lsn").equals("t")) return true;
            Thread.sleep(1);
        }
        return false;
    }

    // ---------- 4. One long report on the replica, and everybody there reads old data
    static void reportOnReplica() throws Exception {
        title("4. An 8-second report on the replica");
        try (Connection primary = open(1); Connection report = open(2); Connection customer = open(2)) {
            report.setAutoCommit(false);
            report.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            one(report, "SELECT sum(paise) FROM payment");                          // the report has started
            run(primary, "DELETE FROM payment WHERE id <= 500");
            run(primary, "VACUUM payment");                                         // removes rows the report may still need
            String id = one(primary, "INSERT INTO payment (wallet, paise) VALUES (1, 100) RETURNING id");
            long t = System.nanoTime();
            Thread.sleep(5_500);
            // A commit that waits until the replica SHOWS the row now waits for the report as well.
            synchronous(primary, "FIRST 1 (n2)");
            Future<?> strict = background(() -> {
                try (Connection c = open(1)) {
                    run(c, "SET synchronous_commit = remote_apply");
                    run(c, "INSERT INTO payment (wallet, paise) VALUES (1, 100)");
                }
            });
            boolean blocked = false;
            try { strict.get(2, TimeUnit.SECONDS); } catch (TimeoutException e) { blocked = true; }
            System.out.println("a remote_apply payment is stuck behind the report: " + blocked);
            check(blocked, "remote_apply must wait for the replay, and the replay waits for the report");
            boolean hidden = one(customer, "SELECT id FROM payment WHERE id = " + id) == null;
            report.rollback();                                                      // the report ends
            while (one(customer, "SELECT id FROM payment WHERE id = " + id) == null) Thread.sleep(5);
            System.out.printf("new payment invisible to every reader of this replica for %.1f s%n", (System.nanoTime() - t) / 1e9);
            check(hidden, "the report should have stopped the replay");
            strict.get(10, TimeUnit.SECONDS);
        }
    }

    // ---------- 5. The primary dies while customers pay. How many confirmed payments are gone?
    static long failover(int run, boolean sync) throws Exception {
        if (run == 1) title("5. Failover while 8 customers pay, copy one far city away, " + (sync ? "synchronous" : "asynchronous"));
        lab("up");
        distance("n2", FAR_CITY);
        try (Connection c = open(1)) {
            createPayments(c);
            synchronous(c, sync ? "FIRST 1 (n2)" : "");
        }
        Set<Long> confirmed = ConcurrentHashMap.newKeySet();
        ExecutorService customers = payUntilItFails(1, confirmed);
        Thread.sleep(3_000);
        long crash = System.nanoTime();
        lab("crash", "n1");
        lab("promote", "n2");
        Connection c = null;
        while (c == null) try { c = DriverManager.getConnection(bothServers()); run(c, "INSERT INTO payment (wallet, paise) VALUES (0, 0)"); }
            catch (SQLException notYet) { c = null; Thread.sleep(20); }
        double seconds = (System.nanoTime() - crash) / 1e9;
        customers.shutdownNow();
        customers.awaitTermination(5, TimeUnit.SECONDS);
        long lost = missingOn(c, confirmed);
        c.close();
        System.out.printf("run %d: %,d payments confirmed, %d of them lost, new primary took its first write after %.1f s%n",
                run, confirmed.size(), lost, seconds);
        if (sync) check(lost == 0, "a confirmed synchronous payment must survive");
        return lost;
    }

    // ---------- 5b. "Any one of two" confirmed every payment. Which standby is safe to promote?
    static void wrongStandby() throws Exception {
        title("5b. Any one of two standbys confirms. The primary dies. Promote which one?");
        lab("up");
        distance("n2", NEXT_ZONE);
        distance("n3", FAR_CITY);
        try (Connection c = open(1)) {
            createPayments(c);
            synchronous(c, "ANY 1 (n2, n3)");
        }
        Set<Long> confirmed = ConcurrentHashMap.newKeySet();
        ExecutorService customers = payUntilItFails(1, confirmed);
        Thread.sleep(3_000);
        lab("crash", "n1");
        customers.shutdownNow();
        customers.awaitTermination(5, TimeUnit.SECONDS);
        Thread.sleep(500);                                                          // both apply what they received
        try (Connection near = open(2); Connection far = open(3)) {
            String ahead = one(near, "SELECT pg_last_wal_receive_lsn() - '" + one(far, "SELECT pg_last_wal_receive_lsn()") + "'::pg_lsn");
            long lostNear = missingOn(near, confirmed), lostFar = missingOn(far, confirmed);
            System.out.printf("%,d confirmed; near standby misses %d, far standby misses %d; near is %s bytes ahead%n",
                    confirmed.size(), lostNear, lostFar, ahead);
            check(lostNear == 0 && lostFar > 0, "only the most advanced standby is safe to promote");
        }
    }

    // ---------- 6. The old primary was not dead
    static void splitBrain() throws Exception {
        title("6. Split brain: the standby is promoted, but the old primary still works");
        lab("up");
        try (Connection old = open(1); Connection fresh = open(2)) {
            createPayments(old);
            waitFor(fresh, one(old, "SELECT pg_current_wal_lsn()"), 5_000);
            lab("promote", "n2");
            for (int i = 0; i < 100; i++) run(old, "INSERT INTO payment (wallet, paise) VALUES (1, 1000)");
            for (int i = 0; i < 100; i++) run(fresh, "INSERT INTO payment (wallet, paise) VALUES (2, 7000)");
            String sql = "SELECT string_agg(id || ':' || wallet, ',' ORDER BY id) FROM payment";
            Set<String> a = new HashSet<>(List.of(one(old, sql).split(","))), b = new HashSet<>(List.of(one(fresh, sql).split(",")));
            long sameNumber = a.stream().filter(x -> b.contains(x.replace(":1", ":2"))).count();
            System.out.printf("both sides confirmed 100 payments; %d payment numbers now mean two different payments%n", sameNumber);
            check(sameNumber > 0, "expected the same id on both sides");

            // The fence: an old primary that must wait for its standby can no longer confirm anything.
            synchronous(old, "FIRST 1 (n2)");
            try (Statement s = old.createStatement()) {
                s.setQueryTimeout(2);
                s.execute("INSERT INTO payment (wallet, paise) VALUES (3, 5000)");
                boolean warned = s.getWarnings() != null;
                System.out.println("isolated old primary, synchronous: " + (warned ? "WARNING " + s.getWarnings().getMessage() : "confirmed"));
                check(warned, "an isolated synchronous primary must not confirm quietly");
            } catch (SQLException cancelled) {
                System.out.println("isolated old primary, synchronous: no confirmation, " + cancelled.getMessage());
            }
            System.out.println("the payment is on the old primary anyway: "
                    + one(old, "SELECT count(*) FROM payment WHERE wallet = 3").equals("1"));
        }
        lab("stop", "n3");
        lab("crash", "n1");
        lab("rejoin");
        try (Connection old = open(1)) {
            System.out.println("after pg_rewind, payments of the old side still there: "
                    + one(old, "SELECT count(*) FROM payment WHERE wallet IN (1, 3)"));
        }
    }

    // ---------- 7. A copy disappears
    static void standbyGone() throws Exception {
        title("7. A standby disappears");
        lab("up");
        try (Connection c = open(1); Connection watcher = open(1)) {
            createPayments(c);
            synchronous(c, "FIRST 1 (n2)");
            lab("stop", "n2");
            Future<?> payment = background(() -> run(c, "INSERT INTO payment (wallet, paise) VALUES (1, 100)"));
            boolean stuck = false;
            try { payment.get(3, TimeUnit.SECONDS); } catch (TimeoutException e) { stuck = true; }
            System.out.println("waiting for n2 only: payment still waiting after 3 s: " + stuck);
            check(stuck, "one named standby must block the commit when it is gone");
            synchronous(watcher, "ANY 1 (n2, n3)");
            payment.get(10, TimeUnit.SECONDS);
            System.out.println("waiting for any one of n2 and n3: payment confirmed");

            // n2 is still away. Its slot makes the primary keep every byte of log for it.
            synchronous(watcher, "");
            run(watcher, "INSERT INTO payment (wallet, paise) SELECT i, 100 FROM generate_series(1, 3000000) i");
            run(watcher, "CHECKPOINT");
            System.out.println("log kept for the absent n2 after 3 million payments: " + one(watcher,
                    "SELECT pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) FROM pg_replication_slots WHERE slot_name = 'n2'"));
        }
    }

    // ---------- 8. Two primaries that copy each other
    static void twoPrimaries() throws Exception {
        title("8. Two primaries, the same wallet edited on both at the same moment, 200 times");
        lab("up");
        try (Connection c = open(1)) { run(c, "CREATE DATABASE delhi"); }
        try (Connection mumbai = open(1); Connection delhi = open(1, "delhi")) {
            for (Connection c : List.of(mumbai, delhi)) {
                run(c, "CREATE TABLE wallet (id int PRIMARY KEY, paise bigint NOT NULL)");
                run(c, "INSERT INTO wallet SELECT i, 100000 FROM generate_series(1, 200) i");
                run(c, "CREATE PUBLICATION changes FOR TABLE wallet");
            }
            run(mumbai, "SELECT pg_create_logical_replication_slot('to_delhi', 'pgoutput')");
            run(delhi, "SELECT pg_create_logical_replication_slot('to_mumbai', 'pgoutput')");
            String how = " WITH (create_slot = false, copy_data = false, origin = none, slot_name = ";
            run(delhi, "CREATE SUBSCRIPTION from_mumbai CONNECTION 'host=127.0.0.1 port=5441 dbname=lab user=lab password=lab' PUBLICATION changes" + how + "to_delhi)");
            run(mumbai, "CREATE SUBSCRIPTION from_delhi CONNECTION 'host=127.0.0.1 port=5441 dbname=delhi user=lab password=lab' PUBLICATION changes" + how + "to_mumbai)");
            run(mumbai, "UPDATE wallet SET paise = 99999 WHERE id = 200");              // wait until both links work
            while (!"99999".equals(one(delhi, "SELECT paise FROM wallet WHERE id = 200"))) Thread.sleep(20);
            run(delhi, "UPDATE wallet SET paise = 99998 WHERE id = 200");
            while (!"99998".equals(one(mumbai, "SELECT paise FROM wallet WHERE id = 200"))) Thread.sleep(20);

            CyclicBarrier together = new CyclicBarrier(2);
            inParallel(2, me -> {
                for (int i = 1; i <= 199; i++) {
                    together.await();
                    if (me == 0) run(mumbai, "UPDATE wallet SET paise = paise - 1000 WHERE id = " + i);
                    else run(delhi, "UPDATE wallet SET paise = paise - 7000 WHERE id = " + i);
                }
            });
            Thread.sleep(2_000);                                                       // everything has been exchanged
            String sql = "SELECT string_agg(paise::text, ',' ORDER BY id) FROM wallet WHERE id < 200";
            String[] m = one(mumbai, sql).split(","), d = one(delhi, sql).split(",");
            int different = 0, lost = 0;
            for (int i = 0; i < m.length; i++) {
                if (!m[i].equals(d[i])) different++;
                if (!m[i].equals("92000") || !d[i].equals("92000")) lost++;            // 100000 - 1000 - 7000
            }
            System.out.printf("wallets with a wrong balance somewhere: %d of 199; wallets where the two sites disagree for good: %d%n", lost, different);
            check(different > 0, "expected the two primaries to disagree");
            run(mumbai, "ALTER SUBSCRIPTION from_delhi DISABLE");
            run(delhi, "ALTER SUBSCRIPTION from_mumbai DISABLE");
        }
    }

    // ---------- helpers
    interface Work { void run(int me) throws Exception; }
    interface Task { void run() throws Exception; }

    static void createPayments(Connection c) throws SQLException {
        run(c, "CREATE TABLE payment (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, wallet int NOT NULL, paise bigint NOT NULL)");
    }

    /** Eight customers who remember every payment the bank confirmed to them. */
    static ExecutorService payUntilItFails(int node, Set<Long> confirmed) {
        ExecutorService pool = Executors.newFixedThreadPool(8);
        for (int i = 0; i < 8; i++) pool.submit(() -> {
            try (Connection c = open(node)) {
                while (true) confirmed.add(Long.parseLong(one(c, "INSERT INTO payment (wallet, paise) VALUES (1, 100) RETURNING id")));
            } catch (SQLException bankIsDown) { return; }
        });
        return pool;
    }

    static long missingOn(Connection c, Set<Long> confirmed) throws SQLException {
        try (PreparedStatement p = c.prepareStatement("SELECT count(*) FROM unnest(?) x WHERE NOT EXISTS (SELECT 1 FROM payment WHERE id = x)")) {
            p.setArray(1, c.createArrayOf("bigint", confirmed.toArray()));
            ResultSet r = p.executeQuery();
            r.next();
            return r.getLong(1);
        }
    }

    static void synchronous(Connection c, String standbys) throws SQLException {
        run(c, "ALTER SYSTEM SET synchronous_standby_names = '" + standbys + "'");
        run(c, "SELECT pg_reload_conf()");
        try { Thread.sleep(500); } catch (InterruptedException e) { throw new SQLException(e); }
    }

    static void distance(String node, double roundTripMs) throws Exception {
        lab("delay", node, String.valueOf(roundTripMs / 2));
        Thread.sleep(300);
    }

    static void inParallel(int threads, Work w) throws Exception {
        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            List<Future<?>> all = new ArrayList<>();
            for (int i = 0; i < threads; i++) { int me = i; all.add(pool.submit(() -> { w.run(me); return null; })); }
            for (Future<?> f : all) f.get();
        }
    }

    static Future<?> background(Task t) {
        FutureTask<Void> f = new FutureTask<>(() -> { t.run(); return null; });
        Thread.ofPlatform().daemon().start(f);
        return f;
    }

    static Connection open(int node) throws SQLException { return open(node, "lab"); }
    static Connection open(int node, String db) throws SQLException {
        return DriverManager.getConnection("jdbc:postgresql://" + HOST + ":" + (5440 + node) + "/" + db + "?user=lab&password=lab&connectTimeout=5");
    }

    /** The driver tries both servers and keeps the one that accepts writes, so no address changes after a failover. */
    static String bothServers() {
        return "jdbc:postgresql://" + HOST + ":5441," + HOST + ":5442/lab"
                + "?targetServerType=primary&connectTimeout=5&user=lab&password=lab";
    }

    static void run(Connection c, String sql) throws SQLException { try (Statement s = c.createStatement()) { s.execute(sql); } }
    static String one(Connection c, String sql) throws SQLException {
        try (Statement s = c.createStatement(); ResultSet r = s.executeQuery(sql)) { return r.next() ? r.getString(1) : null; }
    }

    static void lab(String... args) throws Exception {
        List<String> cmd = new ArrayList<>(List.of(CONTROL.split(" ")));
        cmd.addAll(List.of(args));
        Process p = new ProcessBuilder(cmd).redirectInput(ProcessBuilder.Redirect.from(new java.io.File("/dev/null")))
                .redirectOutput(ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.INHERIT).start();
        check(p.waitFor() == 0, "lab.sh " + String.join(" ", args) + " failed");
    }

    static double median(List<Double> v) { Collections.sort(v); return v.get(v.size() / 2); }
    static void title(String s) { System.out.println("\n" + s); }
    static void check(boolean ok, String rule) { if (!ok) throw new AssertionError(rule); }
}
