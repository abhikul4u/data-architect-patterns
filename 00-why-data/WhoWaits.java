import java.sql.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/** Runs a schema change while a reader keeps asking for one payment, and reports the reader's longest wait. */
public class WhoWaits {
    static final String URL = System.getenv().getOrDefault("DB_URL",
            "jdbc:postgresql://localhost:5432/lab?user=lab&password=lab");

    static void run(String label, String ddl) throws Exception {
        AtomicBoolean stop = new AtomicBoolean();
        AtomicLong worst = new AtomicLong();
        CountDownLatch warm = new CountDownLatch(200);
        Thread reader = Thread.ofPlatform().start(() -> {
            try (Connection c = DriverManager.getConnection(URL);
                 PreparedStatement q = c.prepareStatement("SELECT paise FROM payments WHERE id = ?")) {
                for (int i = 1; !stop.get(); i++) {
                    boolean counted = warm.getCount() == 0;
                    long t = System.nanoTime();
                    q.setLong(1, 1 + i % 1_000_000);
                    q.executeQuery().close();
                    if (counted) worst.accumulateAndGet(System.nanoTime() - t, Math::max);
                    warm.countDown();
                }
            } catch (SQLException e) { throw new IllegalStateException(e); }
        });
        warm.await();
        try (Connection c = DriverManager.getConnection(URL); Statement s = c.createStatement()) {
            long t = System.nanoTime();
            s.execute(ddl);
            System.out.printf("%-34s change took %6d ms", label, (System.nanoTime() - t) / 1_000_000);
        }
        stop.set(true);
        reader.join();
        System.out.printf(", longest read %6d ms%n", worst.get() / 1_000_000);
    }

    /** A harmless ALTER queues behind one long transaction, and every later reader queues behind the ALTER. */
    static long queueTrap(String lockTimeout) throws Exception {
        try (Connection slow = DriverManager.getConnection(URL); Connection ddl = DriverManager.getConnection(URL);
             Connection reader = DriverManager.getConnection(URL); ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            slow.setAutoCommit(false);
            slow.createStatement().executeQuery("SELECT 1 FROM payments LIMIT 1").close();   // a report left open
            Future<String> alter = pool.submit(() -> {
                try (Statement s = ddl.createStatement()) {
                    s.execute("SET lock_timeout = '" + lockTimeout + "'");
                    s.execute("ALTER TABLE payments ADD COLUMN IF NOT EXISTS note text");
                    return "done";
                } catch (SQLException e) { return "gave up (" + e.getSQLState() + ")"; }
            });
            boolean queued = false;                          // a slow machine needs longer, so ask instead of guessing
            while (!queued && !alter.isDone()) {
                try (Statement s = slow.createStatement(); ResultSet r = s.executeQuery(
                        "SELECT count(*) > 0 FROM pg_locks WHERE relation = 'payments'::regclass AND NOT granted")) {
                    r.next();
                    queued = r.getBoolean(1);
                }
                Thread.sleep(5);
            }
            Future<Long> read = pool.submit(() -> {
                long t = System.nanoTime();
                try (Statement s = reader.createStatement()) { s.executeQuery("SELECT paise FROM payments WHERE id = 7").close(); }
                return (System.nanoTime() - t) / 1_000_000;
            });
            Thread.sleep(3_000);
            slow.commit();                                                                  // the report ends
            System.out.printf("lock_timeout=%-6s ALTER %s, innocent read waited %d ms%n", lockTimeout, alter.get(), read.get());
            return read.get();
        }
    }

    static void exec(String sql) throws SQLException {
        try (Connection c = DriverManager.getConnection(URL); Statement s = c.createStatement()) { s.execute(sql); }
    }

    public static void main(String[] a) throws Exception {
        exec("ALTER TABLE payments DROP COLUMN IF EXISTS note, DROP COLUMN IF EXISTS source");
        run("add column with constant default", "ALTER TABLE payments ADD COLUMN source text NOT NULL DEFAULT 'app'");
        exec("DROP INDEX IF EXISTS by_merchant_2");
        run("create index concurrently", "CREATE INDEX CONCURRENTLY by_merchant_2 ON payments (merchant_id)");
        exec("DROP INDEX IF EXISTS by_merchant_2; ALTER TABLE payments ALTER COLUMN id TYPE integer");
        run("integer key to bigint", "ALTER TABLE payments ALTER COLUMN id TYPE bigint");
        long trapped = queueTrap("0");
        exec("ALTER TABLE payments DROP COLUMN IF EXISTS note");
        long protectedRead = queueTrap("200ms");
        if (protectedRead >= 1_000 || trapped < 2_000) {
            throw new AssertionError("a lock timeout must keep the read short: " + trapped + " ms versus " + protectedRead + " ms");
        }
    }
}
