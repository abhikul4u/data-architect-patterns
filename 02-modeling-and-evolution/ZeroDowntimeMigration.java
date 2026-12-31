import java.sql.*;
import java.util.concurrent.atomic.*;

/**
 * Changes the key of a 5-million-row table from integer to bigint while customers keep reading and paying.
 * Expand (add the new column), migrate (copy old rows in small batches), contract (switch and drop the old one).
 */
public class ZeroDowntimeMigration {
    static final String URL = System.getenv().getOrDefault("DB_URL",
            "jdbc:postgresql://localhost:5432/lab?user=lab&password=lab");
    static final int ROWS = 5_000_000, BATCH = 10_000;
    /** The customer limit. The automatic check raises it, because shared build machines stall on disk writes. */
    static final long MAX_WAIT_MS = Long.parseLong(System.getenv().getOrDefault("MAX_WAIT_MS", "1000"));

    static final AtomicBoolean stop = new AtomicBoolean();
    static final AtomicLong slowestRead = new AtomicLong(), slowestWrite = new AtomicLong(), written = new AtomicLong();
    static final AtomicReference<Exception> customerError = new AtomicReference<>();

    public static void main(String[] a) throws Exception {
        try (Connection c = DriverManager.getConnection(URL)) {
            setUp(c);
            Thread reader = Thread.ofPlatform().daemon().start(ZeroDowntimeMigration::keepReading);
            Thread writer = Thread.ofPlatform().daemon().start(ZeroDowntimeMigration::keepPaying);
            Thread.sleep(2_000);
            report("before", 0);

            phase("1. expand", () -> expand(c));
            phase("2. migrate", () -> copyOldRows(c));
            phase("3. prepare the switch", () -> prepareSwitch(c));
            phase("4. contract", () -> retry(c, ZeroDowntimeMigration::contract));

            Thread.sleep(1_000);
            stop.set(true);
            reader.join();
            writer.join();
            check(c);
        }
    }

    /**
     * New column and trigger in ONE transaction. In two, a payment written between them would never get
     * its new key: the trigger did not see it, and the copy job believes new rows are already handled.
     */
    static void expand(Connection c) throws SQLException {
        run(c, "CREATE OR REPLACE FUNCTION fill_id_new() RETURNS trigger LANGUAGE plpgsql AS "
                + "$$ BEGIN NEW.id_new := NEW.id; RETURN NEW; END $$");
        retry(c, x -> inOneTransaction(x,
                "ALTER TABLE pay_live ADD COLUMN id_new bigint",
                "CREATE TRIGGER fill_id_new BEFORE INSERT OR UPDATE ON pay_live FOR EACH ROW EXECUTE FUNCTION fill_id_new()"));
    }

    /** Small transactions: each one locks 10,000 old rows for a moment and never the whole table. */
    static void copyOldRows(Connection c) throws SQLException {
        try (PreparedStatement p = c.prepareStatement(
                "UPDATE pay_live SET id_new = id WHERE id BETWEEN ? AND ? AND id_new IS NULL")) {
            int last = Integer.parseInt(one(c, "SELECT max(id) FROM pay_live"));   // read after the trigger exists
            for (int from = 1; from <= last; from += BATCH) {
                p.setInt(1, from);
                p.setInt(2, from + BATCH - 1);
                p.executeUpdate();                                  // auto-commit: one batch, one transaction
            }
        }
    }

    /** The slow work, done without blocking reads or writes. */
    static void prepareSwitch(Connection c) throws SQLException {
        run(c, "CREATE UNIQUE INDEX CONCURRENTLY pay_live_id_new ON pay_live (id_new)");
        retry(c, x -> run(x, "ALTER TABLE pay_live ADD CONSTRAINT id_new_set CHECK (id_new IS NOT NULL) NOT VALID"));
        run(c, "ALTER TABLE pay_live VALIDATE CONSTRAINT id_new_set");
    }

    /** The only moment that needs the exclusive lock, and it touches metadata only. */
    static void contract(Connection c) throws SQLException {
        inOneTransaction(c,
                "ALTER TABLE pay_live ALTER COLUMN id_new SET NOT NULL",       // the validated rule saves a scan
                "ALTER TABLE pay_live DROP CONSTRAINT id_new_set",
                "DROP TRIGGER fill_id_new ON pay_live",
                "ALTER SEQUENCE pay_live_id_seq AS bigint OWNED BY pay_live.id_new",   // or it is dropped with the old column
                "ALTER TABLE pay_live ALTER COLUMN id_new SET DEFAULT nextval('pay_live_id_seq')",
                "ALTER TABLE pay_live DROP COLUMN id",
                "ALTER TABLE pay_live RENAME COLUMN id_new TO id",
                "ALTER TABLE pay_live ADD CONSTRAINT pay_live_pkey PRIMARY KEY USING INDEX pay_live_id_new");
    }

    static void inOneTransaction(Connection c, String... statements) throws SQLException {
        c.setAutoCommit(false);
        try {
            for (String sql : statements) run(c, sql);
            c.commit();
        } catch (SQLException e) {
            c.rollback();
            throw e;
        } finally {
            c.setAutoCommit(true);
        }
    }

    interface Step { void run() throws Exception; }
    interface Change { void on(Connection c) throws SQLException; }

    /** Give up after 200 ms instead of making customers queue, then try again. */
    static void retry(Connection c, Change change) throws SQLException {
        run(c, "SET lock_timeout = '200ms'");
        for (int attempt = 1; ; attempt++) {
            try {
                change.on(c);
                run(c, "SET lock_timeout = 0");
                return;
            } catch (SQLException e) {
                if (!"55P03".equals(e.getSQLState()) || attempt == 20) throw e;
                try { Thread.sleep(100L * attempt); } catch (InterruptedException i) { throw new SQLException(i); }
            }
        }
    }

    static void keepReading() {
        try (Connection c = DriverManager.getConnection(URL);
             PreparedStatement q = c.prepareStatement("SELECT paise FROM pay_live WHERE id = ?")) {
            for (long i = 1; !stop.get(); i += 7919) {
                long t = System.nanoTime();
                q.setLong(1, 1 + i % ROWS);
                try (ResultSet r = q.executeQuery()) { if (!r.next()) throw new SQLException("payment missing"); }
                slowestRead.accumulateAndGet(System.nanoTime() - t, Math::max);
            }
        } catch (Exception e) { customerError.set(e); }
    }

    static void keepPaying() {
        try (Connection c = DriverManager.getConnection(URL);
             PreparedStatement q = c.prepareStatement("INSERT INTO pay_live (merchant_id, paise) VALUES (7, 100)")) {
            while (!stop.get()) {
                long t = System.nanoTime();
                q.executeUpdate();
                slowestWrite.accumulateAndGet(System.nanoTime() - t, Math::max);
                written.incrementAndGet();
                Thread.sleep(2);                                    // roughly 300 to 400 payments a second
            }
        } catch (Exception e) { customerError.set(e); }
    }

    static void phase(String name, Step step) throws Exception {
        slowestRead.set(0);
        slowestWrite.set(0);
        long t = System.nanoTime();
        step.run();
        Thread.sleep(50);
        report(name, (System.nanoTime() - t) / 1_000_000 - 50);
        if (customerError.get() != null) throw new AssertionError("a customer saw an error", customerError.get());
        if (Math.max(slowestRead.get(), slowestWrite.get()) / 1_000_000 > MAX_WAIT_MS)
            throw new AssertionError(name + " made a customer wait longer than " + MAX_WAIT_MS + " ms");
    }

    static void report(String name, long ms) {
        System.out.printf("%-22s took %7d ms, slowest read %4d ms, slowest payment %4d ms%n",
                name, ms, slowestRead.get() / 1_000_000, slowestWrite.get() / 1_000_000);
    }

    static void setUp(Connection c) throws SQLException {
        run(c, "DROP TABLE IF EXISTS pay_live");
        run(c, "CREATE TABLE pay_live (id serial PRIMARY KEY, merchant_id integer NOT NULL, paise bigint NOT NULL)");
        run(c, "INSERT INTO pay_live SELECT g, g % 20000, 100 FROM generate_series(1, " + ROWS + ") g");
        run(c, "SELECT setval('pay_live_id_seq', " + ROWS + ")");
        run(c, "VACUUM ANALYZE pay_live");
        System.out.println("table size before: " + one(c, "SELECT pg_size_pretty(pg_total_relation_size('pay_live'))"));
    }

    static void check(Connection c) throws SQLException {
        long expected = ROWS + written.get(), found = Long.parseLong(one(c, "SELECT count(*) FROM pay_live"));
        String type = one(c, "SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'pay_live'::regclass AND attname = 'id'");
        System.out.println("payments expected " + expected + ", found " + found + ", key type " + type
                + ", size now " + one(c, "SELECT pg_size_pretty(pg_total_relation_size('pay_live'))"));
        String counter = one(c, "SELECT format_type(seqtypid, NULL) FROM pg_sequence WHERE seqrelid = 'pay_live_id_seq'::regclass");
        if (expected != found || !"bigint".equals(type) || !"bigint".equals(counter)) throw new AssertionError("the migration lost something");
        run(c, "DROP TABLE pay_live");
    }

    static void run(Connection c, String sql) throws SQLException { try (Statement s = c.createStatement()) { s.execute(sql); } }

    static String one(Connection c, String sql) throws SQLException {
        try (Statement s = c.createStatement(); ResultSet r = s.executeQuery(sql)) { r.next(); return r.getString(1); }
    }
}
