import java.sql.*;
import java.util.concurrent.*;

/** 200 withdrawals of Rs 10 race on a wallet that holds Rs 1,000. Only 100 may succeed. */
public class TransferRace {
    static final String URL = System.getenv().getOrDefault("DB_URL",
            "jdbc:postgresql://localhost:5432/lab?user=lab&password=lab");
    static final int ATTEMPTS = 200, WORKERS = 20;
    static final long AMOUNT = 1_000, OPENING = 100_000;          // paise

    interface Withdrawal { boolean tryWithdraw(Connection c) throws SQLException; }

    /** Looks right, passes every single-user test, and loses money. */
    static boolean readThenWrite(Connection c) throws SQLException {
        long balance;
        try (Statement s = c.createStatement(); ResultSet r = s.executeQuery("SELECT paise FROM wallet WHERE id = 1")) {
            r.next();
            balance = r.getLong(1);
        }
        if (balance < AMOUNT) return false;
        try (PreparedStatement u = c.prepareStatement("UPDATE wallet SET paise = ? WHERE id = 1")) {
            u.setLong(1, balance - AMOUNT);
            return u.executeUpdate() == 1;
        }
    }

    /** The rule travels with the write, so the database decides. */
    static boolean conditionalUpdate(Connection c) throws SQLException {
        try (PreparedStatement u = c.prepareStatement(
                "UPDATE wallet SET paise = paise - ? WHERE id = 1 AND paise >= ?")) {
            u.setLong(1, AMOUNT);
            u.setLong(2, AMOUNT);
            return u.executeUpdate() == 1;
        }
    }

    /** Returns true when exactly the affordable number was paid and the books agree. */
    static boolean race(String name, Withdrawal w) throws Exception {
        try (Connection c = DriverManager.getConnection(URL); Statement s = c.createStatement()) {
            s.execute("DROP TABLE IF EXISTS wallet; CREATE TABLE wallet (id int PRIMARY KEY, paise bigint NOT NULL CHECK (paise >= 0))");
            s.execute("INSERT INTO wallet VALUES (1, " + OPENING + ")");
        }
        try (ExecutorService pool = Executors.newFixedThreadPool(WORKERS)) {
            var results = new java.util.ArrayList<Future<Integer>>();
            for (int i = 0; i < WORKERS; i++) results.add(pool.submit(() -> {
                int ok = 0;
                try (Connection c = DriverManager.getConnection(URL)) {
                    for (int n = 0; n < ATTEMPTS / WORKERS; n++) if (w.tryWithdraw(c)) ok++;
                }
                return ok;
            }));
            int paid = 0;
            for (var f : results) paid += f.get();
            try (Connection c = DriverManager.getConnection(URL); Statement s = c.createStatement();
                 ResultSet r = s.executeQuery("SELECT paise FROM wallet")) {
                r.next();
                long left = r.getLong(1), expected = OPENING - paid * AMOUNT;
                System.out.printf("%-18s paid out %3d times, balance Rs %d, books say Rs %d: %s%n",
                        name, paid, left / 100, expected / 100, left == expected ? "correct" : "WRONG");
                return paid == OPENING / AMOUNT && left == expected;
            }
        }
    }

    public static void main(String[] a) throws Exception {
        race("read then write", TransferRace::readThenWrite);      // expected to go wrong; not asserted, races vary
        if (!race("conditional update", TransferRace::conditionalUpdate)) {
            throw new AssertionError("the conditional update must pay out exactly " + OPENING / AMOUNT + " times");
        }
    }
}
