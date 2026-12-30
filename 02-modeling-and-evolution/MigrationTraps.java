import java.sql.*;

/** Two traps that only show up after the old column is gone. Each one is reproduced, then avoided. */
public class MigrationTraps {
    static final String URL = System.getenv().getOrDefault("DB_URL",
            "jdbc:postgresql://localhost:5432/lab?user=lab&password=lab");

    public static void main(String[] a) throws Exception {
        counterDisappearsWithTheColumn();
        connectionsRememberTheOldShape();
    }

    static void counterDisappearsWithTheColumn() throws SQLException {
        try (Connection c = DriverManager.getConnection(URL)) {
            newTable(c);
            run(c, "ALTER TABLE trap DROP COLUMN id; ALTER TABLE trap RENAME id_new TO id");
            expect("23502", fails(() -> run(c, "INSERT INTO trap (v) VALUES (6)")));            // no id: not-null violation
            System.out.println("sequence left behind: the next insert fails, because the counter was dropped too");

            newTable(c);
            run(c, "ALTER SEQUENCE trap_id_seq AS bigint OWNED BY trap.id_new");
            run(c, "ALTER TABLE trap ALTER id_new SET DEFAULT nextval('trap_id_seq')");
            run(c, "ALTER TABLE trap DROP COLUMN id; ALTER TABLE trap RENAME id_new TO id");
            run(c, "INSERT INTO trap (v) VALUES (6)");
            System.out.println("sequence moved first: the next insert works");
        }
    }

    static void connectionsRememberTheOldShape() throws SQLException {
        expect("0A000", firstCallAfterTheSwitch(URL));
        System.out.println("prepared plan, default driver: first call in a transaction fails (cached plan must not change result type)");
        String safe = firstCallAfterTheSwitch(URL + (URL.contains("?") ? "&" : "?") + "autosave=conservative");
        if (safe != null) throw new AssertionError("autosave=conservative should hide it, got " + safe);
        System.out.println("prepared plan, autosave=conservative: works");
    }

    /** Returns the SQL state of the failure, or null when the call worked. */
    static String firstCallAfterTheSwitch(String url) throws SQLException {
        try (Connection admin = DriverManager.getConnection(URL); Connection app = DriverManager.getConnection(url)) {
            newTable(admin);
            try (PreparedStatement p = app.prepareStatement("SELECT id, v FROM trap WHERE v = ?")) {
                for (int i = 0; i < 10; i++) { p.setInt(1, 1); p.executeQuery().close(); }      // the driver now keeps a server-side plan
                run(admin, "ALTER TABLE trap DROP COLUMN id; ALTER TABLE trap RENAME id_new TO id");
                app.setAutoCommit(false);
                run(app, "SELECT 1");
                return fails(() -> { p.setInt(1, 1); p.executeQuery().close(); });
            } finally {
                app.rollback();
            }
        }
    }

    static void newTable(Connection c) throws SQLException {
        run(c, "DROP TABLE IF EXISTS trap; CREATE TABLE trap (id serial PRIMARY KEY, v int)");
        run(c, "INSERT INTO trap (v) SELECT g FROM generate_series(1, 5) g");
        run(c, "ALTER TABLE trap ADD COLUMN id_new bigint; UPDATE trap SET id_new = id; ALTER TABLE trap ALTER id_new SET NOT NULL");
    }

    interface Call { void run() throws SQLException; }

    static String fails(Call call) {
        try { call.run(); return null; } catch (SQLException e) { return e.getSQLState(); }
    }

    static void expect(String state, String got) {
        if (!state.equals(got)) throw new AssertionError("expected failure " + state + ", got " + got);
    }

    static void run(Connection c, String sql) throws SQLException { try (Statement s = c.createStatement()) { s.execute(sql); } }
}
