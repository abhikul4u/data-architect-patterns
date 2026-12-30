import java.sql.*;

/** The same 100 sessions, fetched one by one and in one trip. The database work is equal; the travel is not. */
public class RoundTrips {
    static final String URL = System.getenv().getOrDefault("DB_URL",
            "jdbc:postgresql://localhost:5432/lab?user=lab&password=lab");
    static final int KEYS = 100, ROUNDS = 300;

    public static void main(String[] a) throws Exception {
        try (Connection c = DriverManager.getConnection(URL);
             PreparedStatement one = c.prepareStatement("SELECT body FROM sessions WHERE token = ?");
             PreparedStatement all = c.prepareStatement("SELECT body FROM sessions WHERE token = ANY (?)")) {
            double[] single = new double[ROUNDS], batch = new double[ROUNDS];
            for (int r = 0; r < ROUNDS; r++) {
                String[] tokens = tokens(c, r);
                long t = System.nanoTime();
                int found = 0;
                for (String token : tokens) {
                    one.setString(1, token);
                    try (ResultSet rs = one.executeQuery()) { if (rs.next()) found++; }
                }
                single[r] = (System.nanoTime() - t) / 1e6;
                t = System.nanoTime();
                all.setArray(1, c.createArrayOf("text", tokens));
                int foundInOne = 0;
                try (ResultSet rs = all.executeQuery()) { while (rs.next()) foundInOne++; }
                batch[r] = (System.nanoTime() - t) / 1e6;
                if (found != KEYS || foundInOne != KEYS) throw new AssertionError(found + " versus " + foundInOne);
            }
            double s = median(single), b = median(batch);
            System.out.println("network per trip   100 trips     1 trip");
            for (double ms : new double[] {0, 0.5, 1, 2}) {        // 0 is measured; the others add the network delay per trip
                System.out.printf("%8.1f ms      %8.1f ms  %8.1f ms%s%n", ms, s + KEYS * ms, b + ms, ms == 0 ? "   (measured)" : "   (calculated)");
            }
        }
    }

    static String[] tokens(Connection c, int round) throws SQLException {
        try (PreparedStatement p = c.prepareStatement("SELECT md5((? * 1000 + g * 37)::text) FROM generate_series(1, ?) g")) {
            p.setInt(1, round); p.setInt(2, KEYS);
            String[] out = new String[KEYS];
            try (ResultSet rs = p.executeQuery()) { for (int i = 0; rs.next(); i++) out[i] = rs.getString(1); }
            return out;
        }
    }

    static double median(double[] x) { double[] y = x.clone(); java.util.Arrays.sort(y); return y[y.length / 2]; }
}
