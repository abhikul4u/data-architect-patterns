import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.*;

/**
 * Is a cache faster? One indexed lookup and one heavy report, answered by PostgreSQL and by Redis.
 * Needs the sessions and readings tables from 01_shapes.sql. Speaks the small Redis protocol directly, so no client library.
 */
public class CacheOrIndex {
    static final String URL = System.getenv().getOrDefault("DB_URL",
            "jdbc:postgresql://localhost:5432/lab?user=lab&password=lab");

    public static void main(String[] a) throws Exception {
        try (Connection c = DriverManager.getConnection(URL); Redis redis = new Redis("localhost", 6379);
             PreparedStatement lookup = c.prepareStatement("SELECT body::text FROM sessions WHERE token = ?");
             PreparedStatement report = c.prepareStatement("SELECT device, avg(temp) FROM readings GROUP BY device ORDER BY 2 DESC LIMIT 5")) {
            String token = "f63f4fbc9f8c85d409f2f59f2b9e12d5";                    // md5('777777')
            String session = first(lookup, token), top = first(report, null);
            redis.call("SET", "session:" + token, session, "EX", "600");
            redis.call("SET", "report:top", top, "EX", "600");

            double dbLookup = median(5_000, () -> first(lookup, token)), cacheLookup = median(5_000, () -> redis.call("GET", "session:" + token));
            double dbReport = median(15, () -> first(report, null)), cacheReport = median(5_000, () -> redis.call("GET", "report:top"));
            if (!session.equals(redis.call("GET", "session:" + token))) throw new AssertionError("the copy differs from the source");
            System.out.printf("indexed lookup: database %8.3f ms, cache %6.3f ms%n", dbLookup, cacheLookup);
            System.out.printf("heavy report:   database %8.3f ms, cache %6.3f ms%n", dbReport, cacheReport);
        }
    }

    interface Call { String get() throws Exception; }

    static double median(int times, Call call) throws Exception {
        for (int i = 0; i < Math.min(times, 2_000); i++) call.get();              // warm up
        double[] ms = new double[times];
        for (int i = 0; i < times; i++) { long t = System.nanoTime(); call.get(); ms[i] = (System.nanoTime() - t) / 1e6; }
        Arrays.sort(ms);
        return ms[times / 2];
    }

    static String first(PreparedStatement p, String key) throws SQLException {
        if (key != null) p.setString(1, key);
        try (ResultSet r = p.executeQuery()) { r.next(); return r.getString(1); }
    }

    /** Just enough of the Redis protocol for SET and GET. */
    static class Redis implements AutoCloseable {
        final Socket socket; final InputStream in; final OutputStream out;
        Redis(String host, int port) throws IOException {
            socket = new Socket(host, port); socket.setTcpNoDelay(true);
            in = new BufferedInputStream(socket.getInputStream()); out = new BufferedOutputStream(socket.getOutputStream());
        }
        String call(String... parts) throws IOException {
            StringBuilder b = new StringBuilder("*" + parts.length + "\r\n");
            for (String p : parts) b.append('$').append(p.getBytes(StandardCharsets.UTF_8).length).append("\r\n").append(p).append("\r\n");
            out.write(b.toString().getBytes(StandardCharsets.UTF_8)); out.flush();
            String head = line();
            if (head.charAt(0) == '-') throw new IOException(head);
            if (head.charAt(0) != '$') return head.substring(1);
            int n = Integer.parseInt(head.substring(1));
            if (n < 0) return null;
            byte[] body = in.readNBytes(n); line();
            return new String(body, StandardCharsets.UTF_8);
        }
        String line() throws IOException {
            StringBuilder b = new StringBuilder();
            for (int c; (c = in.read()) != '\r'; ) { if (c < 0) throw new EOFException(); b.append((char) c); }
            in.read();
            return b.toString();
        }
        public void close() throws IOException { socket.close(); }
    }
}
