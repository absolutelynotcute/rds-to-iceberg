import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.format.Json;
import java.io.*;
import java.sql.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.*;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

public final class IceCapture {
    private static String required(Properties props, String key) {
        String value = props.getProperty(key);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing " + key);
        return value;
    }

    private static Connection openJournal(Properties source) throws SQLException {
        String prefix = "offset.storage.jdbc.connection.";
        String uri = required(source, prefix + "url");
        if (!uri.startsWith("jdbc:postgresql://")) throw new IllegalArgumentException("Expected PostgreSQL journal");
        return DriverManager.getConnection(uri, required(source,prefix+"user"), required(source,prefix+"password"));
    }

    private static void write(Connection db, Properties input, String payload) throws SQLException {
        String connector = switch (required(input,"debezium.source.connector.class")) {
            case "io.debezium.connector.mysql.MySqlConnector" -> "mysql";
            case "io.debezium.connector.postgresql.PostgresConnector" -> "postgresql";
            default -> throw new IllegalArgumentException("Unsupported connector");
        };
        // Default autocommit. Closing the result and statement completes the transaction
        // before the corresponding Debezium offsets become eligible for acknowledgement.
        try (var stmt = db.prepareStatement("SELECT ice1_ingest_v1(?,?,?,?,CAST(? AS jsonb))")) {
            stmt.setQueryTimeout(45);
            stmt.setString(1,required(input,"ice1.generation"));
            stmt.setString(2,required(input,"ice1.owner"));
            stmt.setString(3,connector);
            stmt.setString(4,required(input,"ice1.server"));
            stmt.setString(5,payload);
            try (var result = stmt.executeQuery()) {
                if (!result.next()) throw new SQLException("Missing journal result");
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Properties input = new Properties();
        try (Reader reader = Files.newBufferedReader(Path.of("config/application.properties"))) {
            input.load(reader);
        }
        Properties source = new Properties();
        String prefix = "debezium.source.";
        for (String key : input.stringPropertyNames()) {
            if (key.startsWith(prefix)) source.setProperty(key.substring(prefix.length()), input.getProperty(key));
        }
        source.putIfAbsent("name", "ice1");
        source.setProperty("value.converter.schemas.enable", "false");
        source.setProperty("record.processing.order", "ORDERED");
        var mapper = new ObjectMapper().enable(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
        try (Connection db = openJournal(source)) {
            var success = new AtomicBoolean(false);
            var engine = DebeziumEngine.create(Json.class).using(source)
                .using((ok, message, cause) -> {
                    success.set(ok);
                    if (!ok) System.err.println("Capture failed: " + (cause == null ? "unknown" : cause.getClass().getName()));
                })
                .notifying((events, committer) -> {
                    try {
                        int i = 0;
                        while (i < events.size()) {
                            int first = i;
                            int bytes = 0;
                            var chunk = mapper.createArrayNode();
                            while (i < events.size() && i-first < 500) {
                                String value = events.get(i).value();
                                if (value == null) throw new IOException("Unexpected tombstone");
                                int size = value.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
                                if (size > 1000000) throw new IOException("Oversized delivery");
                                if (bytes + size > 4194304) break;
                                bytes += size;
                                var node = mapper.readTree(value);
                                var payload = node.has("payload") && node.has("schema") ? node.get("payload") : node;
                                if (payload == null || !payload.isObject()) throw new IOException("Invalid payload");
                                chunk.add(payload);
                                i++;
                            }
                            write(db,input,mapper.writeValueAsString(chunk));
                            for (int j = first; j < i; j++) committer.markProcessed(events.get(j));
                        }
                        committer.markBatchFinished();
                        return;
                    } catch (SQLException error) {
                        throw new IllegalStateException("Journal rejected batch: " + error.getSQLState());
                    } catch (IOException error) {
                        throw new UncheckedIOException(error);
                    }
                }).build();
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try { engine.close(); } catch (IOException e) { System.err.println("Could not close engine"); }
            }));
            engine.run();
            if (!success.get()) throw new IllegalStateException("Capture failed");
        }
    }
}
