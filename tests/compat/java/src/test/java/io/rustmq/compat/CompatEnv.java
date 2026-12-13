package io.rustmq.compat;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Shared environment configuration, RocketMQ offset-store isolation, and unique name generator
 * for all RustMQ Java official-SDK compatibility tests.
 */
public final class CompatEnv {

    private static final String RUN_TOKEN = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    private static final AtomicLong SEQ = new AtomicLong(0);
    private static final Path LOCAL_OFFSET_STORE_DIR;

    static {
        String configured = System.getProperty("rocketmq.client.localOffsetStoreDir");
        if (configured == null || configured.isBlank()) {
            try {
                Path tmp = Files.createTempDirectory("rustmq-java-offsets-" + RUN_TOKEN + "-");
                LOCAL_OFFSET_STORE_DIR = tmp;
                System.setProperty("rocketmq.client.localOffsetStoreDir", tmp.toAbsolutePath().toString());
                Runtime.getRuntime().addShutdownHook(new Thread(() -> deleteQuietly(tmp)));
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to create temp RocketMQ localOffsetStoreDir", e);
            }
        } else {
            LOCAL_OFFSET_STORE_DIR = Path.of(configured);
        }
    }

    private CompatEnv() {
    }

    /** Forces class initialization so {@code rocketmq.client.localOffsetStoreDir} is set before RocketMQ loads. */
    public static void ensureInitialized() {
        if (LOCAL_OFFSET_STORE_DIR == null) {
            throw new IllegalStateException("LocalOffsetStoreDir not initialized");
        }
    }

    public static String host() {
        return envOr("RUSTMQ_HOST", "127.0.0.1");
    }

    public static int amqpPort() {
        return envIntOr("RUSTMQ_AMQP_PORT", 25672);
    }

    public static int streamPort() {
        return envIntOr("RUSTMQ_STREAM_PORT", 25552);
    }

    public static int mqttPort() {
        return envIntOr("RUSTMQ_MQTT_PORT", 21883);
    }

    public static String mgmtAddr() {
        return envOr("RUSTMQ_MGMT_ADDR", host() + ":25673");
    }

    public static String namesrvAddr() {
        return envOr("RUSTMQ_NAMESRV_ADDR", host() + ":29876");
    }

    public static String grpcAddr() {
        return envOr("RUSTMQ_GRPC_ADDR", host() + ":28081");
    }

    /**
     * Generates a collision-free identifier safe for AMQP, Stream, MQTT, and RocketMQ topic/group names
     * (only alphanumeric, underscore, hyphen).
     */
    public static String unique(String prefix) {
        return prefix + "_" + RUN_TOKEN + "_" + SEQ.incrementAndGet();
    }

    private static String envOr(String key, String fallback) {
        String value = System.getenv(key);
        return (value == null || value.isBlank()) ? fallback : value.trim();
    }

    private static int envIntOr(String key, int fallback) {
        String value = System.getenv(key);
        return (value == null || value.isBlank()) ? fallback : Integer.parseInt(value.trim());
    }

    private static void deleteQuietly(Path root) {
        try {
            if (!Files.exists(root)) {
                return;
            }
            Files.walkFileTree(root, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                    Files.deleteIfExists(file);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult postVisitDirectory(Path dir, IOException exc) throws IOException {
                    Files.deleteIfExists(dir);
                    return FileVisitResult.CONTINUE;
                }
            });
        } catch (IOException ignored) {
            // Best-effort shutdown cleanup.
        }
    }
}
