package io.rustmq.compat;

import com.rabbitmq.stream.ByteCapacity;
import com.rabbitmq.stream.Consumer;
import com.rabbitmq.stream.Environment;
import com.rabbitmq.stream.OffsetSpecification;
import com.rabbitmq.stream.Producer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Comprehensive RabbitMQ Stream binary-protocol compatibility suite using the official
 * {@code com.rabbitmq:stream-client} Java SDK.
 */
class StreamCompatTest {

    private static Environment openEnv() {
        return Environment.builder()
                .host(CompatEnv.host())
                .port(CompatEnv.streamPort())
                .username("guest")
                .password("guest")
                .build();
    }

    private static void publishAndConfirm(Producer producer, List<String> payloads) throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(payloads.size());
        AtomicInteger confirmed = new AtomicInteger();
        for (String payload : payloads) {
            producer.send(
                    producer.messageBuilder().addData(payload.getBytes(StandardCharsets.UTF_8)).build(),
                    status -> {
                        if (status.isConfirmed()) {
                            confirmed.incrementAndGet();
                        }
                        latch.countDown();
                    });
        }
        assertTrue(latch.await(5, TimeUnit.SECONDS), "stream publish confirms timed out");
        assertEquals(payloads.size(), confirmed.get(), "all stream messages must be confirmed");
    }

    @Test
    void testCreatePublishConfirmAndConsumeFromFirst() throws Exception {
        try (Environment env = openEnv()) {
            String stream = CompatEnv.unique("stream-first");
            env.streamCreator().stream(stream).maxLengthBytes(ByteCapacity.MB(10)).create();

            List<String> expected = List.of("s-0", "s-1", "s-2", "s-3", "s-4");
            try (Producer producer = env.producerBuilder().stream(stream).build()) {
                publishAndConfirm(producer, expected);
            }

            List<String> received = new CopyOnWriteArrayList<>();
            List<Long> offsets = new CopyOnWriteArrayList<>();
            CountDownLatch latch = new CountDownLatch(expected.size());
            try (Consumer consumer = env.consumerBuilder()
                    .stream(stream)
                    .offset(OffsetSpecification.first())
                    .messageHandler((ctx, msg) -> {
                        received.add(new String(msg.getBodyAsBinary(), StandardCharsets.UTF_8));
                        offsets.add(ctx.offset());
                        latch.countDown();
                    })
                    .build()) {
                assertTrue(latch.await(5, TimeUnit.SECONDS), "timed out reading stream from first, got=" + received);
            }

            assertEquals(expected, received);
            assertEquals(List.of(0L, 1L, 2L, 3L, 4L), offsets);
        }
    }

    @Test
    void testOffsetNumericLastAndNextLiveTailing() throws Exception {
        try (Environment env = openEnv()) {
            String stream = CompatEnv.unique("stream-offsets");
            env.streamCreator().stream(stream).create();

            try (Producer producer = env.producerBuilder().stream(stream).build()) {
                publishAndConfirm(producer, List.of("m0", "m1", "m2", "m3", "m4"));

                // 1. OffsetSpecification.offset(3) -> receives m3, m4
                List<String> from3 = new CopyOnWriteArrayList<>();
                CountDownLatch latch3 = new CountDownLatch(2);
                try (Consumer c = env.consumerBuilder()
                        .stream(stream)
                        .offset(OffsetSpecification.offset(3))
                        .messageHandler((ctx, msg) -> {
                            from3.add(new String(msg.getBodyAsBinary(), StandardCharsets.UTF_8));
                            latch3.countDown();
                        })
                        .build()) {
                    assertTrue(latch3.await(5, TimeUnit.SECONDS), "offset(3) timed out, got=" + from3);
                }
                assertEquals(List.of("m3", "m4"), from3);

                // 2. OffsetSpecification.last() -> receives last chunk (includes m4)
                List<String> fromLast = new CopyOnWriteArrayList<>();
                CountDownLatch latchLast = new CountDownLatch(1);
                try (Consumer c = env.consumerBuilder()
                        .stream(stream)
                        .offset(OffsetSpecification.last())
                        .messageHandler((ctx, msg) -> {
                            String body = new String(msg.getBodyAsBinary(), StandardCharsets.UTF_8);
                            fromLast.add(body);
                            if ("m4".equals(body)) {
                                latchLast.countDown();
                            }
                        })
                        .build()) {
                    assertTrue(latchLast.await(5, TimeUnit.SECONDS), "offset(last) timed out, got=" + fromLast);
                }
                assertTrue(fromLast.contains("m4"), "last() chunk must include final entry m4");

                // 3. OffsetSpecification.next() -> skips m0..m4 and tails live publishes m5, m6
                List<String> live = new CopyOnWriteArrayList<>();
                CountDownLatch liveLatch = new CountDownLatch(2);
                try (Consumer c = env.consumerBuilder()
                        .stream(stream)
                        .offset(OffsetSpecification.next())
                        .messageHandler((ctx, msg) -> {
                            live.add(new String(msg.getBodyAsBinary(), StandardCharsets.UTF_8));
                            liveLatch.countDown();
                        })
                        .build()) {
                    Thread.sleep(150);
                    assertTrue(live.isEmpty(), "next() must not replay pre-existing entries, got=" + live);

                    publishAndConfirm(producer, List.of("m5", "m6"));
                    assertTrue(liveLatch.await(5, TimeUnit.SECONDS), "next() live tail timed out, got=" + live);
                }
                assertEquals(List.of("m5", "m6"), live);
            }
        }
    }

    @Test
    void testStoreOffsetAndQueryOffsetRoundTrip() throws Exception {
        try (Environment env = openEnv()) {
            String stream = CompatEnv.unique("stream-store");
            String subName = CompatEnv.unique("sub-track");
            env.streamCreator().stream(stream).create();

            try (Producer producer = env.producerBuilder().stream(stream).build()) {
                publishAndConfirm(producer, List.of("o0", "o1", "o2", "o3", "o4"));
            }

            // Consumer 1 reads first 3 messages and stores offset 2
            CountDownLatch read3 = new CountDownLatch(3);
            AtomicLong storedAt = new AtomicLong(-1);
            try (Consumer c1 = env.consumerBuilder()
                    .stream(stream)
                    .name(subName)
                    .offset(OffsetSpecification.first())
                    .manualTrackingStrategy().builder()
                    .messageHandler((ctx, msg) -> {
                        if (ctx.offset() <= 2) {
                            if (ctx.offset() == 2) {
                                ctx.storeOffset();
                                storedAt.set(ctx.offset());
                            }
                            read3.countDown();
                        }
                    })
                    .build()) {
                assertTrue(read3.await(5, TimeUnit.SECONDS));
                assertEquals(2L, storedAt.get());
                // Allow async StoreOffset frame to complete on broker, then queryOffset via storedOffset()
                long queried = -1;
                long deadline = System.currentTimeMillis() + 3000;
                while (System.currentTimeMillis() < deadline) {
                    try {
                        queried = c1.storedOffset();
                        if (queried == 2L) {
                            break;
                        }
                    } catch (RuntimeException ignored) {
                        // StoreOffset is fire-and-forget; retry briefly until persisted.
                    }
                    Thread.sleep(50);
                }
                assertEquals(2L, queried, "queryOffset must return stored offset 2");
            }

            // Consumer 2 with same subscription name and no explicit offset resumes from offset 3 (stored + 1)
            List<String> resumed = new CopyOnWriteArrayList<>();
            CountDownLatch resumeLatch = new CountDownLatch(2);
            try (Consumer c2 = env.consumerBuilder()
                    .stream(stream)
                    .name(subName)
                    .manualTrackingStrategy().builder()
                    .messageHandler((ctx, msg) -> {
                        resumed.add(new String(msg.getBodyAsBinary(), StandardCharsets.UTF_8));
                        resumeLatch.countDown();
                    })
                    .build()) {
                assertEquals(2L, c2.storedOffset(), "new consumer instance must query stored offset 2");
                assertTrue(resumeLatch.await(5, TimeUnit.SECONDS), "resumed consumer timed out, got=" + resumed);
            }
            assertEquals(List.of("o3", "o4"), resumed);
        }
    }

    @Test
    void testNamedProducerDeduplicationAndLastPublishingId() throws Exception {
        try (Environment env = openEnv()) {
            String stream = CompatEnv.unique("stream-dedup");
            String pubName = CompatEnv.unique("pub-dedup");
            env.streamCreator().stream(stream).create();

            // Publish publishingIds 1, 2, 3
            try (Producer p1 = env.producerBuilder().stream(stream).name(pubName).build()) {
                assertEquals(0L, p1.getLastPublishingId(), "fresh named producer starts at lastPublishingId=0");
                sendWithIds(p1, List.of(1L, 2L, 3L), "first");
                assertEquals(3L, p1.getLastPublishingId());
            }

            // Reopen producer with same name -> query lastPublishingId == 3, then re-send 2, 3 (duplicates) + 4 (new)
            try (Producer p2 = env.producerBuilder().stream(stream).name(pubName).build()) {
                assertEquals(3L, p2.getLastPublishingId(), "reopened named producer must query lastPublishingId=3");
                sendWithIds(p2, List.of(2L, 3L, 4L), "second");
                assertEquals(4L, p2.getLastPublishingId());
            }

            // Stream must contain ONLY 4 deduplicated entries: id 1, 2, 3 (from first) and 4 (from second)
            List<String> all = new CopyOnWriteArrayList<>();
            CountDownLatch latch = new CountDownLatch(4);
            try (Consumer c = env.consumerBuilder()
                    .stream(stream)
                    .offset(OffsetSpecification.first())
                    .messageHandler((ctx, msg) -> {
                        all.add(new String(msg.getBodyAsBinary(), StandardCharsets.UTF_8));
                        latch.countDown();
                    })
                    .build()) {
                assertTrue(latch.await(5, TimeUnit.SECONDS), "dedup consumer timed out, got=" + all);
                Thread.sleep(200);
            }
            assertEquals(List.of("first-1", "first-2", "first-3", "second-4"), all,
                    "duplicate publishingIds 2 and 3 must be deduplicated by broker");
        }
    }

    private static void sendWithIds(Producer producer, List<Long> ids, String tag) throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(ids.size());
        AtomicInteger confirmed = new AtomicInteger();
        for (long id : ids) {
            producer.send(
                    producer.messageBuilder()
                            .publishingId(id)
                            .addData((tag + "-" + id).getBytes(StandardCharsets.UTF_8))
                            .build(),
                    status -> {
                        if (status.isConfirmed()) {
                            confirmed.incrementAndGet();
                        }
                        latch.countDown();
                    });
        }
        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertEquals(ids.size(), confirmed.get());
    }

    @Test
    void testStreamFilteringByFilterValue() throws Exception {
        try (Environment env = openEnv()) {
            String stream = CompatEnv.unique("stream-filter");
            env.streamCreator().stream(stream).create();

            List<String[]> items = List.of(
                    new String[]{"us", "order-us-1"},
                    new String[]{"eu", "order-eu-1"},
                    new String[]{"ap", "order-ap-1"},
                    new String[]{"eu", "order-eu-2"},
                    new String[]{"us", "order-us-2"}
            );

            try (Producer producer = env.producerBuilder()
                    .stream(stream)
                    .filterValue(msg -> {
                        Object v = msg.getApplicationProperties().get("region");
                        return v == null ? null : v.toString();
                    })
                    .build()) {
                CountDownLatch latch = new CountDownLatch(items.size());
                for (String[] item : items) {
                    var msg = producer.messageBuilder()
                            .applicationProperties().entry("region", item[0]).messageBuilder()
                            .addData(item[1].getBytes(StandardCharsets.UTF_8))
                            .build();
                    producer.send(msg, status -> {
                        if (status.isConfirmed()) {
                            latch.countDown();
                        }
                    });
                }
                assertTrue(latch.await(5, TimeUnit.SECONDS), "filtered stream publishes timed out");
            }

            List<String> delivered = new CopyOnWriteArrayList<>();
            List<String> seenInPostFilter = new CopyOnWriteArrayList<>();
            CountDownLatch recvLatch = new CountDownLatch(2);
            try (Consumer consumer = env.consumerBuilder()
                    .stream(stream)
                    .offset(OffsetSpecification.first())
                    .filter()
                    .values("eu")
                    .postFilter(msg -> {
                        String body = new String(msg.getBodyAsBinary(), StandardCharsets.UTF_8);
                        seenInPostFilter.add(body);
                        return "eu".equals(msg.getApplicationProperties().get("region"));
                    })
                    .builder()
                    .messageHandler((ctx, msg) -> {
                        delivered.add(new String(msg.getBodyAsBinary(), StandardCharsets.UTF_8));
                        recvLatch.countDown();
                    })
                    .build()) {
                assertTrue(recvLatch.await(5, TimeUnit.SECONDS),
                        "filtered stream consumer timed out, delivered=" + delivered + ", seen=" + seenInPostFilter);
                Thread.sleep(200);
            }

            assertEquals(List.of("order-eu-1", "order-eu-2"), delivered);
            // Per RabbitMQ Stream Filtering spec, server-side filtering operates at Osiris chunk
            // granularity (chunk offsets are contiguous), so a matching chunk is delivered intact
            // and the client postFilter isolates the exact matching entries.
            assertTrue(seenInPostFilter.containsAll(List.of("order-eu-1", "order-eu-2")),
                    "matching chunk must reach client postFilter, seen=" + seenInPostFilter);

            // Verify server-side chunk filtering skips chunks with no matching filter values:
            // subscribing for an absent region must deliver zero chunks (postFilter never invoked).
            List<String> unmatchedSeen = new CopyOnWriteArrayList<>();
            List<String> unmatchedDelivered = new CopyOnWriteArrayList<>();
            try (Consumer consumer = env.consumerBuilder()
                    .stream(stream)
                    .offset(OffsetSpecification.first())
                    .filter()
                    .values("no-such-region")
                    .postFilter(msg -> {
                        unmatchedSeen.add(new String(msg.getBodyAsBinary(), StandardCharsets.UTF_8));
                        return true;
                    })
                    .builder()
                    .messageHandler((ctx, msg) ->
                            unmatchedDelivered.add(new String(msg.getBodyAsBinary(), StandardCharsets.UTF_8)))
                    .build()) {
                Thread.sleep(300);
            }
            assertTrue(unmatchedSeen.isEmpty() && unmatchedDelivered.isEmpty(),
                    "server-side chunk filter must skip non-matching chunks entirely, seen="
                            + unmatchedSeen + ", delivered=" + unmatchedDelivered);
        }
    }

    @Test
    void testDeleteStreamAndStreamExists() {
        try (Environment env = openEnv()) {
            String stream = CompatEnv.unique("stream-del");
            assertFalse(env.streamExists(stream), "stream must not exist before creation");

            env.streamCreator().stream(stream).create();
            assertTrue(env.streamExists(stream), "stream must exist after creation");

            env.deleteStream(stream);
            assertFalse(env.streamExists(stream), "stream must not exist after deleteStream");
        }
    }
}
