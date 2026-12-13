package io.rustmq.compat;

import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.FilterExpressionType;
import org.apache.rocketmq.client.apis.consumer.PushConsumer;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumer;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.apache.rocketmq.client.apis.producer.SendReceipt;
import org.apache.rocketmq.client.apis.producer.Transaction;
import org.apache.rocketmq.client.apis.producer.TransactionResolution;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Comprehensive Apache RocketMQ 5.x gRPC Proxy compatibility suite using the official
 * {@code org.apache.rocketmq:rocketmq-client-java:5.0.7} Java SDK.
 */
class RocketMq5xCompatTest {

    private static final ClientServiceProvider PROVIDER = ClientServiceProvider.loadService();

    private static ClientConfiguration newConfig() {
        return ClientConfiguration.newBuilder()
                .setEndpoints(CompatEnv.grpcAddr())
                .enableSsl(false)
                .build();
    }

    private static String bodyText(MessageView mv) {
        ByteBuffer buf = mv.getBody();
        byte[] arr = new byte[buf.remaining()];
        buf.get(arr);
        return new String(arr, StandardCharsets.UTF_8);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void testNormalProducerSimpleConsumerAckAndMetadata() throws Exception {
        String topic = CompatEnv.unique("rmq5_normal");
        String group = CompatEnv.unique("cg5_normal");
        ClientConfiguration cfg = newConfig();

        try (Producer producer = PROVIDER.newProducerBuilder()
                .setClientConfiguration(cfg)
                .setTopics(topic)
                .build()) {
            var msg = PROVIDER.newMessageBuilder()
                    .setTopic(topic)
                    .setTag("TagMeta")
                    .setKeys("k-alpha", "k-beta")
                    .addProperty("env", "prod")
                    .addProperty("owner", "java5x")
                    .setBody(bytes("normal-5x-payload"))
                    .build();
            SendReceipt receipt = producer.send(msg);
            assertNotNull(receipt.getMessageId(), "send must return non-null MessageId");
        }

        try (SimpleConsumer consumer = PROVIDER.newSimpleConsumerBuilder()
                .setClientConfiguration(cfg)
                .setConsumerGroup(group)
                .setAwaitDuration(Duration.ofSeconds(2))
                .setSubscriptionExpressions(Collections.singletonMap(
                        topic, new FilterExpression("TagMeta", FilterExpressionType.TAG)))
                .build()) {
            List<MessageView> views = consumer.receive(4, Duration.ofSeconds(10));
            assertEquals(1, views.size(), "expected exactly 1 normal message");
            MessageView mv = views.get(0);
            assertEquals("normal-5x-payload", bodyText(mv));
            assertEquals("TagMeta", mv.getTag().orElse(null));
            assertTrue(mv.getKeys().containsAll(List.of("k-alpha", "k-beta")),
                    "keys must round-trip, got=" + mv.getKeys());
            assertEquals("prod", mv.getProperties().get("env"));
            assertEquals("java5x", mv.getProperties().get("owner"));
            assertEquals(1, mv.getDeliveryAttempt());
            consumer.ack(mv);
        }
    }

    @Test
    void testFifoMessageGroupStrictSerialOrdering() throws Exception {
        String topic = CompatEnv.unique("rmq5_fifo");
        String group = CompatEnv.unique("cg5_fifo");
        String msgGroup = "order-serial-grp";
        ClientConfiguration cfg = newConfig();

        try (Producer producer = PROVIDER.newProducerBuilder()
                .setClientConfiguration(cfg)
                .setTopics(topic)
                .build()) {
            for (int i = 1; i <= 3; i++) {
                var msg = PROVIDER.newMessageBuilder()
                        .setTopic(topic)
                        .setTag("TagFifo")
                        .setMessageGroup(msgGroup)
                        .setBody(bytes("fifo-" + i))
                        .build();
                producer.send(msg);
            }
        }

        try (SimpleConsumer consumer = PROVIDER.newSimpleConsumerBuilder()
                .setClientConfiguration(cfg)
                .setConsumerGroup(group)
                .setAwaitDuration(Duration.ofSeconds(1))
                .setSubscriptionExpressions(Collections.singletonMap(
                        topic, new FilterExpression("TagFifo", FilterExpressionType.TAG)))
                .build()) {
            // 1. Receive msg 1 ONLY (FIFO MessageGroup locks subsequent messages while msg 1 is in-flight)
            List<MessageView> batch1 = consumer.receive(4, Duration.ofSeconds(15));
            assertEquals(1, batch1.size(), "FIFO MessageGroup must deliver only 1 unacked message at a time");
            MessageView m1 = batch1.get(0);
            assertEquals("fifo-1", bodyText(m1));
            assertEquals(msgGroup, m1.getMessageGroup().orElse(null));

            // 2. While msg 1 is unacked, msg 2 MUST NOT be receivable!
            List<MessageView> blocked = consumer.receive(4, Duration.ofSeconds(15));
            assertTrue(blocked.isEmpty(),
                    "FIFO MessageGroup must block msg2 while msg1 is unacked, got=" + blocked.size());

            // 3. Ack msg 1 -> msg 2 immediately becomes receivable
            consumer.ack(m1);
            List<MessageView> batch2 = consumer.receive(4, Duration.ofSeconds(15));
            assertEquals(1, batch2.size(), "msg2 must be receivable immediately after msg1 is acked");
            MessageView m2 = batch2.get(0);
            assertEquals("fifo-2", bodyText(m2));
            consumer.ack(m2);

            // 4. Ack msg 2 -> msg 3 immediately becomes receivable
            List<MessageView> batch3 = consumer.receive(4, Duration.ofSeconds(15));
            assertEquals(1, batch3.size(), "msg3 must be receivable immediately after msg2 is acked");
            MessageView m3 = batch3.get(0);
            assertEquals("fifo-3", bodyText(m3));
            consumer.ack(m3);
        }
    }

    @Test
    void testTimerWheelArbitraryMillisecondDelay() throws Exception {
        String topic = CompatEnv.unique("rmq5_timer");
        String group = CompatEnv.unique("cg5_timer");
        ClientConfiguration cfg = newConfig();

        long startMs = System.currentTimeMillis();
        long targetDeliverMs = startMs + 800;

        try (Producer producer = PROVIDER.newProducerBuilder()
                .setClientConfiguration(cfg)
                .setTopics(topic)
                .build()) {
            var delayMsg = PROVIDER.newMessageBuilder()
                    .setTopic(topic)
                    .setTag("TagTimer")
                    .setDeliveryTimestamp(targetDeliverMs)
                    .setBody(bytes("timer-wheel-800ms"))
                    .build();
            producer.send(delayMsg);
        }

        try (SimpleConsumer consumer = PROVIDER.newSimpleConsumerBuilder()
                .setClientConfiguration(cfg)
                .setConsumerGroup(group)
                .setAwaitDuration(Duration.ofSeconds(3))
                .setSubscriptionExpressions(Collections.singletonMap(
                        topic, new FilterExpression("TagTimer", FilterExpressionType.TAG)))
                .build()) {
            List<MessageView> views = Collections.emptyList();
            long deadline = System.currentTimeMillis() + 10_000;
            while (views.isEmpty() && System.currentTimeMillis() < deadline) {
                views = consumer.receive(4, Duration.ofSeconds(10));
            }
            long elapsed = System.currentTimeMillis() - startMs;
            assertEquals(1, views.size(), "timer-wheel delayed message was not delivered");
            assertEquals("timer-wheel-800ms", bodyText(views.get(0)));
            assertTrue(elapsed >= 550, "800ms TimerWheel message delivered too early: " + elapsed + "ms");
            consumer.ack(views.get(0));
        }
    }

    @Test
    void testTransactionCommitAndRollback() throws Exception {
        String topic = CompatEnv.unique("rmq5_tx");
        String group = CompatEnv.unique("cg5_tx");
        ClientConfiguration cfg = newConfig();

        try (Producer producer = PROVIDER.newProducerBuilder()
                .setClientConfiguration(cfg)
                .setTopics(topic)
                .setTransactionChecker(mv -> TransactionResolution.ROLLBACK)
                .build()) {
            Transaction txRb = producer.beginTransaction();
            producer.send(PROVIDER.newMessageBuilder()
                    .setTopic(topic).setTag("TagTx5")
                    .setBody(bytes("tx5-rolled-back")).build(), txRb);
            txRb.rollback();

            Transaction txCm = producer.beginTransaction();
            producer.send(PROVIDER.newMessageBuilder()
                    .setTopic(topic).setTag("TagTx5")
                    .setBody(bytes("tx5-committed")).build(), txCm);
            txCm.commit();
        }

        try (SimpleConsumer consumer = PROVIDER.newSimpleConsumerBuilder()
                .setClientConfiguration(cfg)
                .setConsumerGroup(group)
                .setAwaitDuration(Duration.ofSeconds(1))
                .setSubscriptionExpressions(Collections.singletonMap(
                        topic, new FilterExpression("TagTx5", FilterExpressionType.TAG)))
                .build()) {
            List<MessageView> views = consumer.receive(4, Duration.ofSeconds(10));
            assertEquals(1, views.size(), "only the committed 5.x transaction message must be delivered");
            assertEquals("tx5-committed", bodyText(views.get(0)));
            consumer.ack(views.get(0));

            List<MessageView> extra = consumer.receive(4, Duration.ofSeconds(10));
            assertTrue(extra.isEmpty(), "rolled-back 5.x transaction message must never be delivered");
        }
    }

    @Test
    void testChangeInvisibleDurationAndShortInvisibleAutoRevive() throws Exception {
        String extTopic = CompatEnv.unique("rmq5_ext");
        String reviveTopic = CompatEnv.unique("rmq5_revive");
        ClientConfiguration cfg = newConfig();

        try (Producer producer = PROVIDER.newProducerBuilder()
                .setClientConfiguration(cfg)
                .setTopics(extTopic, reviveTopic)
                .build()) {
            producer.send(PROVIDER.newMessageBuilder()
                    .setTopic(extTopic).setTag("TagExt")
                    .setBody(bytes("extended-visibility")).build());
            producer.send(PROVIDER.newMessageBuilder()
                    .setTopic(reviveTopic).setTag("TagRev")
                    .setBody(bytes("auto-revive-msg")).build());
        }

        // 1. changeInvisibleDuration extends short 1s lease to 15s -> not redelivered after 1.3s
        try (SimpleConsumer extConsumer = PROVIDER.newSimpleConsumerBuilder()
                .setClientConfiguration(cfg)
                .setConsumerGroup(CompatEnv.unique("cg5_ext"))
                .setAwaitDuration(Duration.ofSeconds(1))
                .setSubscriptionExpressions(Collections.singletonMap(
                        extTopic, new FilterExpression("TagExt", FilterExpressionType.TAG)))
                .build()) {
            List<MessageView> first = extConsumer.receive(4, Duration.ofSeconds(1));
            assertEquals(1, first.size());
            MessageView mv = first.get(0);
            assertEquals("extended-visibility", bodyText(mv));

            extConsumer.changeInvisibleDuration(mv, Duration.ofSeconds(15));
            Thread.sleep(1300);

            List<MessageView> stillInvisible = extConsumer.receive(4, Duration.ofSeconds(5));
            assertTrue(stillInvisible.isEmpty(),
                    "message with extended invisibleDuration=15s must not revive after 1.3s");
            extConsumer.ack(mv);
        }

        // 2. Short invisibleDuration (1s) WITHOUT ack -> broker auto-revives with deliveryAttempt >= 2
        try (SimpleConsumer revConsumer = PROVIDER.newSimpleConsumerBuilder()
                .setClientConfiguration(cfg)
                .setConsumerGroup(CompatEnv.unique("cg5_rev"))
                .setAwaitDuration(Duration.ofSeconds(2))
                .setSubscriptionExpressions(Collections.singletonMap(
                        reviveTopic, new FilterExpression("TagRev", FilterExpressionType.TAG)))
                .build()) {
            List<MessageView> attempt1 = revConsumer.receive(4, Duration.ofSeconds(1));
            assertEquals(1, attempt1.size());
            assertEquals("auto-revive-msg", bodyText(attempt1.get(0)));
            assertEquals(1, attempt1.get(0).getDeliveryAttempt(), "first receive must have deliveryAttempt=1");

            // Do NOT ack -> wait for auto-revive redelivery
            MessageView revived = null;
            long deadline = System.currentTimeMillis() + 10_000;
            while (revived == null && System.currentTimeMillis() < deadline) {
                List<MessageView> batch = revConsumer.receive(4, Duration.ofSeconds(10));
                if (!batch.isEmpty()) {
                    revived = batch.get(0);
                }
            }
            assertNotNull(revived, "unacked message with 1s invisibleDuration must auto-revive");
            assertEquals("auto-revive-msg", bodyText(revived));
            assertTrue(revived.getDeliveryAttempt() >= 2,
                    "revived message must have deliveryAttempt >= 2, got=" + revived.getDeliveryAttempt());
            revConsumer.ack(revived);
        }
    }

    @Test
    void testSql92FilterExpressionOnSimpleConsumer() throws Exception {
        String topic = CompatEnv.unique("rmq5_sql92");
        String group = CompatEnv.unique("cg5_sql92");
        ClientConfiguration cfg = newConfig();

        try (Producer producer = PROVIDER.newProducerBuilder()
                .setClientConfiguration(cfg)
                .setTopics(topic)
                .build()) {
            producer.send(PROVIDER.newMessageBuilder()
                    .setTopic(topic).setTag("T").addProperty("env", "prod").addProperty("score", "95")
                    .setBody(bytes("sql5-hit-95")).build());
            producer.send(PROVIDER.newMessageBuilder()
                    .setTopic(topic).setTag("T").addProperty("env", "prod").addProperty("score", "80")
                    .setBody(bytes("sql5-hit-80")).build());
            producer.send(PROVIDER.newMessageBuilder()
                    .setTopic(topic).setTag("T").addProperty("env", "prod").addProperty("score", "60")
                    .setBody(bytes("sql5-miss-low")).build());
            producer.send(PROVIDER.newMessageBuilder()
                    .setTopic(topic).setTag("T").addProperty("env", "dev").addProperty("score", "99")
                    .setBody(bytes("sql5-miss-dev")).build());
        }

        FilterExpression sqlFilter = new FilterExpression(
                "env = 'prod' AND score >= 80", FilterExpressionType.SQL92);

        Set<String> got = ConcurrentHashMap.newKeySet();
        try (SimpleConsumer consumer = PROVIDER.newSimpleConsumerBuilder()
                .setClientConfiguration(cfg)
                .setConsumerGroup(group)
                .setAwaitDuration(Duration.ofSeconds(1))
                .setSubscriptionExpressions(Collections.singletonMap(topic, sqlFilter))
                .build()) {
            long deadline = System.currentTimeMillis() + 8000;
            while (got.size() < 2 && System.currentTimeMillis() < deadline) {
                List<MessageView> views = consumer.receive(8, Duration.ofSeconds(10));
                for (MessageView mv : views) {
                    got.add(bodyText(mv));
                    consumer.ack(mv);
                }
            }
            // One extra receive to confirm no non-matching messages leak
            List<MessageView> extra = consumer.receive(8, Duration.ofSeconds(10));
            for (MessageView mv : extra) {
                got.add(bodyText(mv));
                consumer.ack(mv);
            }
        }

        assertEquals(Set.of("sql5-hit-95", "sql5-hit-80"), got,
                "5.x SQL92 FilterExpression must deliver only matching messages");
    }

    @Test
    void testPushConsumerDelivery() throws Exception {
        String topic = CompatEnv.unique("rmq5_push");
        String group = CompatEnv.unique("cg5_push");
        ClientConfiguration cfg = newConfig();

        try (Producer producer = PROVIDER.newProducerBuilder()
                .setClientConfiguration(cfg)
                .setTopics(topic)
                .build()) {
            for (int i = 1; i <= 3; i++) {
                producer.send(PROVIDER.newMessageBuilder()
                        .setTopic(topic)
                        .setTag("TagPush")
                        .setBody(bytes("push5-" + i))
                        .build());
            }
        }

        Set<String> received = ConcurrentHashMap.newKeySet();
        CountDownLatch latch = new CountDownLatch(3);
        try (PushConsumer pushConsumer = PROVIDER.newPushConsumerBuilder()
                .setClientConfiguration(cfg)
                .setConsumerGroup(group)
                .setSubscriptionExpressions(Collections.singletonMap(
                        topic, new FilterExpression("TagPush", FilterExpressionType.TAG)))
                .setMessageListener(mv -> {
                    if (received.add(bodyText(mv))) {
                        latch.countDown();
                    }
                    return ConsumeResult.SUCCESS;
                })
                .build()) {
            assertTrue(latch.await(15, TimeUnit.SECONDS),
                    "5.x PushConsumer timed out, received=" + received);
        }

        assertEquals(Set.of("push5-1", "push5-2", "push5-3"), received);
    }
}
