package io.rustmq.compat;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.AuthenticationFailureException;
import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;
import com.rabbitmq.client.ShutdownSignalException;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Comprehensive RabbitMQ AMQP 0-9-1 compatibility suite using the official
 * {@code com.rabbitmq:amqp-client} Java SDK.
 */
class Amqp091CompatTest {

    private static ConnectionFactory newFactory(String username, String password) {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(CompatEnv.host());
        factory.setPort(CompatEnv.amqpPort());
        factory.setUsername(username);
        factory.setPassword(password);
        factory.setVirtualHost("/");
        factory.setAutomaticRecoveryEnabled(false);
        return factory;
    }

    private static Connection openConnection(String name) throws IOException, TimeoutException {
        return newFactory("guest", "guest").newConnection(name);
    }

    private static String utf8(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static GetResponse pollBasicGet(Channel ch, String queue, boolean autoAck, long timeoutMs)
            throws IOException, InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            GetResponse resp = ch.basicGet(queue, autoAck);
            if (resp != null) {
                return resp;
            }
            Thread.sleep(25);
        }
        return null;
    }

    @Test
    void testDirectFanoutTopicRouting() throws Exception {
        try (Connection conn = openConnection("amqp-routing");
             Channel ch = conn.createChannel()) {
            ch.confirmSelect();

            // 1. Direct exchange exact key routing
            String directEx = CompatEnv.unique("ex.direct");
            String directQ1 = CompatEnv.unique("q.direct.1");
            String directQ2 = CompatEnv.unique("q.direct.2");
            ch.exchangeDeclare(directEx, BuiltinExchangeType.DIRECT, true);
            ch.queueDeclare(directQ1, true, false, false, null);
            ch.queueDeclare(directQ2, true, false, false, null);
            ch.queueBind(directQ1, directEx, "alpha");
            ch.queueBind(directQ2, directEx, "beta");

            ch.basicPublish(directEx, "alpha", null, bytes("direct-alpha"));
            ch.waitForConfirmsOrDie(5000);

            GetResponse d1 = ch.basicGet(directQ1, true);
            assertNotNull(d1, "direct queue bound to 'alpha' must receive message");
            assertEquals("direct-alpha", utf8(d1.getBody()));
            assertNull(ch.basicGet(directQ2, true), "direct queue bound to 'beta' must not receive 'alpha'");

            // 2. Fanout exchange broadcasts to all bound queues regardless of routing key
            String fanoutEx = CompatEnv.unique("ex.fanout");
            String fanQ1 = CompatEnv.unique("q.fanout.1");
            String fanQ2 = CompatEnv.unique("q.fanout.2");
            ch.exchangeDeclare(fanoutEx, BuiltinExchangeType.FANOUT, true);
            ch.queueDeclare(fanQ1, true, false, false, null);
            ch.queueDeclare(fanQ2, true, false, false, null);
            ch.queueBind(fanQ1, fanoutEx, "");
            ch.queueBind(fanQ2, fanoutEx, "ignored");

            ch.basicPublish(fanoutEx, "anything", null, bytes("fanout-broadcast"));
            ch.waitForConfirmsOrDie(5000);

            assertEquals("fanout-broadcast", utf8(ch.basicGet(fanQ1, true).getBody()));
            assertEquals("fanout-broadcast", utf8(ch.basicGet(fanQ2, true).getBody()));

            // 3. Topic exchange '*' (single word) and '#' (zero or more words)
            String topicEx = CompatEnv.unique("ex.topic");
            String starQ = CompatEnv.unique("q.topic.star");
            String hashQ = CompatEnv.unique("q.topic.hash");
            ch.exchangeDeclare(topicEx, BuiltinExchangeType.TOPIC, true);
            ch.queueDeclare(starQ, true, false, false, null);
            ch.queueDeclare(hashQ, true, false, false, null);
            ch.queueBind(starQ, topicEx, "orders.*.created");
            ch.queueBind(hashQ, topicEx, "orders.#");

            ch.basicPublish(topicEx, "orders.cn.created", null, bytes("match-both"));
            ch.basicPublish(topicEx, "orders.cn.east.created", null, bytes("match-hash-only"));
            ch.basicPublish(topicEx, "payments.cn.created", null, bytes("match-none"));
            ch.waitForConfirmsOrDie(5000);

            assertEquals("match-both", utf8(ch.basicGet(starQ, true).getBody()));
            assertNull(ch.basicGet(starQ, true), "'*' must match exactly one segment");

            assertEquals("match-both", utf8(ch.basicGet(hashQ, true).getBody()));
            assertEquals("match-hash-only", utf8(ch.basicGet(hashQ, true).getBody()));
            assertNull(ch.basicGet(hashQ, true), "unrelated topic must not match orders.#");
        }
    }

    @Test
    void testHeadersExchangeAllAndAnyMatch() throws Exception {
        try (Connection conn = openConnection("amqp-headers");
             Channel ch = conn.createChannel()) {
            ch.confirmSelect();

            String ex = CompatEnv.unique("ex.headers");
            String qAll = CompatEnv.unique("q.headers.all");
            String qAny = CompatEnv.unique("q.headers.any");
            ch.exchangeDeclare(ex, BuiltinExchangeType.HEADERS, true);
            ch.queueDeclare(qAll, true, false, false, null);
            ch.queueDeclare(qAny, true, false, false, null);

            ch.queueBind(qAll, ex, "", Map.of("x-match", "all", "env", "prod", "tier", "gold"));
            ch.queueBind(qAny, ex, "", Map.of("x-match", "any", "env", "prod", "tier", "gold"));

            // Matches both all and any
            ch.basicPublish(ex, "", new AMQP.BasicProperties.Builder()
                    .headers(Map.of("env", "prod", "tier", "gold", "extra", "yes")).build(), bytes("both"));
            // Matches only any
            ch.basicPublish(ex, "", new AMQP.BasicProperties.Builder()
                    .headers(Map.of("env", "staging", "tier", "gold")).build(), bytes("only-any"));
            // Matches neither
            ch.basicPublish(ex, "", new AMQP.BasicProperties.Builder()
                    .headers(Map.of("env", "dev", "tier", "bronze")).build(), bytes("neither"));
            ch.waitForConfirmsOrDie(5000);

            assertEquals("both", utf8(ch.basicGet(qAll, true).getBody()));
            assertNull(ch.basicGet(qAll, true), "x-match=all must reject partial match");

            assertEquals("both", utf8(ch.basicGet(qAny, true).getBody()));
            assertEquals("only-any", utf8(ch.basicGet(qAny, true).getBody()));
            assertNull(ch.basicGet(qAny, true), "x-match=any must reject non-matching headers");
        }
    }

    @Test
    void testMandatoryReturnAndPublisherConfirms() throws Exception {
        try (Connection conn = openConnection("amqp-mandatory");
             Channel ch = conn.createChannel()) {
            ch.confirmSelect();

            String ex = CompatEnv.unique("ex.mandatory");
            String q = CompatEnv.unique("q.mandatory");
            ch.exchangeDeclare(ex, BuiltinExchangeType.DIRECT, true);
            ch.queueDeclare(q, true, false, false, null);
            ch.queueBind(q, ex, "valid");

            CompletableFuture<Map<String, Object>> returned = new CompletableFuture<>();
            ch.addReturnListener((replyCode, replyText, exchange, routingKey, props, body) ->
                    returned.complete(Map.of(
                            "replyCode", replyCode,
                            "replyText", replyText,
                            "exchange", exchange,
                            "routingKey", routingKey,
                            "body", utf8(body)
                    )));

            // Unroutable mandatory publish -> Basic.Return (312 NO_ROUTE) + confirm ACK
            ch.basicPublish(ex, "no-such-route", true,
                    new AMQP.BasicProperties.Builder().build(), bytes("returned-payload"));
            ch.waitForConfirmsOrDie(5000);

            Map<String, Object> ret = returned.get(5, TimeUnit.SECONDS);
            assertEquals(312, ret.get("replyCode"));
            assertEquals(ex, ret.get("exchange"));
            assertEquals("no-such-route", ret.get("routingKey"));
            assertEquals("returned-payload", ret.get("body"));

            // Routable mandatory publish -> confirmed and delivered
            ch.basicPublish(ex, "valid", true,
                    new AMQP.BasicProperties.Builder().deliveryMode(2).build(), bytes("ok-payload"));
            ch.waitForConfirmsOrDie(5000);

            GetResponse resp = ch.basicGet(q, true);
            assertNotNull(resp);
            assertEquals("ok-payload", utf8(resp.getBody()));
        }
    }

    @Test
    void testPriorityQueueAndRejectToDlxWithXDeath() throws Exception {
        try (Connection conn = openConnection("amqp-prio-dlx");
             Channel ch = conn.createChannel()) {
            ch.confirmSelect();

            String dlx = CompatEnv.unique("ex.dlx");
            String dlq = CompatEnv.unique("q.dlq");
            String mainQ = CompatEnv.unique("q.prio");
            ch.exchangeDeclare(dlx, BuiltinExchangeType.DIRECT, true);
            ch.queueDeclare(dlq, true, false, false, null);
            ch.queueBind(dlq, dlx, "dead-key");

            Map<String, Object> qArgs = Map.of(
                    "x-max-priority", 10,
                    "x-dead-letter-exchange", dlx,
                    "x-dead-letter-routing-key", "dead-key"
            );
            ch.queueDeclare(mainQ, true, false, false, qArgs);

            ch.basicPublish("", mainQ, new AMQP.BasicProperties.Builder().priority(1).build(), bytes("prio-1"));
            ch.basicPublish("", mainQ, new AMQP.BasicProperties.Builder().priority(9).build(), bytes("prio-9"));
            ch.basicPublish("", mainQ, new AMQP.BasicProperties.Builder().priority(5).build(), bytes("prio-5"));
            ch.waitForConfirmsOrDie(5000);

            GetResponse r1 = ch.basicGet(mainQ, false);
            assertNotNull(r1);
            assertEquals("prio-9", utf8(r1.getBody()), "highest priority 9 must be delivered first");
            ch.basicReject(r1.getEnvelope().getDeliveryTag(), false);

            GetResponse r2 = ch.basicGet(mainQ, false);
            assertNotNull(r2);
            assertEquals("prio-5", utf8(r2.getBody()), "priority 5 must be delivered second");
            ch.basicAck(r2.getEnvelope().getDeliveryTag(), false);

            GetResponse r3 = ch.basicGet(mainQ, false);
            assertNotNull(r3);
            assertEquals("prio-1", utf8(r3.getBody()), "priority 1 must be delivered third");
            ch.basicAck(r3.getEnvelope().getDeliveryTag(), false);

            GetResponse dead = pollBasicGet(ch, dlq, true, 3000);
            assertNotNull(dead, "rejected message must land in DLQ");
            assertEquals("prio-9", utf8(dead.getBody()));

            Map<String, Object> headers = dead.getProps().getHeaders();
            assertNotNull(headers, "dead-lettered message must include headers");
            Object xDeathObj = headers.get("x-death");
            assertInstanceOf(List.class, xDeathObj, "x-death header must be an array");
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> xDeath = (List<Map<String, Object>>) xDeathObj;
            assertFalse(xDeath.isEmpty(), "x-death must contain at least one entry");
            Map<String, Object> firstDeath = xDeath.get(0);
            assertEquals(mainQ, String.valueOf(firstDeath.get("queue")));
            assertEquals("rejected", String.valueOf(firstDeath.get("reason")));
            assertEquals("", String.valueOf(firstDeath.get("exchange")));
            assertTrue(((Number) firstDeath.get("count")).longValue() >= 1L);
        }
    }

    @Test
    void testCcAndBccRoutingStripsBcc() throws Exception {
        try (Connection conn = openConnection("amqp-cc-bcc");
             Channel ch = conn.createChannel()) {
            ch.confirmSelect();

            String ex = CompatEnv.unique("ex.ccbcc");
            String qPrimary = CompatEnv.unique("q.ccbcc.primary");
            String qCc = CompatEnv.unique("q.ccbcc.cc");
            String qBcc = CompatEnv.unique("q.ccbcc.bcc");
            ch.exchangeDeclare(ex, BuiltinExchangeType.DIRECT, true);
            ch.queueDeclare(qPrimary, true, false, false, null);
            ch.queueDeclare(qCc, true, false, false, null);
            ch.queueDeclare(qBcc, true, false, false, null);
            ch.queueBind(qPrimary, ex, "rk.primary");
            ch.queueBind(qCc, ex, "rk.cc");
            ch.queueBind(qBcc, ex, "rk.bcc");

            Map<String, Object> headers = new HashMap<>();
            headers.put("CC", List.of("rk.cc"));
            headers.put("BCC", List.of("rk.bcc"));
            headers.put("x-trace", "trace-123");

            ch.basicPublish(ex, "rk.primary",
                    new AMQP.BasicProperties.Builder().headers(headers).build(),
                    bytes("cc-bcc-payload"));
            ch.waitForConfirmsOrDie(5000);

            for (String q : List.of(qPrimary, qCc, qBcc)) {
                GetResponse gr = ch.basicGet(q, true);
                assertNotNull(gr, "expected CC/BCC delivery in " + q);
                assertEquals("cc-bcc-payload", utf8(gr.getBody()));
                Map<String, Object> deliveredHeaders = gr.getProps().getHeaders();
                assertNotNull(deliveredHeaders);
                assertFalse(deliveredHeaders.containsKey("BCC"), "BCC header must be stripped on delivery for " + q);
                assertTrue(deliveredHeaders.containsKey("CC"), "CC header must be preserved on delivery for " + q);
                assertEquals("trace-123", String.valueOf(deliveredHeaders.get("x-trace")));
            }
        }
    }

    @Test
    void testExchangeToExchangeAndAlternateExchange() throws Exception {
        try (Connection conn = openConnection("amqp-e2e-ae");
             Channel ch = conn.createChannel()) {
            ch.confirmSelect();

            // 1. Exchange-to-Exchange binding: srcEx -> dstEx -> targetQ
            String srcEx = CompatEnv.unique("ex.e2e.src");
            String dstEx = CompatEnv.unique("ex.e2e.dst");
            String targetQ = CompatEnv.unique("q.e2e.target");
            ch.exchangeDeclare(srcEx, BuiltinExchangeType.DIRECT, true);
            ch.exchangeDeclare(dstEx, BuiltinExchangeType.TOPIC, true);
            ch.queueDeclare(targetQ, true, false, false, null);
            ch.exchangeBind(dstEx, srcEx, "hop.key");
            ch.queueBind(targetQ, dstEx, "hop.*");

            ch.basicPublish(srcEx, "hop.key", null, bytes("e2e-routed"));
            ch.waitForConfirmsOrDie(5000);

            GetResponse e2eResp = ch.basicGet(targetQ, true);
            assertNotNull(e2eResp, "E2E binding must forward message from srcEx to dstEx to targetQ");
            assertEquals("e2e-routed", utf8(e2eResp.getBody()));

            // 2. Alternate Exchange catches unroutable messages
            String aeEx = CompatEnv.unique("ex.ae.fallback");
            String aeQ = CompatEnv.unique("q.ae.fallback");
            String primaryEx = CompatEnv.unique("ex.ae.primary");
            String primaryQ = CompatEnv.unique("q.ae.primary");

            ch.exchangeDeclare(aeEx, BuiltinExchangeType.FANOUT, true);
            ch.queueDeclare(aeQ, true, false, false, null);
            ch.queueBind(aeQ, aeEx, "");

            ch.exchangeDeclare(primaryEx, BuiltinExchangeType.DIRECT, true, false,
                    Map.of("alternate-exchange", aeEx));
            ch.queueDeclare(primaryQ, true, false, false, null);
            ch.queueBind(primaryQ, primaryEx, "known");

            ch.basicPublish(primaryEx, "unknown-route", null, bytes("caught-by-ae"));
            ch.basicPublish(primaryEx, "known", null, bytes("routed-primary"));
            ch.waitForConfirmsOrDie(5000);

            assertEquals("routed-primary", utf8(ch.basicGet(primaryQ, true).getBody()));
            assertNull(ch.basicGet(primaryQ, true));

            GetResponse aeResp = ch.basicGet(aeQ, true);
            assertNotNull(aeResp, "unroutable message must be captured by alternate-exchange");
            assertEquals("caught-by-ae", utf8(aeResp.getBody()));
        }
    }

    @Test
    void testDelayedMessageExchange() throws Exception {
        try (Connection conn = openConnection("amqp-delayed");
             Channel ch = conn.createChannel()) {
            ch.confirmSelect();

            String ex = CompatEnv.unique("ex.delayed");
            String q = CompatEnv.unique("q.delayed");
            ch.exchangeDeclare(ex, "x-delayed-message", true, false, Map.of("x-delayed-type", "direct"));
            ch.queueDeclare(q, true, false, false, null);
            ch.queueBind(q, ex, "later");

            long startMs = System.currentTimeMillis();
            ch.basicPublish(ex, "later",
                    new AMQP.BasicProperties.Builder().headers(Map.of("x-delay", 300)).build(),
                    bytes("delayed-300ms"));
            ch.waitForConfirmsOrDie(5000);

            // Must not arrive immediately
            assertNull(ch.basicGet(q, true), "delayed message should not be immediately ready");

            GetResponse resp = pollBasicGet(ch, q, true, 3000);
            long elapsed = System.currentTimeMillis() - startMs;
            assertNotNull(resp, "delayed message must arrive after delay expires");
            assertEquals("delayed-300ms", utf8(resp.getBody()));
            assertTrue(elapsed >= 220, "delayed message arrived too early: " + elapsed + "ms");
        }
    }

    @Test
    void testConsistentHashAndRandomExchanges() throws Exception {
        try (Connection conn = openConnection("amqp-plugin-ex");
             Channel ch = conn.createChannel()) {
            ch.confirmSelect();

            // 1. x-consistent-hash: identical routing key consistently routes to the same queue
            String chEx = CompatEnv.unique("ex.chash");
            String chQ1 = CompatEnv.unique("q.chash.1");
            String chQ2 = CompatEnv.unique("q.chash.2");
            ch.exchangeDeclare(chEx, "x-consistent-hash", true);
            ch.queueDeclare(chQ1, true, false, false, null);
            ch.queueDeclare(chQ2, true, false, false, null);
            ch.queueBind(chQ1, chEx, "10");
            ch.queueBind(chQ2, chEx, "10");

            for (int i = 0; i < 6; i++) {
                ch.basicPublish(chEx, "sticky-key-42", null, bytes("sticky-" + i));
            }
            ch.waitForConfirmsOrDie(5000);

            int c1 = drainCount(ch, chQ1);
            int c2 = drainCount(ch, chQ2);
            assertEquals(6, c1 + c2, "all 6 consistent-hash messages must be delivered");
            assertTrue((c1 == 6 && c2 == 0) || (c1 == 0 && c2 == 6),
                    "same routing key must consistently map to one queue, got q1=" + c1 + ", q2=" + c2);

            // 2. x-random: distributes published messages without loss
            String randEx = CompatEnv.unique("ex.random");
            String rQ1 = CompatEnv.unique("q.random.1");
            String rQ2 = CompatEnv.unique("q.random.2");
            ch.exchangeDeclare(randEx, "x-random", true);
            ch.queueDeclare(rQ1, true, false, false, null);
            ch.queueDeclare(rQ2, true, false, false, null);
            ch.queueBind(rQ1, randEx, "");
            ch.queueBind(rQ2, randEx, "");

            for (int i = 0; i < 12; i++) {
                ch.basicPublish(randEx, "", null, bytes("rand-" + i));
            }
            ch.waitForConfirmsOrDie(5000);

            int rc1 = drainCount(ch, rQ1);
            int rc2 = drainCount(ch, rQ2);
            assertEquals(12, rc1 + rc2, "x-random must route every message to exactly one bound queue");
        }
    }

    @Test
    void testLocalTransactionsCommitAndRollback() throws Exception {
        try (Connection conn = openConnection("amqp-tx");
             Channel ch = conn.createChannel()) {
            String q = CompatEnv.unique("q.tx");
            ch.queueDeclare(q, true, false, false, null);

            ch.txSelect();
            ch.basicPublish("", q, null, bytes("tx-rolled-back"));
            ch.txRollback();
            assertNull(ch.basicGet(q, true), "rolled-back publish must not appear in queue");

            ch.basicPublish("", q, null, bytes("tx-committed-1"));
            ch.basicPublish("", q, null, bytes("tx-committed-2"));
            ch.txCommit();

            GetResponse g1 = ch.basicGet(q, false);
            assertNotNull(g1);
            assertEquals("tx-committed-1", utf8(g1.getBody()));
            // Ack inside TX and commit
            ch.basicAck(g1.getEnvelope().getDeliveryTag(), false);
            ch.txCommit();

            GetResponse g2 = ch.basicGet(q, false);
            assertNotNull(g2);
            assertEquals("tx-committed-2", utf8(g2.getBody()));
            ch.basicAck(g2.getEnvelope().getDeliveryTag(), false);
            ch.txCommit();

            assertNull(ch.basicGet(q, true));
        }
    }

    @Test
    void testQosPrefetchNackMultipleAndRecover() throws Exception {
        try (Connection conn = openConnection("amqp-qos");
             Channel pubCh = conn.createChannel();
             Channel consCh = conn.createChannel()) {
            pubCh.confirmSelect();

            String q = CompatEnv.unique("q.qos");
            pubCh.queueDeclare(q, true, false, false, null);
            for (int i = 1; i <= 5; i++) {
                pubCh.basicPublish("", q, null, bytes("m-" + i));
            }
            pubCh.waitForConfirmsOrDie(5000);

            // Set prefetchCount=2 -> broker must stop delivering at 2 unacked messages
            consCh.basicQos(2);
            BlockingQueue<com.rabbitmq.client.Delivery> inbox = new LinkedBlockingQueue<>();
            String tag = consCh.basicConsume(q, false,
                    (consumerTag, delivery) -> inbox.add(delivery),
                    consumerTag -> {});

            com.rabbitmq.client.Delivery d1 = inbox.poll(5, TimeUnit.SECONDS);
            com.rabbitmq.client.Delivery d2 = inbox.poll(5, TimeUnit.SECONDS);
            assertNotNull(d1);
            assertNotNull(d2);
            assertNull(inbox.poll(250, TimeUnit.MILLISECONDS),
                    "basicQos(2) must prevent 3rd delivery while 2 messages remain unacked");

            // basicNack(multiple=true, requeue=true) requeues both d1 and d2
            consCh.basicNack(d2.getEnvelope().getDeliveryTag(), true, true);

            com.rabbitmq.client.Delivery r1 = inbox.poll(5, TimeUnit.SECONDS);
            com.rabbitmq.client.Delivery r2 = inbox.poll(5, TimeUnit.SECONDS);
            assertNotNull(r1);
            assertNotNull(r2);
            assertTrue(r1.getEnvelope().isRedeliver(), "nacked+requeued message 1 must have redeliver=true");
            assertTrue(r2.getEnvelope().isRedeliver(), "nacked+requeued message 2 must have redeliver=true");

            // Ack r1, leave r2 unacked, then call basicRecover(true) -> r2 must be redelivered
            consCh.basicAck(r1.getEnvelope().getDeliveryTag(), false);
            // Consume next prefetched item (since 1 slot freed)
            com.rabbitmq.client.Delivery d3 = inbox.poll(5, TimeUnit.SECONDS);
            assertNotNull(d3);

            consCh.basicRecover(true);
            Set<String> recovered = ConcurrentHashMap.newKeySet();
            com.rabbitmq.client.Delivery rec1 = inbox.poll(5, TimeUnit.SECONDS);
            com.rabbitmq.client.Delivery rec2 = inbox.poll(5, TimeUnit.SECONDS);
            assertNotNull(rec1);
            assertNotNull(rec2);
            assertTrue(rec1.getEnvelope().isRedeliver());
            assertTrue(rec2.getEnvelope().isRedeliver());
            recovered.add(utf8(rec1.getBody()));
            recovered.add(utf8(rec2.getBody()));
            assertTrue(recovered.contains(utf8(r2.getBody())), "basicRecover(true) must redeliver unacked r2");
            assertTrue(recovered.contains(utf8(d3.getBody())), "basicRecover(true) must redeliver unacked d3");

            consCh.basicAck(rec2.getEnvelope().getDeliveryTag(), true);
            consCh.basicCancel(tag);
        }
    }

    @Test
    void testQuorumQueueDeliveryLimitToDlx() throws Exception {
        try (Connection conn = openConnection("amqp-quorum");
             Channel ch = conn.createChannel()) {
            ch.confirmSelect();

            String dlx = CompatEnv.unique("ex.quorum.dlx");
            String dlq = CompatEnv.unique("q.quorum.dlq");
            String quorumQ = CompatEnv.unique("q.quorum.main");

            ch.exchangeDeclare(dlx, BuiltinExchangeType.DIRECT, true);
            ch.queueDeclare(dlq, true, false, false, null);
            ch.queueBind(dlq, dlx, "poison");

            Map<String, Object> args = Map.of(
                    "x-queue-type", "quorum",
                    "x-delivery-limit", 2,
                    "x-dead-letter-exchange", dlx,
                    "x-dead-letter-routing-key", "poison"
            );
            ch.queueDeclare(quorumQ, true, false, false, args);

            ch.basicPublish("", quorumQ, null, bytes("poison-pill"));
            ch.waitForConfirmsOrDie(5000);

            // Delivery 1 -> requeue
            GetResponse g1 = ch.basicGet(quorumQ, false);
            assertNotNull(g1);
            assertEquals("poison-pill", utf8(g1.getBody()));
            ch.basicNack(g1.getEnvelope().getDeliveryTag(), false, true);

            // Delivery 2 -> x-delivery-count must be 1 -> requeue exceeds x-delivery-limit=2 -> DLX!
            GetResponse g2 = pollBasicGet(ch, quorumQ, false, 3000);
            assertNotNull(g2, "first requeue should still redeliver under x-delivery-limit=2");
            assertNotNull(g2.getProps().getHeaders());
            assertEquals(1L, ((Number) g2.getProps().getHeaders().get("x-delivery-count")).longValue());
            ch.basicNack(g2.getEnvelope().getDeliveryTag(), false, true);

            // Should now be dead-lettered (not in quorumQ)
            assertNull(pollBasicGet(ch, quorumQ, true, 250), "quorum queue must not redeliver past x-delivery-limit");
            GetResponse dead = pollBasicGet(ch, dlq, true, 3000);
            assertNotNull(dead, "poison message exceeding x-delivery-limit must land in DLQ");
            assertEquals("poison-pill", utf8(dead.getBody()));
        }
    }

    @Test
    void testStreamQueueNonDestructiveReplay() throws Exception {
        try (Connection conn = openConnection("amqp-stream-q");
             Channel pubCh = conn.createChannel()) {
            pubCh.confirmSelect();

            String streamQ = CompatEnv.unique("q.stream.amqp");
            pubCh.queueDeclare(streamQ, true, false, false, Map.of("x-queue-type", "stream"));

            List<String> expected = List.of("stream-0", "stream-1", "stream-2");
            for (String body : expected) {
                pubCh.basicPublish("", streamQ, null, bytes(body));
            }
            pubCh.waitForConfirmsOrDie(5000);

            // Consumer 1 reads from x-stream-offset=first and acks all 3
            List<String> firstPass = consumeStreamFromFirst(conn, streamQ, 3);
            assertEquals(expected, firstPass);

            // Consumer 2 replays the exact same 3 messages non-destructively from x-stream-offset=first
            List<String> secondPass = consumeStreamFromFirst(conn, streamQ, 3);
            assertEquals(expected, secondPass, "AMQP stream queue must replay non-destructively from offset=first");
        }
    }

    private static List<String> consumeStreamFromFirst(Connection conn, String queue, int expectedCount)
            throws Exception {
        List<String> received = new CopyOnWriteArrayList<>();
        CountDownLatch latch = new CountDownLatch(expectedCount);
        try (Channel ch = conn.createChannel()) {
            ch.basicQos(10);
            String tag = ch.basicConsume(queue, false, Map.of("x-stream-offset", "first"),
                    (consumerTag, delivery) -> {
                        received.add(utf8(delivery.getBody()));
                        ch.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                        latch.countDown();
                    },
                    consumerTag -> {});
            assertTrue(latch.await(5, TimeUnit.SECONDS), "stream queue consumer timed out, got=" + received);
            ch.basicCancel(tag);
        }
        return received;
    }

    @Test
    void testSingleActiveConsumerFailover() throws Exception {
        try (Connection conn = openConnection("amqp-sac");
             Channel pubCh = conn.createChannel();
             Channel chA = conn.createChannel();
             Channel chB = conn.createChannel()) {
            pubCh.confirmSelect();

            String q = CompatEnv.unique("q.sac");
            pubCh.queueDeclare(q, true, false, false, Map.of("x-single-active-consumer", true));

            List<String> gotA = new CopyOnWriteArrayList<>();
            List<String> gotB = new CopyOnWriteArrayList<>();
            CountDownLatch phase1 = new CountDownLatch(3);
            CountDownLatch phase2 = new CountDownLatch(3);

            String tagA = chA.basicConsume(q, true, (ct, d) -> {
                gotA.add(utf8(d.getBody()));
                phase1.countDown();
            }, ct -> {});
            String tagB = chB.basicConsume(q, true, (ct, d) -> {
                gotB.add(utf8(d.getBody()));
                phase2.countDown();
            }, ct -> {});

            for (int i = 1; i <= 3; i++) {
                pubCh.basicPublish("", q, null, bytes("phase1-" + i));
            }
            pubCh.waitForConfirmsOrDie(5000);

            assertTrue(phase1.await(5, TimeUnit.SECONDS), "active consumer A must receive phase 1");
            Thread.sleep(150);
            assertEquals(List.of("phase1-1", "phase1-2", "phase1-3"), gotA);
            assertTrue(gotB.isEmpty(), "standby consumer B must receive 0 messages while A is active, got=" + gotB);

            // Cancel consumer A -> B becomes active immediately
            chA.basicCancel(tagA);

            for (int i = 1; i <= 3; i++) {
                pubCh.basicPublish("", q, null, bytes("phase2-" + i));
            }
            pubCh.waitForConfirmsOrDie(5000);

            assertTrue(phase2.await(5, TimeUnit.SECONDS), "consumer B must take over after consumer A cancels");
            assertEquals(List.of("phase2-1", "phase2-2", "phase2-3"), gotB);
            chB.basicCancel(tagB);
        }
    }

    @Test
    void testDirectReplyToRpcRoundTrip() throws Exception {
        try (Connection conn = openConnection("amqp-rpc");
             Channel serverCh = conn.createChannel();
             Channel clientCh = conn.createChannel()) {

            String rpcQueue = CompatEnv.unique("q.rpc");
            serverCh.queueDeclare(rpcQueue, false, false, true, null);

            // RPC server consumes requests and replies to default exchange with routingKey = replyTo
            String srvTag = serverCh.basicConsume(rpcQueue, true, (ct, delivery) -> {
                String replyTo = delivery.getProperties().getReplyTo();
                String corrId = delivery.getProperties().getCorrelationId();
                String reqBody = utf8(delivery.getBody());
                AMQP.BasicProperties replyProps = new AMQP.BasicProperties.Builder()
                        .correlationId(corrId)
                        .build();
                serverCh.basicPublish("", replyTo, replyProps, bytes("pong:" + reqBody));
            }, ct -> {});

            // Client consumes pseudo-queue amq.rabbitmq.reply-to with autoAck=true
            CompletableFuture<com.rabbitmq.client.Delivery> replyFuture = new CompletableFuture<>();
            String clientTag = clientCh.basicConsume("amq.rabbitmq.reply-to", true,
                    (ct, delivery) -> replyFuture.complete(delivery),
                    ct -> {});

            String corrId = CompatEnv.unique("corr");
            AMQP.BasicProperties reqProps = new AMQP.BasicProperties.Builder()
                    .replyTo("amq.rabbitmq.reply-to")
                    .correlationId(corrId)
                    .build();
            clientCh.basicPublish("", rpcQueue, reqProps, bytes("ping-rpc"));

            com.rabbitmq.client.Delivery reply = replyFuture.get(5, TimeUnit.SECONDS);
            assertEquals("pong:ping-rpc", utf8(reply.getBody()));
            assertEquals(corrId, reply.getProperties().getCorrelationId());

            clientCh.basicCancel(clientTag);
            serverCh.basicCancel(srvTag);
        }
    }

    @Test
    void testQueueTtlAndPerMessageExpirationToDlx() throws Exception {
        try (Connection conn = openConnection("amqp-ttl");
             Channel ch = conn.createChannel()) {
            ch.confirmSelect();

            String dlx = CompatEnv.unique("ex.ttl.dlx");
            String dlq = CompatEnv.unique("q.ttl.dlq");
            ch.exchangeDeclare(dlx, BuiltinExchangeType.DIRECT, true);
            ch.queueDeclare(dlq, true, false, false, null);
            ch.queueBind(dlq, dlx, "ttl-expired");

            // 1. Queue-level x-message-ttl=200ms
            String qTtl = CompatEnv.unique("q.ttl.queue");
            ch.queueDeclare(qTtl, true, false, false, Map.of(
                    "x-message-ttl", 200,
                    "x-dead-letter-exchange", dlx,
                    "x-dead-letter-routing-key", "ttl-expired"
            ));
            ch.basicPublish("", qTtl, null, bytes("expired-by-queue-ttl"));

            // 2. Per-message expiration="200"
            String qMsgTtl = CompatEnv.unique("q.ttl.permsg");
            ch.queueDeclare(qMsgTtl, true, false, false, Map.of(
                    "x-dead-letter-exchange", dlx,
                    "x-dead-letter-routing-key", "ttl-expired"
            ));
            ch.basicPublish("", qMsgTtl,
                    new AMQP.BasicProperties.Builder().expiration("200").build(),
                    bytes("expired-by-msg-ttl"));
            ch.waitForConfirmsOrDie(5000);

            Set<String> expiredBodies = ConcurrentHashMap.newKeySet();
            long deadline = System.currentTimeMillis() + 4000;
            while (expiredBodies.size() < 2 && System.currentTimeMillis() < deadline) {
                GetResponse gr = ch.basicGet(dlq, true);
                if (gr != null) {
                    expiredBodies.add(utf8(gr.getBody()));
                    @SuppressWarnings("unchecked")
                    List<Map<String, Object>> xDeath = (List<Map<String, Object>>) gr.getProps().getHeaders().get("x-death");
                    assertNotNull(xDeath);
                    assertEquals("expired", String.valueOf(xDeath.get(0).get("reason")));
                } else {
                    Thread.sleep(40);
                }
            }
            assertEquals(Set.of("expired-by-queue-ttl", "expired-by-msg-ttl"), expiredBodies);
        }
    }

    @Test
    void testQueueOverflowDropHeadAndRejectPublish() throws Exception {
        try (Connection conn = openConnection("amqp-overflow");
             Channel ch = conn.createChannel()) {
            ch.confirmSelect();

            // 1. drop-head retains newest 2 messages
            String dropQ = CompatEnv.unique("q.overflow.drop");
            ch.queueDeclare(dropQ, true, false, false, Map.of(
                    "x-max-length", 2,
                    "x-overflow", "drop-head"
            ));
            for (int i = 1; i <= 4; i++) {
                ch.basicPublish("", dropQ, null, bytes("drop-" + i));
            }
            ch.waitForConfirmsOrDie(5000);

            List<String> kept = new ArrayList<>();
            GetResponse r;
            while ((r = ch.basicGet(dropQ, true)) != null) {
                kept.add(utf8(r.getBody()));
            }
            assertEquals(List.of("drop-3", "drop-4"), kept);

            // 2. reject-publish NACKs the 3rd publish when queue is full at 2
            String rejQ = CompatEnv.unique("q.overflow.reject");
            ch.queueDeclare(rejQ, true, false, false, Map.of(
                    "x-max-length", 2,
                    "x-overflow", "reject-publish"
            ));
            ch.basicPublish("", rejQ, null, bytes("keep-1"));
            ch.basicPublish("", rejQ, null, bytes("keep-2"));
            assertTrue(ch.waitForConfirms(5000), "first 2 messages under x-max-length=2 must be ACKed");

            ch.basicPublish("", rejQ, null, bytes("overflow-3"));
            assertFalse(ch.waitForConfirms(5000),
                    "3rd message exceeding x-overflow=reject-publish must be NACKed by publisher confirms");

            List<String> keptRej = new ArrayList<>();
            while ((r = ch.basicGet(rejQ, true)) != null) {
                keptRej.add(utf8(r.getBody()));
            }
            assertEquals(List.of("keep-1", "keep-2"), keptRej);
        }
    }

    @Test
    void testChannelErrorsExclusivePassivePrecondition() throws Exception {
        String exclQ = CompatEnv.unique("q.excl");
        String missingQ = CompatEnv.unique("q.missing");
        String precondQ = CompatEnv.unique("q.precond");

        try (Connection conn1 = openConnection("amqp-err-1");
             Connection conn2 = openConnection("amqp-err-2")) {

            // 1. Exclusive lock -> 405 RESOURCE_LOCKED on second connection
            Channel ownerCh = conn1.createChannel();
            ownerCh.queueDeclare(exclQ, false, true, false, null);

            Channel intruderCh = conn2.createChannel();
            IOException exclErr = assertThrows(IOException.class, () -> intruderCh.basicGet(exclQ, true));
            assertChannelReplyCode(exclErr, 405);

            // 2. Passive declare on non-existent queue -> 404 NOT_FOUND
            Channel passiveCh = conn2.createChannel();
            IOException notFoundErr = assertThrows(IOException.class, () -> passiveCh.queueDeclarePassive(missingQ));
            assertChannelReplyCode(notFoundErr, 404);

            // 3. Redeclare with mismatched attributes -> 406 PRECONDITION_FAILED
            Channel setupCh = conn1.createChannel();
            setupCh.queueDeclare(precondQ, true, false, false, Map.of("x-max-length", 10));

            Channel mismatchCh = conn2.createChannel();
            IOException precondErr = assertThrows(IOException.class,
                    () -> mismatchCh.queueDeclare(precondQ, true, false, false, Map.of("x-max-length", 99)));
            assertChannelReplyCode(precondErr, 406);
        }
    }

    @Test
    void testPurgeDeleteLargeMultiFrameBodyAndAuthFailure() throws Exception {
        try (Connection conn = openConnection("amqp-ops");
             Channel ch = conn.createChannel()) {
            ch.confirmSelect();

            // 1. queuePurge & queueDelete
            String q = CompatEnv.unique("q.purge.del");
            ch.queueDeclare(q, true, false, false, null);
            for (int i = 0; i < 4; i++) {
                ch.basicPublish("", q, null, bytes("purge-" + i));
            }
            ch.waitForConfirmsOrDie(5000);

            AMQP.Queue.PurgeOk purgeOk = ch.queuePurge(q);
            assertEquals(4, purgeOk.getMessageCount());
            assertNull(ch.basicGet(q, true));

            ch.queueDelete(q);
            Channel checkCh = conn.createChannel();
            IOException deletedErr = assertThrows(IOException.class, () -> checkCh.queueDeclarePassive(q));
            assertChannelReplyCode(deletedErr, 404);
            if (checkCh.isOpen()) {
                checkCh.close();
            }

            // 2. Large 200 KiB multi-frame body (> 128 KiB frame_max)
            String bigQ = CompatEnv.unique("q.bigframe");
            ch.queueDeclare(bigQ, true, false, false, null);
            byte[] payload = new byte[200 * 1024];
            for (int i = 0; i < payload.length; i++) {
                payload[i] = (byte) ((i * 31 + 17) & 0xFF);
            }
            ch.basicPublish("", bigQ, null, payload);
            ch.waitForConfirmsOrDie(5000);

            GetResponse bigResp = ch.basicGet(bigQ, true);
            assertNotNull(bigResp);
            assertArrayEquals(payload, bigResp.getBody(), "200 KiB multi-frame body must round-trip byte-for-byte");
        }

        // 3. Wrong password must fail with AuthenticationFailureException
        ConnectionFactory badFactory = newFactory("guest", "definitely-wrong-password");
        assertThrows(AuthenticationFailureException.class, () -> {
            try (Connection ignored = badFactory.newConnection("amqp-bad-auth")) {
                fail("Connection with invalid password must not succeed");
            }
        });
    }

    private static int drainCount(Channel ch, String queue) throws IOException {
        int count = 0;
        while (ch.basicGet(queue, true) != null) {
            count++;
        }
        return count;
    }

    private static void assertChannelReplyCode(IOException ex, int expectedReplyCode) {
        Throwable cause = ex.getCause();
        assertInstanceOf(ShutdownSignalException.class, cause, "expected ShutdownSignalException cause, got " + ex);
        ShutdownSignalException sig = (ShutdownSignalException) cause;
        assertInstanceOf(AMQP.Channel.Close.class, sig.getReason(), "expected AMQP.Channel.Close reason");
        AMQP.Channel.Close close = (AMQP.Channel.Close) sig.getReason();
        assertEquals(expectedReplyCode, close.getReplyCode(),
                "expected AMQP reply code " + expectedReplyCode + " but got " + close.getReplyCode() + " (" + close.getReplyText() + ")");
    }
}
