package io.rustmq.compat;

import org.apache.rocketmq.client.QueryResult;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.MessageSelector;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.ConsumeOrderlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.consumer.listener.MessageListenerOrderly;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.LocalTransactionState;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.client.producer.TransactionListener;
import org.apache.rocketmq.client.producer.TransactionMQProducer;
import org.apache.rocketmq.client.producer.selector.SelectMessageQueueByHash;
import org.apache.rocketmq.client.utils.MessageUtil;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.protocol.heartbeat.MessageModel;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Comprehensive Apache RocketMQ 4.x compatibility suite using the official
 * {@code org.apache.rocketmq:rocketmq-client:4.9.8} Java SDK.
 */
class RocketMq4xCompatTest {

    static {
        // Must execute before any RocketMQ 4.x LocalFileOffsetStore class initializes.
        CompatEnv.ensureInitialized();
    }

    private static DefaultMQProducer newProducer(String groupPrefix) throws Exception {
        DefaultMQProducer producer = new DefaultMQProducer(CompatEnv.unique(groupPrefix));
        producer.setNamesrvAddr(CompatEnv.namesrvAddr());
        producer.setInstanceName(CompatEnv.unique("pinst"));
        producer.setPollNameServerInterval(500);
        producer.setHeartbeatBrokerInterval(500);
        producer.start();
        return producer;
    }

    private static DefaultMQPushConsumer newPushConsumer(String groupName) {
        DefaultMQPushConsumer consumer = new DefaultMQPushConsumer(groupName);
        consumer.setNamesrvAddr(CompatEnv.namesrvAddr());
        consumer.setInstanceName(CompatEnv.unique("cinst"));
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        consumer.setPollNameServerInterval(500);
        consumer.setHeartbeatBrokerInterval(500);
        return consumer;
    }

    private static String utf8(byte[] data) {
        return new String(data, StandardCharsets.UTF_8);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void testSyncAsyncOneWaySendAndClusteringPushConsumer() throws Exception {
        String topic = CompatEnv.unique("rmq4_modes");
        DefaultMQProducer producer = newProducer("pg_modes");
        try {
            // 1. Sync send
            SendResult syncRes = producer.send(new Message(topic, "TagMode", bytes("mode-sync")));
            assertEquals(SendStatus.SEND_OK, syncRes.getSendStatus());

            // 2. Async send with SendCallback
            CompletableFuture<SendResult> asyncFuture = new CompletableFuture<>();
            producer.send(new Message(topic, "TagMode", bytes("mode-async")), new SendCallback() {
                @Override
                public void onSuccess(SendResult sendResult) {
                    asyncFuture.complete(sendResult);
                }

                @Override
                public void onException(Throwable e) {
                    asyncFuture.completeExceptionally(e);
                }
            });
            SendResult asyncRes = asyncFuture.get(5, TimeUnit.SECONDS);
            assertEquals(SendStatus.SEND_OK, asyncRes.getSendStatus());

            // 3. OneWay send
            producer.sendOneway(new Message(topic, "TagMode", bytes("mode-oneway")));
        } finally {
            producer.shutdown();
        }

        Set<String> received = ConcurrentHashMap.newKeySet();
        CountDownLatch latch = new CountDownLatch(3);
        DefaultMQPushConsumer consumer = newPushConsumer(CompatEnv.unique("cg_modes"));
        consumer.setMessageModel(MessageModel.CLUSTERING);
        consumer.subscribe(topic, "*");
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
            for (MessageExt ext : msgs) {
                if (received.add(utf8(ext.getBody()))) {
                    latch.countDown();
                }
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        consumer.start();
        try {
            assertTrue(latch.await(15, TimeUnit.SECONDS), "expected sync+async+oneway msgs, got=" + received);
            assertEquals(Set.of("mode-sync", "mode-async", "mode-oneway"), received);
        } finally {
            consumer.shutdown();
        }
    }

    @Test
    void testBatchSendAndLargeCompressedMessage() throws Exception {
        String topic = CompatEnv.unique("rmq4_batch_big");
        // Build a 12 KiB compressible payload (> 4 KiB default compressMsgBodyOverHowmuch, > 8 KiB)
        StringBuilder sb = new StringBuilder(12 * 1024);
        for (int i = 0; i < 512; i++) {
            sb.append("rustmq-large-compressed-line-").append(i).append(';');
        }
        String largePayload = sb.toString();
        assertTrue(largePayload.length() > 8192);

        DefaultMQProducer producer = newProducer("pg_batch_big");
        try {
            List<Message> batch = List.of(
                    new Message(topic, "TagBatch", bytes("batch-1")),
                    new Message(topic, "TagBatch", bytes("batch-2")),
                    new Message(topic, "TagBatch", bytes("batch-3")),
                    new Message(topic, "TagBatch", bytes("batch-4"))
            );
            SendResult batchRes = producer.send(batch);
            assertEquals(SendStatus.SEND_OK, batchRes.getSendStatus());

            Message bigMsg = new Message(topic, "TagBig", bytes(largePayload));
            SendResult bigRes = producer.send(bigMsg);
            assertEquals(SendStatus.SEND_OK, bigRes.getSendStatus());
        } finally {
            producer.shutdown();
        }

        Set<String> received = ConcurrentHashMap.newKeySet();
        CountDownLatch latch = new CountDownLatch(5);
        DefaultMQPushConsumer consumer = newPushConsumer(CompatEnv.unique("cg_batch_big"));
        consumer.subscribe(topic, "*");
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
            for (MessageExt ext : msgs) {
                if (received.add(utf8(ext.getBody()))) {
                    latch.countDown();
                }
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        consumer.start();
        try {
            assertTrue(latch.await(15, TimeUnit.SECONDS), "batch+large consumer timed out, got count=" + received.size());
            assertTrue(received.containsAll(List.of("batch-1", "batch-2", "batch-3", "batch-4")));
            assertTrue(received.contains(largePayload), "12 KiB compressed message must decompress intact");
        } finally {
            consumer.shutdown();
        }
    }

    @Test
    void testTagFilteringSingleOrWildcardAndExclusion() throws Exception {
        String topic = CompatEnv.unique("rmq4_tags");
        DefaultMQProducer producer = newProducer("pg_tags");
        try {
            for (String tag : List.of("TagA", "TagB", "TagC", "TagD")) {
                SendResult sr = producer.send(new Message(topic, tag, bytes("body-" + tag)));
                assertEquals(SendStatus.SEND_OK, sr.getSendStatus());
            }
        } finally {
            producer.shutdown();
        }

        // 1. Single tag: TagA
        Set<String> singleGot = consumeWithTag(topic, "TagA", 1);
        assertEquals(Set.of("body-TagA"), singleGot);

        // 2. Tag OR expression: TagA || TagB (must exclude TagC & TagD)
        Set<String> orGot = consumeWithTag(topic, "TagA || TagB", 2);
        assertEquals(Set.of("body-TagA", "body-TagB"), orGot);

        // 3. Wildcard: *
        Set<String> allGot = consumeWithTag(topic, "*", 4);
        assertEquals(Set.of("body-TagA", "body-TagB", "body-TagC", "body-TagD"), allGot);
    }

    private static Set<String> consumeWithTag(String topic, String subExpr, int expected) throws Exception {
        Set<String> got = ConcurrentHashMap.newKeySet();
        CountDownLatch latch = new CountDownLatch(expected);
        DefaultMQPushConsumer consumer = newPushConsumer(CompatEnv.unique("cg_tag"));
        consumer.subscribe(topic, subExpr);
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
            for (MessageExt ext : msgs) {
                if (got.add(utf8(ext.getBody()))) {
                    latch.countDown();
                }
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        consumer.start();
        try {
            assertTrue(latch.await(15, TimeUnit.SECONDS),
                    "tag filter '" + subExpr + "' timed out, got=" + got);
            Thread.sleep(300);
        } finally {
            consumer.shutdown();
        }
        return got;
    }

    @Test
    void testSql92RichFiltering() throws Exception {
        String topic = CompatEnv.unique("rmq4_sql92");
        DefaultMQProducer producer = newProducer("pg_sql92");
        try {
            // m1: matches first branch (score=85 in [75,95], BETWEEN 80..95, region IN ('cn','eu'), tier IS NOT NULL, NOT blocked)
            Message m1 = new Message(topic, "TagS", bytes("sql-match-branch1"));
            m1.putUserProperty("score", "85");
            m1.putUserProperty("region", "cn");
            m1.putUserProperty("tier", "gold");
            m1.putUserProperty("blocked", "no");

            // m2: matches OR branch (region = 'us')
            Message m2 = new Message(topic, "TagS", bytes("sql-match-or-us"));
            m2.putUserProperty("score", "40");
            m2.putUserProperty("region", "us");
            m2.putUserProperty("blocked", "yes");

            // m3: fails NOT (blocked = 'yes')
            Message m3 = new Message(topic, "TagS", bytes("sql-fail-not"));
            m3.putUserProperty("score", "90");
            m3.putUserProperty("region", "eu");
            m3.putUserProperty("tier", "silver");
            m3.putUserProperty("blocked", "yes");

            // m4: fails tier IS NOT NULL
            Message m4 = new Message(topic, "TagS", bytes("sql-fail-null"));
            m4.putUserProperty("score", "88");
            m4.putUserProperty("region", "cn");
            m4.putUserProperty("blocked", "no");

            // m5: fails BETWEEN 80 AND 95 (score=75 >= 75, <= 95, but outside 80..95)
            Message m5 = new Message(topic, "TagS", bytes("sql-fail-between"));
            m5.putUserProperty("score", "75");
            m5.putUserProperty("region", "eu");
            m5.putUserProperty("tier", "gold");
            m5.putUserProperty("blocked", "no");

            // m6: fails region IN ('cn','eu')
            Message m6 = new Message(topic, "TagS", bytes("sql-fail-in"));
            m6.putUserProperty("score", "90");
            m6.putUserProperty("region", "jp");
            m6.putUserProperty("tier", "gold");
            m6.putUserProperty("blocked", "no");

            for (Message m : List.of(m1, m2, m3, m4, m5, m6)) {
                assertEquals(SendStatus.SEND_OK, producer.send(m).getSendStatus());
            }
        } finally {
            producer.shutdown();
        }

        String sql = "((score >= 75 AND score <= 95) AND (score BETWEEN 80 AND 95) "
                + "AND region IN ('cn', 'eu') AND tier IS NOT NULL AND NOT (blocked = 'yes')) "
                + "OR region = 'us'";

        Set<String> got = ConcurrentHashMap.newKeySet();
        CountDownLatch latch = new CountDownLatch(2);
        DefaultMQPushConsumer consumer = newPushConsumer(CompatEnv.unique("cg_sql92"));
        consumer.subscribe(topic, MessageSelector.bySql(sql));
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
            for (MessageExt ext : msgs) {
                if (got.add(utf8(ext.getBody()))) {
                    latch.countDown();
                }
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        consumer.start();
        try {
            assertTrue(latch.await(15, TimeUnit.SECONDS), "SQL92 consumer timed out, got=" + got);
            Thread.sleep(300);
            assertEquals(Set.of("sql-match-branch1", "sql-match-or-us"), got,
                    "SQL92 rich filter must match exact subset with zero leaks");
        } finally {
            consumer.shutdown();
        }
    }

    @Test
    void testDelayLevel1Delivery() throws Exception {
        String topic = CompatEnv.unique("rmq4_delay");
        long sendTs;
        DefaultMQProducer producer = newProducer("pg_delay");
        try {
            Message msg = new Message(topic, "TagDelay", bytes("delay-level-1"));
            msg.setDelayTimeLevel(1); // 1s in rustmq.compat.toml
            sendTs = System.currentTimeMillis();
            assertEquals(SendStatus.SEND_OK, producer.send(msg).getSendStatus());
        } finally {
            producer.shutdown();
        }

        CompletableFuture<Long> elapsedFuture = new CompletableFuture<>();
        DefaultMQPushConsumer consumer = newPushConsumer(CompatEnv.unique("cg_delay"));
        consumer.subscribe(topic, "*");
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
            for (MessageExt ext : msgs) {
                if ("delay-level-1".equals(utf8(ext.getBody()))) {
                    elapsedFuture.complete(System.currentTimeMillis() - sendTs);
                }
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        consumer.start();
        try {
            long elapsed = elapsedFuture.get(15, TimeUnit.SECONDS);
            assertTrue(elapsed >= 750, "delayTimeLevel=1 (1s) delivered too early: " + elapsed + "ms");
        } finally {
            consumer.shutdown();
        }
    }

    @Test
    void testOrderlySendAndOrderlyConsumerStrictPerKeySequence() throws Exception {
        String topic = CompatEnv.unique("rmq4_orderly");
        List<String> keys = List.of("order-A", "order-B", "order-C");
        int stepsPerKey = 6;

        DefaultMQProducer producer = newProducer("pg_orderly");
        try {
            SelectMessageQueueByHash selector = new SelectMessageQueueByHash();
            for (int step = 0; step < stepsPerKey; step++) {
                for (String key : keys) {
                    Message msg = new Message(topic, "TagOrd", key, bytes(key + ":" + step));
                    SendResult sr = producer.send(msg, selector, key);
                    assertEquals(SendStatus.SEND_OK, sr.getSendStatus());
                }
            }
        } finally {
            producer.shutdown();
        }

        Map<String, List<Integer>> observed = new ConcurrentHashMap<>();
        for (String key : keys) {
            observed.put(key, new CopyOnWriteArrayList<>());
        }
        CountDownLatch latch = new CountDownLatch(keys.size() * stepsPerKey);

        DefaultMQPushConsumer consumer = newPushConsumer(CompatEnv.unique("cg_orderly"));
        consumer.setConsumeThreadMin(4);
        consumer.setConsumeThreadMax(4);
        consumer.subscribe(topic, "*");
        consumer.registerMessageListener((MessageListenerOrderly) (msgs, ctx) -> {
            ctx.setAutoCommit(true);
            for (MessageExt ext : msgs) {
                String[] parts = utf8(ext.getBody()).split(":");
                String key = parts[0];
                int step = Integer.parseInt(parts[1]);
                observed.get(key).add(step);
                latch.countDown();
            }
            return ConsumeOrderlyStatus.SUCCESS;
        });
        consumer.start();
        try {
            assertTrue(latch.await(15, TimeUnit.SECONDS), "orderly consumer timed out, observed=" + observed);
            List<Integer> expectedSeq = List.of(0, 1, 2, 3, 4, 5);
            for (String key : keys) {
                assertEquals(expectedSeq, observed.get(key),
                        "MessageListenerOrderly must preserve strict FIFO per-key order for " + key);
            }
        } finally {
            consumer.shutdown();
        }
    }

    @Test
    void testTransaction2pcImmediateCommitAndRollback() throws Exception {
        String topic = CompatEnv.unique("rmq4_tx_imm");
        TransactionMQProducer txProducer = new TransactionMQProducer(CompatEnv.unique("pg_tx_imm"));
        txProducer.setNamesrvAddr(CompatEnv.namesrvAddr());
        txProducer.setInstanceName(CompatEnv.unique("txinst"));
        txProducer.setPollNameServerInterval(500);
        txProducer.setHeartbeatBrokerInterval(500);
        txProducer.setTransactionListener(new TransactionListener() {
            @Override
            public LocalTransactionState executeLocalTransaction(Message msg, Object arg) {
                return "COMMIT".equals(arg)
                        ? LocalTransactionState.COMMIT_MESSAGE
                        : LocalTransactionState.ROLLBACK_MESSAGE;
            }

            @Override
            public LocalTransactionState checkLocalTransaction(MessageExt msg) {
                return LocalTransactionState.ROLLBACK_MESSAGE;
            }
        });
        txProducer.start();
        try {
            txProducer.sendMessageInTransaction(new Message(topic, "TagTx", bytes("tx-rb")), "ROLLBACK");
            txProducer.sendMessageInTransaction(new Message(topic, "TagTx", bytes("tx-cm")), "COMMIT");
        } finally {
            txProducer.shutdown();
        }

        Set<String> got = ConcurrentHashMap.newKeySet();
        CountDownLatch latch = new CountDownLatch(1);
        DefaultMQPushConsumer consumer = newPushConsumer(CompatEnv.unique("cg_tx_imm"));
        consumer.subscribe(topic, "*");
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
            for (MessageExt ext : msgs) {
                got.add(utf8(ext.getBody()));
                latch.countDown();
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        consumer.start();
        try {
            assertTrue(latch.await(15, TimeUnit.SECONDS), "tx consumer timed out");
            Thread.sleep(300);
            assertEquals(Set.of("tx-cm"), got, "only committed transaction message must be visible");
        } finally {
            consumer.shutdown();
        }
    }

    @Test
    void testTransaction2pcServerInitiatedCheckState() throws Exception {
        String topic = CompatEnv.unique("rmq4_tx_check");
        CountDownLatch checkInvoked = new CountDownLatch(1);
        AtomicReference<String> checkedBody = new AtomicReference<>();

        TransactionMQProducer txProducer = new TransactionMQProducer(CompatEnv.unique("pg_tx_chk"));
        txProducer.setNamesrvAddr(CompatEnv.namesrvAddr());
        txProducer.setInstanceName(CompatEnv.unique("txchkinst"));
        txProducer.setPollNameServerInterval(500);
        txProducer.setHeartbeatBrokerInterval(500);
        txProducer.setTransactionListener(new TransactionListener() {
            @Override
            public LocalTransactionState executeLocalTransaction(Message msg, Object arg) {
                // Deliberately return UNKNOW so broker must trigger CHECK_TRANSACTION_STATE callback
                return LocalTransactionState.UNKNOW;
            }

            @Override
            public LocalTransactionState checkLocalTransaction(MessageExt msg) {
                checkedBody.set(utf8(msg.getBody()));
                checkInvoked.countDown();
                return LocalTransactionState.COMMIT_MESSAGE;
            }
        });
        txProducer.start();

        CompletableFuture<String> delivered = new CompletableFuture<>();
        DefaultMQPushConsumer consumer = newPushConsumer(CompatEnv.unique("cg_tx_chk"));
        try {
            // Send UNKNOW half-message and keep txProducer alive so broker pushes CHECK_TRANSACTION_STATE (~6s)
            txProducer.sendMessageInTransaction(
                    new Message(topic, "TagChk", bytes("tx-server-checked")), null);

            consumer.subscribe(topic, "*");
            consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                for (MessageExt ext : msgs) {
                    delivered.complete(utf8(ext.getBody()));
                }
                return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
            });
            consumer.start();

            assertTrue(checkInvoked.await(20, TimeUnit.SECONDS),
                    "broker must invoke server-initiated CHECK_TRANSACTION_STATE callback");
            assertEquals("tx-server-checked", checkedBody.get());
            assertEquals("tx-server-checked", delivered.get(15, TimeUnit.SECONDS),
                    "message committed via CHECK_TRANSACTION_STATE must be delivered to consumer");
        } finally {
            consumer.shutdown();
            txProducer.shutdown();
        }
    }

    @Test
    void testConsumerRetryReconsumeLaterAndDlq() throws Exception {
        String topic = CompatEnv.unique("rmq4_retry");
        String group = CompatEnv.unique("cg_retry");

        DefaultMQProducer producer = newProducer("pg_retry");
        try {
            SendResult sr = producer.send(new Message(topic, "TagRetry", bytes("retry-then-dlq")));
            assertEquals(SendStatus.SEND_OK, sr.getSendStatus());
        } finally {
            producer.shutdown();
        }

        List<Integer> observedReconsumeTimes = new CopyOnWriteArrayList<>();
        CountDownLatch twoAttempts = new CountDownLatch(2);

        DefaultMQPushConsumer consumer = newPushConsumer(group);
        consumer.setMaxReconsumeTimes(1);
        consumer.subscribe(topic, "*");
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
            ctx.setDelayLevelWhenNextConsume(1); // 1s retry delay
            for (MessageExt ext : msgs) {
                if ("retry-then-dlq".equals(utf8(ext.getBody()))) {
                    observedReconsumeTimes.add(ext.getReconsumeTimes());
                    twoAttempts.countDown();
                }
            }
            return ConsumeConcurrentlyStatus.RECONSUME_LATER;
        });
        consumer.start();
        try {
            assertTrue(twoAttempts.await(15, TimeUnit.SECONDS),
                    "expected initial delivery + %RETRY% redelivery, observed=" + observedReconsumeTimes);
            // Allow 2nd RECONSUME_LATER (which exceeds maxReconsumeTimes=1) to flush into %DLQ%{group}
            Thread.sleep(400);
        } finally {
            consumer.shutdown();
        }

        assertTrue(observedReconsumeTimes.size() >= 2);
        assertEquals(0, observedReconsumeTimes.get(0), "initial delivery must have reconsumeTimes=0");
        assertTrue(observedReconsumeTimes.get(1) >= 1,
                "redelivery from %RETRY% must have reconsumeTimes >= 1, got=" + observedReconsumeTimes);

        // Verify message landed in %DLQ%{group}
        CompletableFuture<String> dlqBody = new CompletableFuture<>();
        DefaultMQPushConsumer dlqConsumer = newPushConsumer(CompatEnv.unique("cg_dlq_reader"));
        dlqConsumer.subscribe("%DLQ%" + group, "*");
        dlqConsumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
            for (MessageExt ext : msgs) {
                dlqBody.complete(utf8(ext.getBody()));
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        dlqConsumer.start();
        try {
            assertEquals("retry-then-dlq", dlqBody.get(15, TimeUnit.SECONDS),
                    "message exceeding maxReconsumeTimes=1 must land in %DLQ%{" + group + "}");
        } finally {
            dlqConsumer.shutdown();
        }
    }

    @Test
    void testSynchronousRequestReplyRoundTrip() throws Exception {
        String topic = CompatEnv.unique("rmq4_reqreply");

        DefaultMQProducer reqProducer = newProducer("pg_req");
        DefaultMQProducer replyProducer = newProducer("pg_reply");
        DefaultMQPushConsumer responder = newPushConsumer(CompatEnv.unique("cg_responder"));
        try {
            // Warmup message ensures topic route exists immediately on NameServer for responder rebalance
            assertEquals(SendStatus.SEND_OK,
                    reqProducer.send(new Message(topic, "TagWarmup", bytes("init"))).getSendStatus());

            CountDownLatch warmupSeen = new CountDownLatch(1);
            AtomicReference<Throwable> responderError = new AtomicReference<>();
            responder.subscribe(topic, "*");
            responder.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                for (MessageExt ext : msgs) {
                    if ("TagWarmup".equals(ext.getTags())) {
                        warmupSeen.countDown();
                        continue;
                    }
                    try {
                        Message replyMsg = MessageUtil.createReplyMessage(
                                ext, ("reply:" + utf8(ext.getBody())).getBytes(StandardCharsets.UTF_8));
                        replyProducer.send(replyMsg);
                    } catch (Throwable e) {
                        responderError.compareAndSet(null, e);
                    }
                }
                return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
            });
            responder.start();
            assertTrue(warmupSeen.await(10, TimeUnit.SECONDS), "responder did not finish warmup subscription");

            Message request = new Message(topic, "TagReq", bytes("hello-rpc-4x"));
            Message reply;
            try {
                reply = reqProducer.request(request, 5000);
            } catch (Exception e) {
                Throwable cause = responderError.get();
                if (cause != null) {
                    throw new AssertionError("Responder failed while creating/sending reply: " + cause.getMessage(), cause);
                }
                throw e;
            }
            assertNull(responderError.get(), () -> "Responder error: " + responderError.get());
            assertNotNull(reply, "synchronous producer.request() must receive reply via PUSH_REPLY_MESSAGE_TO_CLIENT");
            assertEquals("reply:hello-rpc-4x", utf8(reply.getBody()));
        } finally {
            responder.shutdown();
            replyProducer.shutdown();
            reqProducer.shutdown();
        }
    }

    @Test
    void testIndexFileQueryMessageAndViewMessage() throws Exception {
        String topic = CompatEnv.unique("rmq4_index");
        String key = CompatEnv.unique("idxkey");
        long startTs = System.currentTimeMillis() - 5000;

        DefaultMQProducer producer = newProducer("pg_index");
        try {
            Message msg = new Message(topic, "TagIdx", key, bytes("indexed-payload-4x"));
            msg.putUserProperty("env", "compat");
            SendResult sr = producer.send(msg);
            assertEquals(SendStatus.SEND_OK, sr.getSendStatus());
            assertNotNull(sr.getMsgId());

            // 1. queryMessage by key via HashIndexLog (IndexFile)
            QueryResult qr = producer.queryMessage(topic, key, 8, startTs, System.currentTimeMillis() + 5000);
            assertNotNull(qr);
            assertFalse(qr.getMessageList().isEmpty(), "queryMessage must locate message by key");
            MessageExt found = qr.getMessageList().get(0);
            assertEquals("indexed-payload-4x", utf8(found.getBody()));
            assertEquals("compat", found.getUserProperty("env"));

            // 2. viewMessage(topic, msgId) by UNIQ_KEY / offsetMsgId
            MessageExt viewed = producer.viewMessage(topic, sr.getMsgId());
            assertNotNull(viewed, "viewMessage(topic, msgId) must return stored message");
            assertEquals("indexed-payload-4x", utf8(viewed.getBody()));
            assertEquals("compat", viewed.getUserProperty("env"));
        } finally {
            producer.shutdown();
        }
    }

    @Test
    void testBroadcastingModeTwoConsumersReceiveAll() throws Exception {
        String topic = CompatEnv.unique("rmq4_bcast");
        String sharedGroup = CompatEnv.unique("cg_bcast_shared");
        List<String> expected = List.of("bc-0", "bc-1", "bc-2", "bc-3");

        DefaultMQProducer producer = newProducer("pg_bcast");
        try {
            for (String body : expected) {
                assertEquals(SendStatus.SEND_OK,
                        producer.send(new Message(topic, "TagBC", bytes(body))).getSendStatus());
            }
        } finally {
            producer.shutdown();
        }

        Set<String> got1 = ConcurrentHashMap.newKeySet();
        Set<String> got2 = ConcurrentHashMap.newKeySet();
        CountDownLatch latch1 = new CountDownLatch(expected.size());
        CountDownLatch latch2 = new CountDownLatch(expected.size());

        // Two distinct consumer instances in the SAME consumer group with BROADCASTING mode
        DefaultMQPushConsumer c1 = newPushConsumer(sharedGroup);
        c1.setMessageModel(MessageModel.BROADCASTING);
        c1.subscribe(topic, "*");
        c1.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
            for (MessageExt ext : msgs) {
                if (got1.add(utf8(ext.getBody()))) {
                    latch1.countDown();
                }
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });

        DefaultMQPushConsumer c2 = newPushConsumer(sharedGroup);
        c2.setMessageModel(MessageModel.BROADCASTING);
        c2.subscribe(topic, "*");
        c2.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
            for (MessageExt ext : msgs) {
                if (got2.add(utf8(ext.getBody()))) {
                    latch2.countDown();
                }
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });

        c1.start();
        c2.start();
        try {
            assertTrue(latch1.await(15, TimeUnit.SECONDS), "broadcast consumer 1 timed out, got=" + got1);
            assertTrue(latch2.await(15, TimeUnit.SECONDS), "broadcast consumer 2 timed out, got=" + got2);
            assertEquals(Set.copyOf(expected), got1);
            assertEquals(Set.copyOf(expected), got2);
        } finally {
            c1.shutdown();
            c2.shutdown();
        }
    }
}
