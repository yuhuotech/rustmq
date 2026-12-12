package io.rustmq.compat;

import com.rabbitmq.client.*;
import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.FilterExpressionType;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumer;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.MessageSelector;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.ConsumeOrderlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.consumer.listener.MessageListenerOrderly;
import org.apache.rocketmq.client.producer.*;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class CompatSuite {

    private static String envOr(String key, String fallback) {
        String v = System.getenv(key);
        return (v == null || v.isEmpty()) ? fallback : v;
    }

    private static int envIntOr(String key, int fallback) {
        String v = System.getenv(key);
        return (v == null || v.isEmpty()) ? fallback : Integer.parseInt(v);
    }

    private static void testRabbitMqJavaSdk() throws Exception {
        String host = envOr("RUSTMQ_HOST", "127.0.0.1");
        int port = envIntOr("RUSTMQ_AMQP_PORT", 25672);
        System.out.printf("[Java 1/3] Official com.rabbitmq:amqp-client (%s:%d)...%n", host, port);

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(host);
        factory.setPort(port);
        factory.setUsername("guest");
        factory.setPassword("guest");
        factory.setVirtualHost("/");

        try (Connection conn = factory.newConnection("java-compat");
             Channel ch = conn.createChannel()) {

            ch.confirmSelect();
            ch.basicQos(4);

            // Mandatory Basic.Return test.
            CompletableFuture<String> returnedFuture = new CompletableFuture<>();
            ch.addReturnListener((replyCode, replyText, exchange, routingKey, props, body) ->
                    returnedFuture.complete(new String(body, StandardCharsets.UTF_8)));

            ch.exchangeDeclare("java.headers", BuiltinExchangeType.HEADERS, true);
            ch.exchangeDeclare("java.dlx", BuiltinExchangeType.DIRECT, true);
            ch.queueDeclare("java.dlq", true, false, false, null);
            ch.queueBind("java.dlq", "java.dlx", "expired");

            Map<String, Object> qArgs = new HashMap<>();
            qArgs.put("x-dead-letter-exchange", "java.dlx");
            qArgs.put("x-dead-letter-routing-key", "expired");
            qArgs.put("x-max-priority", 10);
            ch.queueDeclare("java.main.q", true, false, false, qArgs);

            Map<String, Object> bindArgs = new HashMap<>();
            bindArgs.put("x-match", "all");
            bindArgs.put("env", "prod");
            bindArgs.put("lang", "java");
            ch.queueBind("java.main.q", "java.headers", "", bindArgs);

            // Publish unroutable mandatory message -> must trigger Basic.Return!
            ch.basicPublish("java.headers", "nope", true,
                    new AMQP.BasicProperties.Builder().build(),
                    "unroutable-java".getBytes(StandardCharsets.UTF_8));
            ch.waitForConfirmsOrDie(5000);
            String ret = returnedFuture.get(5, TimeUnit.SECONDS);
            if (!"unroutable-java".equals(ret)) {
                throw new AssertionError("expected Basic.Return 'unroutable-java', got " + ret);
            }

            // Publish matching headers messages with priorities 1 & 9.
            Map<String, Object> hdrs = Map.of("env", "prod", "lang", "java");
            ch.basicPublish("java.headers", "", false,
                    new AMQP.BasicProperties.Builder().headers(hdrs).priority(1).deliveryMode(2).build(),
                    "java-low".getBytes(StandardCharsets.UTF_8));
            ch.basicPublish("java.headers", "", false,
                    new AMQP.BasicProperties.Builder().headers(hdrs).priority(9).deliveryMode(2).build(),
                    "java-high".getBytes(StandardCharsets.UTF_8));
            ch.waitForConfirmsOrDie(5000);

            GetResponse r1 = ch.basicGet("java.main.q", false);
            if (r1 == null || !"java-high".equals(new String(r1.getBody(), StandardCharsets.UTF_8))) {
                throw new AssertionError("expected priority-9 'java-high' first");
            }
            // Reject without requeue -> must dead-letter to java.dlq!
            ch.basicReject(r1.getEnvelope().getDeliveryTag(), false);

            GetResponse r2 = ch.basicGet("java.main.q", false);
            if (r2 == null || !"java-low".equals(new String(r2.getBody(), StandardCharsets.UTF_8))) {
                throw new AssertionError("expected 'java-low' second");
            }
            ch.basicAck(r2.getEnvelope().getDeliveryTag(), false);

            GetResponse dlq = ch.basicGet("java.dlq", true);
            if (dlq == null || !"java-high".equals(new String(dlq.getBody(), StandardCharsets.UTF_8))) {
                throw new AssertionError("expected dead-lettered 'java-high' in java.dlq");
            }

            // Transaction channel test: txRollback discards, txCommit delivers.
            try (Channel txCh = conn.createChannel()) {
                txCh.queueDeclare("java.tx.q", true, false, false, null);
                txCh.txSelect();
                txCh.basicPublish("", "java.tx.q", null, "rolled-back".getBytes(StandardCharsets.UTF_8));
                txCh.txRollback();

                txCh.basicPublish("", "java.tx.q", null, "committed-java".getBytes(StandardCharsets.UTF_8));
                txCh.txCommit();

                GetResponse txMsg = txCh.basicGet("java.tx.q", true);
                if (txMsg == null || !"committed-java".equals(new String(txMsg.getBody(), StandardCharsets.UTF_8))) {
                    throw new AssertionError("expected committed-java after txRollback+txCommit");
                }
            }
        }
        System.out.println("[Java 1/3] PASS: com.rabbitmq:amqp-client (Confirms, Mandatory Return, Headers, Priority, DLX, TX)");
    }

    private static void testRocketMq4xJavaSdk() throws Exception {
        String ns = envOr("RUSTMQ_NAMESRV_ADDR", "127.0.0.1:29876");
        System.out.printf("[Java 2/3] Official org.apache.rocketmq:rocketmq-client 4.9.8 (%s)...%n", ns);

        String topic = "JavaCompat4xTopic";
        DefaultMQProducer producer = new DefaultMQProducer("java4x-compat-prod");
        producer.setNamesrvAddr(ns);
        producer.start();
        try {
            // 1. Send normal messages with SQL92 user properties.
            for (int i = 0; i < 4; i++) {
                Message m = new Message(topic, "TagJ", "k-" + i, ("java4x-msg-" + i).getBytes(StandardCharsets.UTF_8));
                m.putUserProperty("score", String.valueOf(70 + i * 10)); // 70, 80, 90, 100
                m.putUserProperty("region", "cn");
                SendResult sr = producer.send(m);
                if (sr.getSendStatus() != SendStatus.SEND_OK) {
                    throw new AssertionError("Send failed: " + sr);
                }
            }

            // 2. Send a batch of 2 messages.
            List<Message> batch = List.of(
                    new Message(topic, "TagBatch", "java4x-batch-1".getBytes(StandardCharsets.UTF_8)),
                    new Message(topic, "TagBatch", "java4x-batch-2".getBytes(StandardCharsets.UTF_8))
            );
            SendResult batchRes = producer.send(batch);
            if (batchRes.getSendStatus() != SendStatus.SEND_OK) {
                throw new AssertionError("Batch send failed: " + batchRes);
            }

            // 3. Send a level-1 (1s) delayed message to dedicated topic.
            String delayTopic = "JavaCompat4xDelayTopic";
            Message dm = new Message(delayTopic, "TagDelay", "java4x-delayed-1s".getBytes(StandardCharsets.UTF_8));
            dm.setDelayTimeLevel(1);
            long sendTs = System.currentTimeMillis();
            if (producer.send(dm).getSendStatus() != SendStatus.SEND_OK) {
                throw new AssertionError("Delay send failed");
            }

            // Consume with SQL92 filter: score >= 80 AND region = 'cn' -> must match exactly 3 messages (80, 90, 100)!
            Set<String> sqlGot = ConcurrentHashMap.newKeySet();
            CountDownLatch sqlLatch = new CountDownLatch(3);
            DefaultMQPushConsumer sqlConsumer = new DefaultMQPushConsumer("java4x-sql-cons");
            sqlConsumer.setNamesrvAddr(ns);
            sqlConsumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
            sqlConsumer.subscribe(topic, MessageSelector.bySql("score >= 80 AND region = 'cn'"));
            sqlConsumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
                for (MessageExt ext : msgs) {
                    if (sqlGot.add(new String(ext.getBody(), StandardCharsets.UTF_8))) {
                        sqlLatch.countDown();
                    }
                }
                return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
            });
            sqlConsumer.start();
            try {
                if (!sqlLatch.await(15, TimeUnit.SECONDS)) {
                    throw new AssertionError("SQL92 consumer timed out, got: " + sqlGot);
                }
                if (sqlGot.contains("java4x-msg-0")) {
                    throw new AssertionError("SQL92 filter leaked score=70 message!");
                }
            } finally {
                sqlConsumer.shutdown();
            }

            // Consume delayed message (Orderly consumer exercising LOCK_BATCH_MQ!).
            CompletableFuture<Long> delayDelivered = new CompletableFuture<>();
            DefaultMQPushConsumer delayConsumer = new DefaultMQPushConsumer("java4x-delay-orderly");
            delayConsumer.setNamesrvAddr(ns);
            delayConsumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
            delayConsumer.subscribe(delayTopic, "*");
            delayConsumer.registerMessageListener((MessageListenerOrderly) (msgs, ctx) -> {
                for (MessageExt ext : msgs) {
                    if ("java4x-delayed-1s".equals(new String(ext.getBody(), StandardCharsets.UTF_8))) {
                        delayDelivered.complete(System.currentTimeMillis() - sendTs);
                    }
                }
                return ConsumeOrderlyStatus.SUCCESS;
            });
            delayConsumer.start();
            try {
                long elapsed = delayDelivered.get(15, TimeUnit.SECONDS);
                if (elapsed < 700) {
                    throw new AssertionError("Delay level-1 arrived too early: " + elapsed + "ms");
                }
            } finally {
                delayConsumer.shutdown();
            }
        } finally {
            producer.shutdown();
        }

        // 4. TransactionMQProducer 2PC commit + rollback verification.
        String txTopic = "JavaCompat4xTxTopic";
        TransactionMQProducer txProducer = new TransactionMQProducer("java4x-tx-prod");
        txProducer.setNamesrvAddr(ns);
        txProducer.setTransactionListener(new TransactionListener() {
            @Override
            public LocalTransactionState executeLocalTransaction(Message msg, Object arg) {
                return "COMMIT".equals(arg) ? LocalTransactionState.COMMIT_MESSAGE : LocalTransactionState.ROLLBACK_MESSAGE;
            }
            @Override
            public LocalTransactionState checkLocalTransaction(MessageExt msg) {
                return LocalTransactionState.COMMIT_MESSAGE;
            }
        });
        txProducer.start();
        try {
            txProducer.sendMessageInTransaction(
                    new Message(txTopic, "TagTx", "tx-rollback-msg".getBytes(StandardCharsets.UTF_8)), "ROLLBACK");
            txProducer.sendMessageInTransaction(
                    new Message(txTopic, "TagTx", "tx-commit-msg".getBytes(StandardCharsets.UTF_8)), "COMMIT");
        } finally {
            txProducer.shutdown();
        }

        Set<String> txGot = ConcurrentHashMap.newKeySet();
        CountDownLatch txLatch = new CountDownLatch(1);
        DefaultMQPushConsumer txConsumer = new DefaultMQPushConsumer("java4x-tx-cons");
        txConsumer.setNamesrvAddr(ns);
        txConsumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        txConsumer.subscribe(txTopic, "*");
        txConsumer.registerMessageListener((MessageListenerConcurrently) (msgs, ctx) -> {
            for (MessageExt ext : msgs) {
                txGot.add(new String(ext.getBody(), StandardCharsets.UTF_8));
                txLatch.countDown();
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        txConsumer.start();
        try {
            if (!txLatch.await(15, TimeUnit.SECONDS)) {
                throw new AssertionError("Tx consumer timed out");
            }
            Thread.sleep(300);
            if (!txGot.contains("tx-commit-msg") || txGot.contains("tx-rollback-msg")) {
                throw new AssertionError("Unexpected tx messages: " + txGot);
            }
        } finally {
            txConsumer.shutdown();
        }

        System.out.println("[Java 2/3] PASS: org.apache.rocketmq:rocketmq-client 4.9.8 (Compact Remoting, Batch, SQL92, Delay, Orderly Lock, 2PC Transaction)");
    }

    private static void testRocketMq5xJavaSdk() throws Exception {
        String endpoint = envOr("RUSTMQ_GRPC_ADDR", "127.0.0.1:28081");
        System.out.printf("[Java 3/3] Official org.apache.rocketmq:rocketmq-client-java 5.0.7 (%s)...%n", endpoint);

        ClientServiceProvider provider = ClientServiceProvider.loadService();
        ClientConfiguration config = ClientConfiguration.newBuilder()
                .setEndpoints(endpoint)
                .enableSsl(false)
                .build();

        String topic = "JavaCompat5xTopic";
        try (org.apache.rocketmq.client.apis.producer.Producer producer = provider.newProducerBuilder()
                .setClientConfiguration(config)
                .setTopics(topic)
                .build()) {
            var msg = provider.newMessageBuilder()
                    .setTopic(topic)
                    .setTag("TagJ5")
                    .setKeys("jk-1")
                    .setMessageGroup("order-grp-1")
                    .setBody("hello-java-5x-grpc".getBytes(StandardCharsets.UTF_8))
                    .build();
            var receipt = producer.send(msg);
            if (receipt.getMessageId() == null) {
                throw new AssertionError("null messageId from 5.x send");
            }
        }

        FilterExpression filter = new FilterExpression("TagJ5", FilterExpressionType.TAG);
        try (SimpleConsumer consumer = provider.newSimpleConsumerBuilder()
                .setClientConfiguration(config)
                .setConsumerGroup("java5x-compat-cons")
                .setAwaitDuration(Duration.ofSeconds(3))
                .setSubscriptionExpressions(Collections.singletonMap(topic, filter))
                .build()) {
            List<MessageView> views = consumer.receive(4, Duration.ofSeconds(15));
            if (views.isEmpty()) {
                throw new AssertionError("Java 5.x SimpleConsumer received 0 messages");
            }
            var buf = views.get(0).getBody();
            byte[] bytes = new byte[buf.remaining()];
            buf.get(bytes);
            String body = new String(bytes, StandardCharsets.UTF_8);
            if (!"hello-java-5x-grpc".equals(body)) {
                throw new AssertionError("Java 5.x payload mismatch: " + body);
            }
            consumer.ack(views.get(0));
        }

        System.out.println("[Java 3/3] PASS: org.apache.rocketmq:rocketmq-client-java 5.0.7 (5.x gRPC Producer + FIFO + SimpleConsumer + Ack)");
    }

    public static void main(String[] args) throws Exception {
        AtomicInteger failures = new AtomicInteger(0);
        List<Map.Entry<String, CheckedRunnable>> suites = List.of(
                Map.entry("Java RabbitMQ amqp-client", CompatSuite::testRabbitMqJavaSdk),
                Map.entry("Java RocketMQ 4.9.8", CompatSuite::testRocketMq4xJavaSdk),
                Map.entry("Java RocketMQ 5.0.7 gRPC", CompatSuite::testRocketMq5xJavaSdk)
        );
        for (var entry : suites) {
            try {
                entry.getValue().run();
            } catch (Throwable t) {
                System.err.printf("FAIL [%s]: %s%n", entry.getKey(), t);
                t.printStackTrace(System.err);
                failures.incrementAndGet();
            }
        }
        if (failures.get() > 0) {
            System.err.printf("%d/%d Java official SDK suites failed!%n", failures.get(), suites.size());
            System.exit(1);
        }
        System.out.println("ALL 3/3 JAVA OFFICIAL SDK SUITES PASSED!");
    }

    @FunctionalInterface
    interface CheckedRunnable {
        void run() throws Exception;
    }
}
