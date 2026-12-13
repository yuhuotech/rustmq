package io.rustmq.compat;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;
import org.eclipse.paho.mqttv5.client.IMqttToken;
import org.eclipse.paho.mqttv5.client.MqttCallback;
import org.eclipse.paho.mqttv5.client.MqttClient;
import org.eclipse.paho.mqttv5.client.MqttConnectionOptions;
import org.eclipse.paho.mqttv5.client.MqttDisconnectResponse;
import org.eclipse.paho.mqttv5.client.persist.MemoryPersistence;
import org.eclipse.paho.mqttv5.common.MqttException;
import org.eclipse.paho.mqttv5.common.MqttMessage;
import org.eclipse.paho.mqttv5.common.packet.MqttProperties;
import org.eclipse.paho.mqttv5.common.packet.UserProperty;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Comprehensive MQTT 5.0 compatibility suite using the official
 * {@code org.eclipse.paho:org.eclipse.paho.mqttv5.client} Java SDK (plus AMQP cross-protocol bridge).
 */
class Mqtt5CompatTest {

    private static String brokerUri() {
        return "tcp://" + CompatEnv.host() + ":" + CompatEnv.mqttPort();
    }

    private static MqttConnectionOptions defaultOpts() {
        MqttConnectionOptions opts = new MqttConnectionOptions();
        opts.setUserName("guest");
        opts.setPassword("guest".getBytes(StandardCharsets.UTF_8));
        opts.setCleanStart(true);
        opts.setAutomaticReconnect(false);
        return opts;
    }

    private static MqttClient connect(String clientId, MqttConnectionOptions opts,
                                      BlockingQueue<ReceivedMqtt> inbox) throws MqttException {
        MqttClient client = new MqttClient(brokerUri(), clientId, new MemoryPersistence());
        client.setCallback(new MqttCallback() {
            @Override
            public void disconnected(MqttDisconnectResponse r) {
            }

            @Override
            public void mqttErrorOccurred(MqttException e) {
            }

            @Override
            public void messageArrived(String topic, MqttMessage message) {
                inbox.add(new ReceivedMqtt(topic, message));
            }

            @Override
            public void deliveryComplete(IMqttToken token) {
            }

            @Override
            public void connectComplete(boolean reconnect, String serverURI) {
            }

            @Override
            public void authPacketArrived(int reasonCode, MqttProperties properties) {
            }
        });
        client.connect(opts);
        return client;
    }

    private static void closeQuietly(MqttClient client) {
        if (client == null) {
            return;
        }
        try {
            if (client.isConnected()) {
                client.disconnect();
            }
        } catch (MqttException ignored) {
        }
        try {
            client.close();
        } catch (MqttException ignored) {
        }
    }

    private record ReceivedMqtt(String topic, MqttMessage message) {
        String payloadText() {
            return new String(message.getPayload(), StandardCharsets.UTF_8);
        }
    }

    @Test
    void testQos0Qos1Qos2AndWildcardMatching() throws Exception {
        String ns = CompatEnv.unique("mqttqos");
        BlockingQueue<ReceivedMqtt> inbox = new LinkedBlockingQueue<>();
        MqttClient client = connect(CompatEnv.unique("paho-qos"), defaultOpts(), inbox);
        try {
            client.subscribe(ns + "/+/temp", 2);
            client.subscribe(ns + "/deep/#", 2);

            for (int qos = 0; qos <= 2; qos++) {
                MqttMessage msg = new MqttMessage(("temp-qos-" + qos).getBytes(StandardCharsets.UTF_8));
                msg.setQos(qos);
                client.publish(ns + "/room" + qos + "/temp", msg);
            }

            MqttMessage multiLevel = new MqttMessage("deep-leaf".getBytes(StandardCharsets.UTF_8));
            multiLevel.setQos(1);
            client.publish(ns + "/deep/a/b/c", multiLevel);

            // Non-matching topic should NOT be delivered
            MqttMessage nonMatch = new MqttMessage("ignored".getBytes(StandardCharsets.UTF_8));
            nonMatch.setQos(1);
            client.publish(ns + "/room1/humidity", nonMatch);

            Map<String, ReceivedMqtt> got = new java.util.HashMap<>();
            for (int i = 0; i < 4; i++) {
                ReceivedMqtt r = inbox.poll(5, TimeUnit.SECONDS);
                assertNotNull(r, "expected 4 wildcard-matched MQTT messages, got " + got.keySet());
                got.put(r.topic(), r);
            }
            assertNull(inbox.poll(250, TimeUnit.MILLISECONDS), "non-matching sibling topic must not be delivered");

            assertEquals("temp-qos-0", got.get(ns + "/room0/temp").payloadText());
            assertEquals(0, got.get(ns + "/room0/temp").message().getQos());
            assertEquals("temp-qos-1", got.get(ns + "/room1/temp").payloadText());
            assertEquals(1, got.get(ns + "/room1/temp").message().getQos());
            assertEquals("temp-qos-2", got.get(ns + "/room2/temp").payloadText());
            assertEquals(2, got.get(ns + "/room2/temp").message().getQos());
            assertEquals("deep-leaf", got.get(ns + "/deep/a/b/c").payloadText());
        } finally {
            closeQuietly(client);
        }
    }

    @Test
    void testRetainedMessageDeliverOverwriteAndDelete() throws Exception {
        String topic = CompatEnv.unique("mqttret") + "/status";
        BlockingQueue<ReceivedMqtt> pubInbox = new LinkedBlockingQueue<>();
        MqttClient pub = connect(CompatEnv.unique("paho-ret-pub"), defaultOpts(), pubInbox);
        try {
            // 1. Store retained v1
            MqttMessage v1 = new MqttMessage("state-v1".getBytes(StandardCharsets.UTF_8));
            v1.setQos(1);
            v1.setRetained(true);
            pub.publish(topic, v1);

            BlockingQueue<ReceivedMqtt> sub1Inbox = new LinkedBlockingQueue<>();
            MqttClient sub1 = connect(CompatEnv.unique("paho-ret-sub1"), defaultOpts(), sub1Inbox);
            try {
                sub1.subscribe(topic, 1);
                ReceivedMqtt r1 = sub1Inbox.poll(5, TimeUnit.SECONDS);
                assertNotNull(r1, "new subscriber must immediately receive retained message");
                assertEquals("state-v1", r1.payloadText());
                assertTrue(r1.message().isRetained(), "delivered retained message must set retained=true");
            } finally {
                closeQuietly(sub1);
            }

            // 2. Overwrite retained with v2
            MqttMessage v2 = new MqttMessage("state-v2".getBytes(StandardCharsets.UTF_8));
            v2.setQos(1);
            v2.setRetained(true);
            pub.publish(topic, v2);

            BlockingQueue<ReceivedMqtt> sub2Inbox = new LinkedBlockingQueue<>();
            MqttClient sub2 = connect(CompatEnv.unique("paho-ret-sub2"), defaultOpts(), sub2Inbox);
            try {
                sub2.subscribe(topic, 1);
                ReceivedMqtt r2 = sub2Inbox.poll(5, TimeUnit.SECONDS);
                assertNotNull(r2);
                assertEquals("state-v2", r2.payloadText());
                assertTrue(r2.message().isRetained());
            } finally {
                closeQuietly(sub2);
            }

            // 3. Delete retained via empty payload with retained=true
            MqttMessage clear = new MqttMessage(new byte[0]);
            clear.setQos(1);
            clear.setRetained(true);
            pub.publish(topic, clear);

            BlockingQueue<ReceivedMqtt> sub3Inbox = new LinkedBlockingQueue<>();
            MqttClient sub3 = connect(CompatEnv.unique("paho-ret-sub3"), defaultOpts(), sub3Inbox);
            try {
                sub3.subscribe(topic, 1);
                assertNull(sub3Inbox.poll(350, TimeUnit.MILLISECONDS),
                        "empty retained publish must delete retained message");
            } finally {
                closeQuietly(sub3);
            }
        } finally {
            closeQuietly(pub);
        }
    }

    @Test
    void testMqtt5UserPropertiesResponseTopicAndCorrelationData() throws Exception {
        String topic = CompatEnv.unique("mqttprops") + "/req";
        String expectedReplyTopic = CompatEnv.unique("mqttprops") + "/resp";
        byte[] expectedCorr = new byte[]{0x10, 0x20, 0x30, 0x40, 0x7F};

        BlockingQueue<ReceivedMqtt> inbox = new LinkedBlockingQueue<>();
        MqttClient client = connect(CompatEnv.unique("paho-props"), defaultOpts(), inbox);
        try {
            client.subscribe(topic, 1);

            MqttMessage msg = new MqttMessage("req-with-v5-props".getBytes(StandardCharsets.UTF_8));
            msg.setQos(1);
            MqttProperties props = new MqttProperties();
            props.setResponseTopic(expectedReplyTopic);
            props.setCorrelationData(expectedCorr);
            props.setUserProperties(List.of(
                    new UserProperty("sdk", "paho-mqtt5"),
                    new UserProperty("trace-id", "tr-9988")
            ));
            msg.setProperties(props);
            client.publish(topic, msg);

            ReceivedMqtt rec = inbox.poll(5, TimeUnit.SECONDS);
            assertNotNull(rec, "MQTT v5 message with properties timed out");
            assertEquals("req-with-v5-props", rec.payloadText());

            MqttProperties gotProps = rec.message().getProperties();
            assertNotNull(gotProps, "MQTT v5 properties must be preserved on delivery");
            assertEquals(expectedReplyTopic, gotProps.getResponseTopic(), "responseTopic must round-trip");
            assertArrayEquals(expectedCorr, gotProps.getCorrelationData(), "correlationData must round-trip");

            Map<String, String> userProps = gotProps.getUserProperties().stream()
                    .collect(Collectors.toMap(UserProperty::getKey, UserProperty::getValue));
            assertEquals("paho-mqtt5", userProps.get("sdk"));
            assertEquals("tr-9988", userProps.get("trace-id"));
        } finally {
            closeQuietly(client);
        }
    }

    @Test
    void testLwtTriggeredOnForcedDisconnectAndSuppressedOnCleanDisconnect() throws Exception {
        String willTopic = CompatEnv.unique("mqttlwt") + "/status";
        BlockingQueue<ReceivedMqtt> watcherInbox = new LinkedBlockingQueue<>();
        MqttClient watcher = connect(CompatEnv.unique("paho-lwt-watch"), defaultOpts(), watcherInbox);
        try {
            watcher.subscribe(willTopic, 1);

            // 1. Clean disconnect must SUPPRESS the LWT message
            MqttConnectionOptions cleanOpts = defaultOpts();
            MqttMessage cleanWill = new MqttMessage("should-not-fire".getBytes(StandardCharsets.UTF_8));
            cleanWill.setQos(1);
            cleanOpts.setWill(willTopic, cleanWill);

            MqttClient cleanClient = connect(CompatEnv.unique("paho-lwt-clean"), cleanOpts, new LinkedBlockingQueue<>());
            cleanClient.disconnect();
            cleanClient.close();

            assertNull(watcherInbox.poll(400, TimeUnit.MILLISECONDS),
                    "clean MQTT DISCONNECT must suppress Last Will and Testament");

            // 2. Forced abrupt socket close (sendDisconnectPacket=false) MUST trigger the LWT message
            MqttConnectionOptions crashOpts = defaultOpts();
            MqttMessage crashWill = new MqttMessage("client-crashed-lwt".getBytes(StandardCharsets.UTF_8));
            crashWill.setQos(1);
            crashOpts.setWill(willTopic, crashWill);

            MqttClient crashClient = connect(CompatEnv.unique("paho-lwt-crash"), crashOpts, new LinkedBlockingQueue<>());
            try {
                crashClient.disconnectForcibly(0, 0, false);
            } finally {
                try {
                    crashClient.close();
                } catch (MqttException ignored) {
                }
            }

            ReceivedMqtt willMsg = watcherInbox.poll(5, TimeUnit.SECONDS);
            assertNotNull(willMsg, "abrupt disconnect without DISCONNECT packet must publish LWT");
            assertEquals(willTopic, willMsg.topic());
            assertEquals("client-crashed-lwt", willMsg.payloadText());
        } finally {
            closeQuietly(watcher);
        }
    }

    @Test
    void testBidirectionalMqttAmqpBridge() throws Exception {
        String ns = CompatEnv.unique("bridge");

        ConnectionFactory amqpFactory = new ConnectionFactory();
        amqpFactory.setHost(CompatEnv.host());
        amqpFactory.setPort(CompatEnv.amqpPort());
        amqpFactory.setUsername("guest");
        amqpFactory.setPassword("guest");
        amqpFactory.setVirtualHost("/");

        BlockingQueue<ReceivedMqtt> mqttInbox = new LinkedBlockingQueue<>();
        MqttClient mqtt = connect(CompatEnv.unique("paho-bridge"), defaultOpts(), mqttInbox);
        try (Connection amqpConn = amqpFactory.newConnection("mqtt-bridge-check");
             Channel amqpCh = amqpConn.createChannel()) {

            // 1. MQTT -> AMQP (amq.topic converts '/' to '.')
            String amqpQueue = CompatEnv.unique("q.from.mqtt");
            amqpCh.queueDeclare(amqpQueue, false, true, true, null);
            amqpCh.queueBind(amqpQueue, "amq.topic", ns + ".from_mqtt.#");

            MqttMessage fromMqtt = new MqttMessage("hello-from-mqtt".getBytes(StandardCharsets.UTF_8));
            fromMqtt.setQos(1);
            mqtt.publish(ns + "/from_mqtt/sensor/1", fromMqtt);

            GetResponse amqpGot = null;
            long deadline = System.currentTimeMillis() + 5000;
            while (amqpGot == null && System.currentTimeMillis() < deadline) {
                amqpGot = amqpCh.basicGet(amqpQueue, true);
                if (amqpGot == null) {
                    Thread.sleep(25);
                }
            }
            assertNotNull(amqpGot, "AMQP queue bound to amq.topic must receive MQTT publish");
            assertEquals("hello-from-mqtt", new String(amqpGot.getBody(), StandardCharsets.UTF_8));
            assertEquals(ns + ".from_mqtt.sensor.1", amqpGot.getEnvelope().getRoutingKey());

            // 2. AMQP -> MQTT (amq.topic converts '.' to '/')
            mqtt.subscribe(ns + "/from_amqp/+", 1);
            amqpCh.basicPublish("amq.topic", ns + ".from_amqp.alert", null,
                    "hello-from-amqp".getBytes(StandardCharsets.UTF_8));

            ReceivedMqtt mqttGot = mqttInbox.poll(5, TimeUnit.SECONDS);
            assertNotNull(mqttGot, "MQTT subscriber must receive AMQP publish on amq.topic");
            assertEquals(ns + "/from_amqp/alert", mqttGot.topic());
            assertEquals("hello-from-amqp", mqttGot.payloadText());
        } finally {
            closeQuietly(mqtt);
        }
    }

    @Test
    void testInvalidCredentialsRejected() throws Exception {
        MqttConnectionOptions badOpts = defaultOpts();
        badOpts.setUserName("guest");
        badOpts.setPassword("bad-mqtt-password".getBytes(StandardCharsets.UTF_8));

        MqttClient client = new MqttClient(brokerUri(), CompatEnv.unique("paho-badauth"), new MemoryPersistence());
        try {
            MqttException ex = assertThrows(MqttException.class, () -> client.connect(badOpts));
            assertFalse(client.isConnected(), "client with wrong password must not be connected");
            assertNotNull(ex);
        } finally {
            closeQuietly(client);
        }
    }
}
