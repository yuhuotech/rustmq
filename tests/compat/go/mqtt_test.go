package compat

import (
	"fmt"
	"net"
	"net/url"
	"sync"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	amqp091 "github.com/rabbitmq/amqp091-go"
)

func connectMqtt(t *testing.T, opts *mqtt.ClientOptions) mqtt.Client {
	t.Helper()
	client := mqtt.NewClient(opts)
	tok := client.Connect()
	if !tok.WaitTimeout(5 * time.Second) {
		t.Fatalf("mqtt connect timed out (%s)", rustmqMqttAddr())
	}
	if err := tok.Error(); err != nil {
		t.Fatalf("mqtt connect failed: %v", err)
	}
	t.Cleanup(func() {
		if client.IsConnected() {
			client.Disconnect(100)
		}
	})
	return client
}

func baseMqttOpts(clientID string) *mqtt.ClientOptions {
	return mqtt.NewClientOptions().
		AddBroker("tcp://" + rustmqMqttAddr()).
		SetClientID(clientID).
		SetUsername("guest").
		SetPassword("guest").
		SetAutoReconnect(false).
		SetConnectRetry(false).
		SetOrderMatters(true)
}

func mustMqttSubscribe(t *testing.T, c mqtt.Client, topic string, qos byte, cb mqtt.MessageHandler) {
	t.Helper()
	tok := c.Subscribe(topic, qos, cb)
	if !tok.WaitTimeout(5 * time.Second) {
		t.Fatalf("mqtt subscribe %q timed out", topic)
	}
	if err := tok.Error(); err != nil {
		t.Fatalf("mqtt subscribe %q failed: %v", topic, err)
	}
}

func mustMqttPublish(t *testing.T, c mqtt.Client, topic string, qos byte, retained bool, payload any) {
	t.Helper()
	tok := c.Publish(topic, qos, retained, payload)
	if !tok.WaitTimeout(5 * time.Second) {
		t.Fatalf("mqtt publish %q qos=%d timed out", topic, qos)
	}
	if err := tok.Error(); err != nil {
		t.Fatalf("mqtt publish %q qos=%d failed: %v", topic, qos, err)
	}
}

func TestMQTT_QoS012AndWildcardMatching(t *testing.T) {
	ns := uniqueName("mqtt_qos")
	c := connectMqtt(t, baseMqttOpts(uniqueName("cid_qos")))

	// 1. QoS 0, 1, 2 delivery verification
	qosCh := make(chan mqtt.Message, 8)
	mustMqttSubscribe(t, c, ns+"/qos/+", 2, func(_ mqtt.Client, m mqtt.Message) {
		qosCh <- m
	})
	for _, qos := range []byte{0, 1, 2} {
		mustMqttPublish(t, c, fmt.Sprintf("%s/qos/q%d", ns, qos), qos, false, fmt.Sprintf("payload-qos-%d", qos))
	}
	gotQoS := map[string]string{}
	for len(gotQoS) < 3 {
		select {
		case m := <-qosCh:
			gotQoS[m.Topic()] = string(m.Payload())
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for QoS 0/1/2 messages, got %v", gotQoS)
		}
	}
	for _, qos := range []byte{0, 1, 2} {
		tp := fmt.Sprintf("%s/qos/q%d", ns, qos)
		want := fmt.Sprintf("payload-qos-%d", qos)
		if gotQoS[tp] != want {
			t.Fatalf("QoS %d mismatch for %s: got %q want %q", qos, tp, gotQoS[tp], want)
		}
	}

	// 2. Wildcard '+' single-level and '#' multi-level (including parent level) boundary tests
	plusCh := make(chan string, 16)
	hashCh := make(chan string, 16)
	mustMqttSubscribe(t, c, ns+"/wild/+/leaf", 1, func(_ mqtt.Client, m mqtt.Message) {
		plusCh <- m.Topic()
	})
	mustMqttSubscribe(t, c, ns+"/tree/#", 1, func(_ mqtt.Client, m mqtt.Message) {
		hashCh <- m.Topic()
	})

	// '+' should match ns/wild/a/leaf ONLY, NOT ns/wild/leaf or ns/wild/a/b/leaf.
	mustMqttPublish(t, c, ns+"/wild/a/leaf", 1, false, "ok")
	mustMqttPublish(t, c, ns+"/wild/leaf", 1, false, "no1")
	mustMqttPublish(t, c, ns+"/wild/a/b/leaf", 1, false, "no2")

	select {
	case tp := <-plusCh:
		if tp != ns+"/wild/a/leaf" {
			t.Fatalf("'+' wildcard matched wrong topic: %q", tp)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for '+' wildcard match")
	}
	select {
	case extra := <-plusCh:
		t.Fatalf("'+' wildcard matched unexpected boundary topic: %q", extra)
	case <-time.After(200 * time.Millisecond):
	}

	// '#' in MQTT 3.1.1 MUST match parent level ("ns/tree") as well as child levels ("ns/tree/a", "ns/tree/a/b").
	hashTopics := []string{ns + "/tree", ns + "/tree/a", ns + "/tree/a/b"}
	for _, tp := range hashTopics {
		mustMqttPublish(t, c, tp, 1, false, "ok")
	}
	gotHash := map[string]bool{}
	for len(gotHash) < len(hashTopics) {
		select {
		case tp := <-hashCh:
			gotHash[tp] = true
		case <-time.After(3 * time.Second):
			t.Fatalf("'#' wildcard timed out, got %v (want %v)", gotHash, hashTopics)
		}
	}
}

func TestMQTT_RetainedMessageSetOverwriteClear(t *testing.T) {
	topic := uniqueName("mqtt_ret") + "/status"
	pub := connectMqtt(t, baseMqttOpts(uniqueName("cid_ret_pub")))

	// 1. Set retained message v1 -> new subscriber immediately receives v1 with Retained=true.
	mustMqttPublish(t, pub, topic, 1, true, "state-v1")
	sub1 := connectMqtt(t, baseMqttOpts(uniqueName("cid_ret_s1")))
	ch1 := make(chan mqtt.Message, 2)
	mustMqttSubscribe(t, sub1, topic, 1, func(_ mqtt.Client, m mqtt.Message) { ch1 <- m })
	select {
	case m := <-ch1:
		if string(m.Payload()) != "state-v1" || !m.Retained() {
			t.Fatalf("retained v1 mismatch: payload=%q retained=%v", string(m.Payload()), m.Retained())
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for retained v1")
	}
	sub1.Disconnect(100)

	// 2. Overwrite retained message with v2 -> new subscriber receives v2.
	mustMqttPublish(t, pub, topic, 1, true, "state-v2")
	sub2 := connectMqtt(t, baseMqttOpts(uniqueName("cid_ret_s2")))
	ch2 := make(chan mqtt.Message, 2)
	mustMqttSubscribe(t, sub2, topic, 1, func(_ mqtt.Client, m mqtt.Message) { ch2 <- m })
	select {
	case m := <-ch2:
		if string(m.Payload()) != "state-v2" || !m.Retained() {
			t.Fatalf("retained v2 mismatch: payload=%q retained=%v", string(m.Payload()), m.Retained())
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for retained v2")
	}
	sub2.Disconnect(100)

	// 3. Clear retained message using empty payload with retained=true -> new subscriber receives nothing.
	mustMqttPublish(t, pub, topic, 1, true, "")
	sub3 := connectMqtt(t, baseMqttOpts(uniqueName("cid_ret_s3")))
	ch3 := make(chan mqtt.Message, 2)
	mustMqttSubscribe(t, sub3, topic, 1, func(_ mqtt.Client, m mqtt.Message) { ch3 <- m })
	select {
	case m := <-ch3:
		t.Fatalf("retained message was NOT cleared by empty payload: got %q (retained=%v)", string(m.Payload()), m.Retained())
	case <-time.After(300 * time.Millisecond):
	}
}

func TestMQTT_LWT_AbnormalDisconnectVsCleanDisconnect(t *testing.T) {
	willTopic := uniqueName("mqtt_lwt") + "/will"
	watcher := connectMqtt(t, baseMqttOpts(uniqueName("cid_lwt_watch")))
	willCh := make(chan string, 4)
	mustMqttSubscribe(t, watcher, willTopic, 1, func(_ mqtt.Client, m mqtt.Message) {
		willCh <- string(m.Payload())
	})

	// Case A: Clean Disconnect() must NOT trigger LWT.
	cleanOpts := baseMqttOpts(uniqueName("cid_lwt_clean")).
		SetWill(willTopic, "clean-should-not-fire", 1, false)
	cleanClient := connectMqtt(t, cleanOpts)
	cleanClient.Disconnect(250)
	select {
	case unexpected := <-willCh:
		t.Fatalf("LWT unexpectedly fired on clean Disconnect(): %q", unexpected)
	case <-time.After(300 * time.Millisecond):
	}

	// Case B: Abnormal TCP disconnect (closing raw socket without MQTT DISCONNECT) MUST trigger LWT.
	var mu sync.Mutex
	var rawConn net.Conn
	abnOpts := baseMqttOpts(uniqueName("cid_lwt_abnormal")).
		SetWill(willTopic, "abnormal-tcp-drop", 1, false).
		SetCustomOpenConnectionFn(func(uri *url.URL, _ mqtt.ClientOptions) (net.Conn, error) {
			c, err := net.DialTimeout("tcp", uri.Host, 5*time.Second)
			if err != nil {
				return nil, err
			}
			mu.Lock()
			rawConn = c
			mu.Unlock()
			return c, nil
		})
	abnClient := mqtt.NewClient(abnOpts)
	if tok := abnClient.Connect(); !tok.WaitTimeout(5*time.Second) || tok.Error() != nil {
		t.Fatalf("abnormal client connect failed: %v", tok.Error())
	}

	// Drop the underlying TCP socket abruptly (no DISCONNECT packet).
	mu.Lock()
	cToClose := rawConn
	mu.Unlock()
	if cToClose == nil {
		t.Fatalf("failed to capture raw TCP connection for LWT test")
	}
	_ = cToClose.Close()

	select {
	case payload := <-willCh:
		if payload != "abnormal-tcp-drop" {
			t.Fatalf("LWT payload mismatch: got %q want abnormal-tcp-drop", payload)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("LWT did NOT fire after abnormal TCP disconnect")
	}
}

func TestMQTT_PersistentSessionOfflineQueuing(t *testing.T) {
	topic := uniqueName("mqtt_persist") + "/events"
	persistentCID := uniqueName("cid_persist")

	// 1. Connect with CleanSession=false, subscribe with QoS 1, then cleanly disconnect.
	opts1 := baseMqttOpts(persistentCID).SetCleanSession(false)
	c1 := mqtt.NewClient(opts1)
	if tok := c1.Connect(); !tok.WaitTimeout(5*time.Second) || tok.Error() != nil {
		t.Fatalf("persistent connect 1 failed: %v", tok.Error())
	}
	mustMqttSubscribe(t, c1, topic, 1, func(_ mqtt.Client, _ mqtt.Message) {})
	c1.Disconnect(250)

	// 2. While c1 is offline, publish 3 QoS 1 messages from another client.
	pub := connectMqtt(t, baseMqttOpts(uniqueName("cid_persist_pub")))
	want := []string{"offline-1", "offline-2", "offline-3"}
	for _, body := range want {
		mustMqttPublish(t, pub, topic, 1, false, body)
	}

	// 3. Reconnect with the same ClientID and CleanSession=false; default handler captures immediate offline replay.
	offlineCh := make(chan string, 8)
	opts2 := baseMqttOpts(persistentCID).
		SetCleanSession(false).
		SetDefaultPublishHandler(func(_ mqtt.Client, m mqtt.Message) {
			if m.Topic() == topic {
				offlineCh <- string(m.Payload())
			}
		})
	c2 := connectMqtt(t, opts2)
	// Clean up persistent session state at end of test by reconnecting with CleanSession=true after disconnect.
	t.Cleanup(func() {
		if c2.IsConnected() {
			c2.Disconnect(100)
		}
		cleaner := mqtt.NewClient(baseMqttOpts(persistentCID).SetCleanSession(true))
		if tok := cleaner.Connect(); tok.WaitTimeout(2*time.Second) && tok.Error() == nil {
			cleaner.Disconnect(100)
		}
	})

	got := make([]string, 0, len(want))
	for len(got) < len(want) {
		select {
		case v := <-offlineCh:
			got = append(got, v)
		case <-time.After(5 * time.Second):
			t.Fatalf("persistent session offline delivery timed out: got %v, want %v", got, want)
		}
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("persistent session offline order/content mismatch: got %v want %v", got, want)
	}
}

func TestMQTT_CrossProtocolBridge_WithAMQP091(t *testing.T) {
	_, ch091 := dialAmqp091(t)
	if err := ch091.Confirm(false); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	confirms := ch091.NotifyPublish(make(chan amqp091.Confirmation, 8))

	mqttClient := connectMqtt(t, baseMqttOpts(uniqueName("cid_bridge")))
	ns := uniqueName("bridge")

	// Direction 1: MQTT -> AMQP 0-9-1 via amq.topic (MQTT '/' maps to AMQP '.')
	qFromMqtt := uniqueName("q.from.mqtt")
	if _, err := ch091.QueueDeclare(qFromMqtt, false, true, false, false, nil); err != nil {
		t.Fatalf("declare qFromMqtt: %v", err)
	}
	if err := ch091.QueueBind(qFromMqtt, ns+".telemetry.#", "amq.topic", false, nil); err != nil {
		t.Fatalf("bind qFromMqtt to amq.topic: %v", err)
	}
	dels091, err := ch091.Consume(qFromMqtt, uniqueName("c.bridge"), true, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume qFromMqtt: %v", err)
	}

	mustMqttPublish(t, mqttClient, ns+"/telemetry/temp", 1, false, "mqtt-to-amqp-25C")
	d := recvDelivery(t, dels091, 3*time.Second)
	if string(d.Body) != "mqtt-to-amqp-25C" || d.RoutingKey != ns+".telemetry.temp" {
		t.Fatalf("MQTT->AMQP bridge mismatch: body=%q rk=%q", string(d.Body), d.RoutingKey)
	}

	// Direction 2: AMQP 0-9-1 (amq.topic) -> MQTT subscriber
	mqttRecv := make(chan mqtt.Message, 4)
	mustMqttSubscribe(t, mqttClient, ns+"/cmd/+", 1, func(_ mqtt.Client, m mqtt.Message) {
		mqttRecv <- m
	})
	mustPublishConfirm(t, ch091, confirms, "amq.topic", ns+".cmd.reboot", false, amqp091.Publishing{
		Body: []byte("amqp-to-mqtt-reboot"),
	})

	select {
	case m := <-mqttRecv:
		if string(m.Payload()) != "amqp-to-mqtt-reboot" || m.Topic() != ns+"/cmd/reboot" {
			t.Fatalf("AMQP->MQTT bridge mismatch: topic=%q payload=%q", m.Topic(), string(m.Payload()))
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for AMQP 0-9-1 -> MQTT bridged message")
	}
}

func TestMQTT_InvalidCredentialsRejected(t *testing.T) {
	opts := mqtt.NewClientOptions().
		AddBroker("tcp://" + rustmqMqttAddr()).
		SetClientID(uniqueName("cid_badauth")).
		SetUsername("guest").
		SetPassword("wrong-mqtt-password").
		SetAutoReconnect(false).
		SetConnectRetry(false)
	client := mqtt.NewClient(opts)
	tok := client.Connect()
	if !tok.WaitTimeout(5 * time.Second) {
		t.Fatalf("mqtt bad-auth connect timed out instead of rejecting at CONNACK")
	}
	if tok.Error() == nil {
		client.Disconnect(100)
		t.Fatalf("expected MQTT CONNACK auth rejection for wrong password, but connect succeeded")
	}
}
