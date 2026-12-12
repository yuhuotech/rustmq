package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/go-amqp"
	"github.com/apache/rocketmq-client-go/v2"
	"github.com/apache/rocketmq-client-go/v2/consumer"
	"github.com/apache/rocketmq-client-go/v2/primitive"
	"github.com/apache/rocketmq-client-go/v2/producer"
	rmq5 "github.com/apache/rocketmq-clients/golang/v5"
	"github.com/apache/rocketmq-clients/golang/v5/credentials"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/go-stomp/stomp/v3"
	amqp091 "github.com/rabbitmq/amqp091-go"
	stream_amqp "github.com/rabbitmq/rabbitmq-stream-go-client/pkg/amqp"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/stream"
)

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envIntOr(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func testAmqp091OfficialSDK() error {
	addr := envOr("RUSTMQ_AMQP_ADDR", "127.0.0.1:25672")
	log.Printf("[Go 1/7] Official rabbitmq/amqp091-go (%s)...", addr)
	conn, err := amqp091.Dial(fmt.Sprintf("amqp://guest:guest@%s/", addr))
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	if err := ch.Confirm(false); err != nil {
		return err
	}
	confirms := ch.NotifyPublish(make(chan amqp091.Confirmation, 16))
	if err := ch.Qos(2, 0, false); err != nil {
		return err
	}

	if err := ch.ExchangeDeclare("go.events", "topic", true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.ExchangeDeclare("go.chash", "x-consistent-hash", true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.ExchangeDeclare("go.delayed", "x-delayed-message", true, false, false, false, amqp091.Table{
		"x-delayed-type": "direct",
	}); err != nil {
		return err
	}
	if err := ch.ExchangeDeclare("go.dlx", "direct", true, false, false, false, nil); err != nil {
		return err
	}
	if _, err := ch.QueueDeclare("go.dlq", true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.QueueBind("go.dlq", "dead", "go.dlx", false, nil); err != nil {
		return err
	}
	if _, err := ch.QueueDeclare("go.orders", true, false, false, false, amqp091.Table{
		"x-dead-letter-exchange":    "go.dlx",
		"x-dead-letter-routing-key": "dead",
		"x-max-priority":            int32(10),
	}); err != nil {
		return err
	}
	if err := ch.QueueBind("go.orders", "order.*", "go.events", false, nil); err != nil {
		return err
	}
	if err := ch.QueueBind("go.orders", "10", "go.chash", false, nil); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i, body := range []string{"order-ok", "order-dlx"} {
		if err := ch.PublishWithContext(ctx, "go.events", "order.new", true, false, amqp091.Publishing{
			DeliveryMode: amqp091.Persistent,
			Priority:     uint8(i + 1),
			Body:         []byte(body),
		}); err != nil {
			return err
		}
		if c := <-confirms; !c.Ack {
			return fmt.Errorf("publish %d nacked", i)
		}
	}

	deliveries, err := ch.Consume("go.orders", "go-c1", false, false, false, false, nil)
	if err != nil {
		return err
	}
	m1 := <-deliveries
	if string(m1.Body) != "order-dlx" {
		return fmt.Errorf("expected prio 2 msg first, got %q", string(m1.Body))
	}
	if err := m1.Nack(false, false); err != nil {
		return err
	}
	m2 := <-deliveries
	if string(m2.Body) != "order-ok" {
		return fmt.Errorf("expected order-ok, got %q", string(m2.Body))
	}
	if err := m2.Ack(false); err != nil {
		return err
	}

	dlq, ok, err := ch.Get("go.dlq", true)
	if err != nil || !ok || string(dlq.Body) != "order-dlx" {
		return fmt.Errorf("dlq check failed: ok=%v err=%v", ok, err)
	}
	if _, hasDeath := dlq.Headers["x-death"]; !hasDeath {
		return fmt.Errorf("missing x-death header on DLQ message")
	}

	// Consistent-hash routing + delayed exchange verification.
	if err := ch.PublishWithContext(ctx, "go.chash", "user-42", false, false, amqp091.Publishing{
		Body: []byte("hashed-msg"),
	}); err != nil {
		return err
	}
	if c := <-confirms; !c.Ack {
		return fmt.Errorf("consistent-hash publish nacked")
	}
	m3 := <-deliveries
	if string(m3.Body) != "hashed-msg" {
		return fmt.Errorf("consistent-hash delivery mismatch: %q", string(m3.Body))
	}
	_ = m3.Ack(false)

	if _, err := ch.QueueDeclare("go.delayed.q", true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.QueueBind("go.delayed.q", "later", "go.delayed", false, nil); err != nil {
		return err
	}
	delayStart := time.Now()
	if err := ch.PublishWithContext(ctx, "go.delayed", "later", false, false, amqp091.Publishing{
		Headers: amqp091.Table{"x-delay": int32(150)},
		Body:    []byte("go-delayed-payload"),
	}); err != nil {
		return err
	}
	if c := <-confirms; !c.Ack {
		return fmt.Errorf("delayed publish nacked")
	}
	dd, err := ch.Consume("go.delayed.q", "go-delay-c", true, false, false, false, nil)
	if err != nil {
		return err
	}
	select {
	case dm := <-dd:
		if string(dm.Body) != "go-delayed-payload" || time.Since(delayStart) < 100*time.Millisecond {
			return fmt.Errorf("unexpected delayed delivery: body=%q elapsed=%v", string(dm.Body), time.Since(delayStart))
		}
	case <-time.After(3 * time.Second):
		return fmt.Errorf("timed out waiting for delayed message")
	}

	log.Println("[Go 1/7] PASS: rabbitmq/amqp091-go")
	return nil
}

func testAmqp10OfficialSDK() error {
	addr := envOr("RUSTMQ_AMQP_ADDR", "127.0.0.1:25672")
	log.Printf("[Go 2/7] Official Azure/go-amqp (ISO AMQP 1.0 on SHARED %s)...", addr)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := amqp.Dial(ctx, "amqp://"+addr, &amqp.ConnOptions{
		SASLType: amqp.SASLTypePlain("guest", "guest"),
	})
	if err != nil {
		return fmt.Errorf("amqp 1.0 dial failed: %w", err)
	}
	defer conn.Close()

	sess, err := conn.NewSession(ctx, nil)
	if err != nil {
		return fmt.Errorf("amqp 1.0 session failed: %w", err)
	}
	defer sess.Close(ctx)

	sender, err := sess.NewSender(ctx, "/queues/go.amqp10.q", nil)
	if err != nil {
		return fmt.Errorf("amqp 1.0 sender failed: %w", err)
	}
	err = sender.Send(ctx, &amqp.Message{
		Data: [][]byte{[]byte("hello-iso-amqp-1.0")},
		ApplicationProperties: map[string]any{
			"proto": "amqp10",
		},
	}, nil)
	if err != nil {
		return fmt.Errorf("amqp 1.0 send failed: %w", err)
	}
	_ = sender.Close(ctx)

	receiver, err := sess.NewReceiver(ctx, "/queues/go.amqp10.q", nil)
	if err != nil {
		return fmt.Errorf("amqp 1.0 receiver failed: %w", err)
	}
	msg, err := receiver.Receive(ctx, nil)
	if err != nil {
		return fmt.Errorf("amqp 1.0 receive failed: %w", err)
	}
	if string(msg.GetData()) != "hello-iso-amqp-1.0" {
		return fmt.Errorf("amqp 1.0 payload mismatch: %q", string(msg.GetData()))
	}
	if err := receiver.AcceptMessage(ctx, msg); err != nil {
		return fmt.Errorf("amqp 1.0 accept failed: %w", err)
	}
	_ = receiver.Close(ctx)

	log.Println("[Go 2/7] PASS: Azure/go-amqp")
	return nil
}

func testRabbitMQStreamOfficialSDK() error {
	host := envOr("RUSTMQ_HOST", "127.0.0.1")
	port := envIntOr("RUSTMQ_STREAM_PORT", 25552)
	log.Printf("[Go 3/7] Official rabbitmq/rabbitmq-stream-go-client (%s:%d)...", host, port)
	env, err := stream.NewEnvironment(
		stream.NewEnvironmentOptions().
			SetHost(host).
			SetPort(port).
			SetUser("guest").
			SetPassword("guest"),
	)
	if err != nil {
		return fmt.Errorf("stream env failed: %w", err)
	}
	defer env.Close()

	streamName := "go-compat-stream"
	if err := env.DeclareStream(streamName, stream.NewStreamOptions()); err != nil {
		return fmt.Errorf("declare stream failed: %w", err)
	}

	prod, err := env.NewProducer(streamName, stream.NewProducerOptions().SetProducerName("go-stream-prod"))
	if err != nil {
		return fmt.Errorf("new stream producer failed: %w", err)
	}
	chConfirm := prod.NotifyPublishConfirmation()
	confirmDone := make(chan struct{})
	var confirmed atomic.Int32
	go func() {
		for batch := range chConfirm {
			for _, c := range batch {
				if c.IsConfirmed() {
					if confirmed.Add(1) == 3 {
						close(confirmDone)
						return
					}
				}
			}
		}
	}()

	for i := 0; i < 3; i++ {
		if err := prod.Send(stream_amqp.NewMessage([]byte(fmt.Sprintf("stream-msg-%d", i)))); err != nil {
			return fmt.Errorf("stream send %d failed: %w", i, err)
		}
	}
	select {
	case <-confirmDone:
	case <-time.After(5 * time.Second):
		return fmt.Errorf("timed out waiting for stream confirms (%d/3)", confirmed.Load())
	}
	_ = prod.Close()

	var mu sync.Mutex
	got := make([]string, 0, 3)
	recvDone := make(chan struct{})
	cons, err := env.NewConsumer(streamName, func(cc stream.ConsumerContext, m *stream_amqp.Message) {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, string(m.GetData()))
		if len(got) == 3 {
			select {
			case <-recvDone:
			default:
				close(recvDone)
			}
		}
	}, stream.NewConsumerOptions().SetOffset(stream.OffsetSpecification{}.First()))
	if err != nil {
		return fmt.Errorf("new stream consumer failed: %w", err)
	}
	select {
	case <-recvDone:
	case <-time.After(5 * time.Second):
		mu.Lock()
		gotCopy := append([]string(nil), got...)
		mu.Unlock()
		return fmt.Errorf("timed out waiting for stream deliveries (%v)", gotCopy)
	}
	_ = cons.Close()

	mu.Lock()
	gotFinal := append([]string(nil), got...)
	mu.Unlock()
	log.Printf("[Go 3/7] PASS: rabbitmq/rabbitmq-stream-go-client (%v)", gotFinal)
	return nil
}

func testMqttOfficialSDK() error {
	addr := envOr("RUSTMQ_MQTT_ADDR", "127.0.0.1:21883")
	log.Printf("[Go 4/7] Official eclipse/paho.mqtt.golang (%s)...", addr)
	opts := mqtt.NewClientOptions().
		AddBroker("tcp://" + addr).
		SetClientID("paho-go-compat").
		SetUsername("guest").
		SetPassword("guest")
	client := mqtt.NewClient(opts)
	if tok := client.Connect(); !tok.WaitTimeout(5 * time.Second) {
		return fmt.Errorf("mqtt connect timed out")
	} else if tok.Error() != nil {
		return fmt.Errorf("mqtt connect failed: %w", tok.Error())
	}
	defer client.Disconnect(250)

	msgCh := make(chan string, 4)
	if tok := client.Subscribe("iot/+/temp", 1, func(_ mqtt.Client, m mqtt.Message) {
		msgCh <- fmt.Sprintf("%s=%s", m.Topic(), string(m.Payload()))
	}); !tok.WaitTimeout(5 * time.Second) {
		return fmt.Errorf("mqtt subscribe timed out")
	} else if tok.Error() != nil {
		return fmt.Errorf("mqtt subscribe failed: %w", tok.Error())
	}

	if tok := client.Publish("iot/lab1/temp", 1, false, "23.5C"); !tok.WaitTimeout(5 * time.Second) {
		return fmt.Errorf("mqtt publish qos1 timed out")
	} else if tok.Error() != nil {
		return fmt.Errorf("mqtt publish qos1 failed: %w", tok.Error())
	}
	if tok := client.Publish("iot/lab2/temp", 2, false, "24.0C"); !tok.WaitTimeout(5 * time.Second) {
		return fmt.Errorf("mqtt publish qos2 timed out")
	} else if tok.Error() != nil {
		return fmt.Errorf("mqtt publish qos2 failed: %w", tok.Error())
	}

	got := make([]string, 0, 2)
	for len(got) < 2 {
		select {
		case v := <-msgCh:
			got = append(got, v)
		case <-time.After(5 * time.Second):
			return fmt.Errorf("mqtt timed out, got %v", got)
		}
	}
	log.Printf("[Go 4/7] PASS: eclipse/paho.mqtt.golang (%v)", got)
	return nil
}

func testStompOfficialSDK() error {
	addr := envOr("RUSTMQ_STOMP_ADDR", "127.0.0.1:26161")
	log.Printf("[Go 5/7] Official go-stomp/stomp/v3 (%s)...", addr)
	conn, err := stomp.Dial("tcp", addr,
		stomp.ConnOpt.Login("guest", "guest"),
		stomp.ConnOpt.Host("/"),
	)
	if err != nil {
		return fmt.Errorf("stomp dial failed: %w", err)
	}
	defer conn.Disconnect()

	sub, err := conn.Subscribe("/queue/go.stomp.q", stomp.AckClientIndividual)
	if err != nil {
		return fmt.Errorf("stomp subscribe failed: %w", err)
	}
	defer sub.Unsubscribe()

	tx := conn.Begin()
	if err := tx.Send("/queue/go.stomp.q", "text/plain", []byte("stomp-tx-payload")); err != nil {
		return fmt.Errorf("stomp tx send failed: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("stomp tx commit failed: %w", err)
	}

	select {
	case msg := <-sub.C:
		if msg.Err != nil {
			return fmt.Errorf("stomp recv err: %w", msg.Err)
		}
		if string(msg.Body) != "stomp-tx-payload" {
			return fmt.Errorf("stomp body mismatch: %q", string(msg.Body))
		}
		if err := conn.Ack(msg); err != nil {
			return fmt.Errorf("stomp ack failed: %w", err)
		}
	case <-time.After(5 * time.Second):
		return fmt.Errorf("stomp timed out waiting for message")
	}

	log.Println("[Go 5/7] PASS: go-stomp/stomp/v3")
	return nil
}

func testRocketMQ4xOfficialSDK() error {
	nsAddr := envOr("RUSTMQ_NAMESRV_ADDR", "127.0.0.1:29876")
	log.Printf("[Go 6/7] Official apache/rocketmq-client-go/v2 (%s)...", nsAddr)
	ns := []string{nsAddr}
	topic := "GoCompat4xTopic"

	p, err := rocketmq.NewProducer(
		producer.WithNameServer(ns),
		producer.WithGroupName("go4x-compat-prod"),
		producer.WithRetry(2),
	)
	if err != nil {
		return err
	}
	if err := p.Start(); err != nil {
		return err
	}
	defer p.Shutdown()

	for i := 0; i < 3; i++ {
		msg := primitive.NewMessage(topic, []byte(fmt.Sprintf("rmq4x-%d", i)))
		msg.WithTag("Tag4x")
		msg.WithProperty("tier", "gold")
		res, err := p.SendSync(context.Background(), msg)
		if err != nil || res.Status != primitive.SendOK {
			return fmt.Errorf("send %d failed: %v %+v", i, err, res)
		}
	}

	var mu sync.Mutex
	got := make(map[string]bool)
	done := make(chan struct{})
	c, err := rocketmq.NewPushConsumer(
		consumer.WithNameServer(ns),
		consumer.WithGroupName("go4x-compat-cons"),
		consumer.WithConsumeFromWhere(consumer.ConsumeFromFirstOffset),
	)
	if err != nil {
		return err
	}
	if err := c.Subscribe(topic, consumer.MessageSelector{Type: consumer.TAG, Expression: "Tag4x"},
		func(_ context.Context, msgs ...*primitive.MessageExt) (consumer.ConsumeResult, error) {
			mu.Lock()
			defer mu.Unlock()
			for _, m := range msgs {
				got[string(m.Body)] = true
				if len(got) == 3 {
					select {
					case <-done:
					default:
						close(done)
					}
				}
			}
			return consumer.ConsumeSuccess, nil
		}); err != nil {
		return err
	}
	if err := c.Start(); err != nil {
		return err
	}
	defer c.Shutdown()

	select {
	case <-done:
		log.Println("[Go 6/7] PASS: apache/rocketmq-client-go/v2")
		return nil
	case <-time.After(15 * time.Second):
		mu.Lock()
		count := len(got)
		mu.Unlock()
		return fmt.Errorf("rocketmq 4.x timed out, got %d/3", count)
	}
}

func testRocketMQ5xOfficialGrpcSDK() error {
	endpoint := envOr("RUSTMQ_GRPC_ADDR", "127.0.0.1:28081")
	log.Printf("[Go 7/7] Official apache/rocketmq-clients/golang/v5 (%s)...", endpoint)
	rmq5.EnableSsl = false
	rmq5.ResetLogger()
	topic := "GoCompat5xTopic"

	p, err := rmq5.NewProducer(
		&rmq5.Config{
			Endpoint:    endpoint,
			Credentials: &credentials.SessionCredentials{},
		},
		rmq5.WithTopics(topic),
	)
	if err != nil {
		return fmt.Errorf("rmq5 new producer failed: %w", err)
	}
	if err := p.Start(); err != nil {
		return fmt.Errorf("rmq5 producer start failed: %w", err)
	}
	defer p.GracefulStop()

	msg := &rmq5.Message{
		Topic: topic,
		Body:  []byte("hello-rocketmq-5x-official-sdk"),
	}
	msg.SetTag("Tag5x")
	msg.SetKeys("key5x")
	resp, err := p.Send(context.Background(), msg)
	if err != nil || len(resp) == 0 {
		return fmt.Errorf("rmq5 send failed: err=%v resp=%+v", err, resp)
	}

	sc, err := rmq5.NewSimpleConsumer(
		&rmq5.Config{
			Endpoint:      endpoint,
			ConsumerGroup: "go5x-compat-cons",
			Credentials:   &credentials.SessionCredentials{},
		},
		rmq5.WithSimpleAwaitDuration(3*time.Second),
		rmq5.WithSimpleSubscriptionExpressions(map[string]*rmq5.FilterExpression{
			topic: rmq5.NewFilterExpression("Tag5x"),
		}),
	)
	if err != nil {
		return fmt.Errorf("rmq5 new simple consumer failed: %w", err)
	}
	if err := sc.Start(); err != nil {
		return fmt.Errorf("rmq5 simple consumer start failed: %w", err)
	}
	defer sc.GracefulStop()

	mvs, err := sc.Receive(context.Background(), 4, 15*time.Second)
	if err != nil || len(mvs) == 0 {
		return fmt.Errorf("rmq5 receive failed: err=%v count=%d", err, len(mvs))
	}
	if string(mvs[0].GetBody()) != "hello-rocketmq-5x-official-sdk" {
		return fmt.Errorf("rmq5 body mismatch: %q", string(mvs[0].GetBody()))
	}
	if err := sc.Ack(context.Background(), mvs[0]); err != nil {
		return fmt.Errorf("rmq5 ack failed: %w", err)
	}

	log.Println("[Go 7/7] PASS: apache/rocketmq-clients/golang/v5")
	return nil
}

func main() {
	tests := []struct {
		name string
		fn   func() error
	}{
		{"Go AMQP 0-9-1", testAmqp091OfficialSDK},
		{"Go AMQP 1.0", testAmqp10OfficialSDK},
		{"Go RabbitMQ Stream", testRabbitMQStreamOfficialSDK},
		{"Go MQTT 3.1.1", testMqttOfficialSDK},
		{"Go STOMP 1.2", testStompOfficialSDK},
		{"Go RocketMQ 4.x", testRocketMQ4xOfficialSDK},
		{"Go RocketMQ 5.x gRPC", testRocketMQ5xOfficialGrpcSDK},
	}

	failed := 0
	for _, tc := range tests {
		if err := tc.fn(); err != nil {
			log.Printf("FAIL [%s]: %v", tc.name, err)
			failed++
		}
	}
	if failed > 0 {
		log.Fatalf("%d/%d Go official SDK suites failed!", failed, len(tests))
	}
	log.Println("ALL 7/7 GO OFFICIAL SDK SUITES PASSED!")
}
