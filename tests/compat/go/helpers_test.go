package compat

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/rocketmq-client-go/v2/rlog"
	rmq5 "github.com/apache/rocketmq-clients/golang/v5"
	amqp091 "github.com/rabbitmq/amqp091-go"
)

var (
	nameSeq     atomic.Uint64
	runPrefix   = strconv.FormatInt(time.Now().UnixNano()%1_000_000_000, 36)
)

func init() {
	// Keep RocketMQ client SDK logs quiet so `go test -v` output remains readable.
	rlog.SetLogLevel("error")
	rmq5.EnableSsl = false
	rmq5.ResetLogger()
}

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

func rustmqHost() string {
	return envOr("RUSTMQ_HOST", "127.0.0.1")
}

func rustmqAmqpPort() int {
	return envIntOr("RUSTMQ_AMQP_PORT", 25672)
}

func rustmqAmqpAddr() string {
	return envOr("RUSTMQ_AMQP_ADDR", fmt.Sprintf("%s:%d", rustmqHost(), rustmqAmqpPort()))
}

func rustmqStreamPort() int {
	return envIntOr("RUSTMQ_STREAM_PORT", 25552)
}

func rustmqMqttAddr() string {
	return envOr("RUSTMQ_MQTT_ADDR", fmt.Sprintf("%s:21883", rustmqHost()))
}

func rustmqStompAddr() string {
	return envOr("RUSTMQ_STOMP_ADDR", fmt.Sprintf("%s:26161", rustmqHost()))
}

func rustmqMgmtAddr() string {
	return envOr("RUSTMQ_MGMT_ADDR", fmt.Sprintf("%s:25673", rustmqHost()))
}

func rustmqNameSrvAddr() string {
	return envOr("RUSTMQ_NAMESRV_ADDR", fmt.Sprintf("%s:29876", rustmqHost()))
}

func rustmqGrpcAddr() string {
	return envOr("RUSTMQ_GRPC_ADDR", fmt.Sprintf("%s:28081", rustmqHost()))
}

// uniqueName generates a collision-free identifier safe for AMQP, Stream, MQTT, STOMP, and RocketMQ names.
func uniqueName(prefix string) string {
	n := nameSeq.Add(1)
	return fmt.Sprintf("%s_%s_%d", prefix, runPrefix, n)
}

func dialAmqp091(t *testing.T) (*amqp091.Connection, *amqp091.Channel) {
	t.Helper()
	conn, err := amqp091.Dial(fmt.Sprintf("amqp://guest:guest@%s/", rustmqAmqpAddr()))
	if err != nil {
		t.Fatalf("amqp091 dial %s failed: %v", rustmqAmqpAddr(), err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("amqp091 open channel failed: %v", err)
	}
	t.Cleanup(func() { _ = ch.Close() })
	return conn, ch
}

func mustPublishConfirm(t *testing.T, ch *amqp091.Channel, confirms <-chan amqp091.Confirmation, exchange, key string, mandatory bool, msg amqp091.Publishing) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := ch.PublishWithContext(ctx, exchange, key, mandatory, false, msg); err != nil {
		t.Fatalf("publish exchange=%q key=%q failed: %v", exchange, key, err)
	}
	select {
	case c := <-confirms:
		if !c.Ack {
			t.Fatalf("publish exchange=%q key=%q was NACKed (tag=%d)", exchange, key, c.DeliveryTag)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for publish confirm (exchange=%q key=%q)", exchange, key)
	}
}

func recvDelivery(t *testing.T, ch <-chan amqp091.Delivery, timeout time.Duration) amqp091.Delivery {
	t.Helper()
	select {
	case d, ok := <-ch:
		if !ok {
			t.Fatalf("delivery channel closed unexpectedly")
		}
		return d
	case <-time.After(timeout):
		t.Fatalf("timed out after %v waiting for AMQP 0-9-1 delivery", timeout)
		return amqp091.Delivery{}
	}
}

func assertNoDelivery(t *testing.T, ch <-chan amqp091.Delivery, wait time.Duration) {
	t.Helper()
	select {
	case d, ok := <-ch:
		if ok {
			t.Fatalf("expected no delivery within %v, but received body=%q routingKey=%q", wait, string(d.Body), d.RoutingKey)
		}
	case <-time.After(wait):
	}
}

func waitUntil(t *testing.T, timeout time.Duration, interval time.Duration, fn func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(interval)
	}
	t.Fatalf("condition not met within %v: %s", timeout, desc)
}

func ptrStr(s string) *string { return &s }
