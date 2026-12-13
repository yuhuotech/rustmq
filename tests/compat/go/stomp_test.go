package compat

import (
	"bytes"
	"testing"
	"time"

	"github.com/go-stomp/stomp/v3"
	amqp091 "github.com/rabbitmq/amqp091-go"
)

func dialStomp(t *testing.T) *stomp.Conn {
	t.Helper()
	conn, err := stomp.Dial("tcp", rustmqStompAddr(),
		stomp.ConnOpt.Login("guest", "guest"),
		stomp.ConnOpt.Host("/"),
		stomp.ConnOpt.HeartBeat(0, 0),
	)
	if err != nil {
		t.Fatalf("stomp dial %s failed: %v", rustmqStompAddr(), err)
	}
	t.Cleanup(func() { _ = conn.Disconnect() })
	return conn
}

func recvStompMsg(t *testing.T, sub *stomp.Subscription, timeout time.Duration) *stomp.Message {
	t.Helper()
	select {
	case msg, ok := <-sub.C:
		if !ok {
			t.Fatalf("stomp subscription channel closed unexpectedly")
		}
		if msg.Err != nil {
			t.Fatalf("stomp subscription received error: %v", msg.Err)
		}
		return msg
	case <-time.After(timeout):
		t.Fatalf("timed out after %v waiting for STOMP message", timeout)
		return nil
	}
}

func TestSTOMP_QueueAckModes_AutoClientIndividual(t *testing.T) {
	// 1. AckAuto
	conn := dialStomp(t)
	qAuto := "/queue/" + uniqueName("stomp.auto")
	subAuto, err := conn.Subscribe(qAuto, stomp.AckAuto, stomp.SubscribeOpt.Receipt(""))
	if err != nil {
		t.Fatalf("subscribe AckAuto: %v", err)
	}
	if err := conn.Send(qAuto, "text/plain", []byte("auto-msg"), stomp.SendOpt.Receipt); err != nil {
		t.Fatalf("send AckAuto: %v", err)
	}
	mAuto := recvStompMsg(t, subAuto, 3*time.Second)
	if string(mAuto.Body) != "auto-msg" {
		t.Fatalf("AckAuto body mismatch: %q", string(mAuto.Body))
	}
	_ = subAuto.Unsubscribe()

	// 2. AckClient (cumulative): receive 2 messages, ACK only the 2nd -> both must be acknowledged.
	qClient := "/queue/" + uniqueName("stomp.client")
	cCum, err := stomp.Dial("tcp", rustmqStompAddr(), stomp.ConnOpt.Login("guest", "guest"), stomp.ConnOpt.Host("/"))
	if err != nil {
		t.Fatalf("dial cCum: %v", err)
	}
	subCum, err := cCum.Subscribe(qClient, stomp.AckClient, stomp.SubscribeOpt.Receipt(""))
	if err != nil {
		t.Fatalf("subscribe AckClient: %v", err)
	}
	for _, body := range []string{"cum-1", "cum-2"} {
		if err := conn.Send(qClient, "text/plain", []byte(body), stomp.SendOpt.Receipt); err != nil {
			t.Fatalf("send %s: %v", body, err)
		}
	}
	cm1 := recvStompMsg(t, subCum, 3*time.Second)
	cm2 := recvStompMsg(t, subCum, 3*time.Second)
	if string(cm1.Body) != "cum-1" || string(cm2.Body) != "cum-2" {
		t.Fatalf("AckClient bodies mismatch: %q, %q", string(cm1.Body), string(cm2.Body))
	}
	// Cumulative ACK on cm2 acknowledges cm1 as well.
	if err := cCum.Ack(cm2); err != nil {
		t.Fatalf("cumulative ack cm2: %v", err)
	}
	_ = cCum.Disconnect()

	// Verify queue is empty on a fresh connection.
	subVerifyEmpty, err := conn.Subscribe(qClient, stomp.AckAuto, stomp.SubscribeOpt.Receipt(""))
	if err != nil {
		t.Fatalf("subscribe verify empty: %v", err)
	}
	select {
	case leaked := <-subVerifyEmpty.C:
		if leaked != nil && leaked.Err == nil {
			t.Fatalf("AckClient cumulative ACK failed: message %q was redelivered", string(leaked.Body))
		}
	case <-time.After(250 * time.Millisecond):
	}
	_ = subVerifyEmpty.Unsubscribe()

	// 3. AckClientIndividual: receive 2 messages, ACK only the 2nd -> disconnect -> 1st MUST be redelivered.
	qIndiv := "/queue/" + uniqueName("stomp.indiv")
	cInd, err := stomp.Dial("tcp", rustmqStompAddr(), stomp.ConnOpt.Login("guest", "guest"), stomp.ConnOpt.Host("/"))
	if err != nil {
		t.Fatalf("dial cInd: %v", err)
	}
	subInd, err := cInd.Subscribe(qIndiv, stomp.AckClientIndividual, stomp.SubscribeOpt.Receipt(""))
	if err != nil {
		t.Fatalf("subscribe AckClientIndividual: %v", err)
	}
	for _, body := range []string{"ind-1", "ind-2"} {
		if err := conn.Send(qIndiv, "text/plain", []byte(body), stomp.SendOpt.Receipt); err != nil {
			t.Fatalf("send %s: %v", body, err)
		}
	}
	im1 := recvStompMsg(t, subInd, 3*time.Second)
	im2 := recvStompMsg(t, subInd, 3*time.Second)
	if string(im1.Body) != "ind-1" || string(im2.Body) != "ind-2" {
		t.Fatalf("AckClientIndividual bodies mismatch: %q, %q", string(im1.Body), string(im2.Body))
	}
	// Only ack im2; leave im1 unacked and disconnect.
	if err := cInd.Ack(im2); err != nil {
		t.Fatalf("individual ack im2: %v", err)
	}
	_ = cInd.Disconnect()

	subRedel, err := conn.Subscribe(qIndiv, stomp.AckAuto, stomp.SubscribeOpt.Receipt(""))
	if err != nil {
		t.Fatalf("subscribe redelivery check: %v", err)
	}
	defer subRedel.Unsubscribe()
	redel := recvStompMsg(t, subRedel, 3*time.Second)
	if string(redel.Body) != "ind-1" {
		t.Fatalf("expected unacked ind-1 redelivered, got %q", string(redel.Body))
	}
}

func TestSTOMP_TopicFanoutAndExchangeRouting(t *testing.T) {
	conn1 := dialStomp(t)
	conn2 := dialStomp(t)

	// 1. /topic/ fanout to multiple subscribers
	topicDest := "/topic/" + uniqueName("stomp.fanout")
	sub1, err := conn1.Subscribe(topicDest, stomp.AckAuto, stomp.SubscribeOpt.Receipt(""))
	if err != nil {
		t.Fatalf("sub1 topic: %v", err)
	}
	defer sub1.Unsubscribe()
	sub2, err := conn2.Subscribe(topicDest, stomp.AckAuto, stomp.SubscribeOpt.Receipt(""))
	if err != nil {
		t.Fatalf("sub2 topic: %v", err)
	}
	defer sub2.Unsubscribe()

	if err := conn1.Send(topicDest, "text/plain", []byte("topic-broadcast"), stomp.SendOpt.Receipt); err != nil {
		t.Fatalf("send topic: %v", err)
	}
	m1 := recvStompMsg(t, sub1, 3*time.Second)
	m2 := recvStompMsg(t, sub2, 3*time.Second)
	if string(m1.Body) != "topic-broadcast" || string(m2.Body) != "topic-broadcast" {
		t.Fatalf("topic fanout mismatch: s1=%q s2=%q", string(m1.Body), string(m2.Body))
	}

	// 2. /exchange/<ex>/<rk> routing to bound AMQP queue
	_, ch091 := dialAmqp091(t)
	ex := uniqueName("ex.stomp.direct")
	q := uniqueName("q.stomp.exbound")
	if err := ch091.ExchangeDeclare(ex, "direct", false, true, false, false, nil); err != nil {
		t.Fatalf("declare ex: %v", err)
	}
	if _, err := ch091.QueueDeclare(q, false, true, false, false, nil); err != nil {
		t.Fatalf("declare q: %v", err)
	}
	if err := ch091.QueueBind(q, "orders.vip", ex, false, nil); err != nil {
		t.Fatalf("bind q: %v", err)
	}

	if err := conn1.Send("/exchange/"+ex+"/orders.vip", "text/plain", []byte("via-stomp-exchange"), stomp.SendOpt.Receipt); err != nil {
		t.Fatalf("send /exchange/%s/orders.vip: %v", ex, err)
	}
	d, ok, err := ch091.Get(q, true)
	if err != nil || !ok || string(d.Body) != "via-stomp-exchange" {
		t.Fatalf("/exchange routing mismatch: ok=%v body=%q err=%v", ok, string(d.Body), err)
	}
}

func TestSTOMP_TransactionCommitAndAbort(t *testing.T) {
	conn := dialStomp(t)
	dest := "/queue/" + uniqueName("stomp.tx")

	sub, err := conn.Subscribe(dest, stomp.AckClientIndividual, stomp.SubscribeOpt.Receipt(""))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer sub.Unsubscribe()

	// Abort transaction -> must NOT be delivered.
	txAbort := conn.Begin()
	if err := txAbort.Send(dest, "text/plain", []byte("aborted-tx-msg")); err != nil {
		t.Fatalf("txAbort send: %v", err)
	}
	if err := txAbort.Abort(); err != nil {
		t.Fatalf("txAbort abort: %v", err)
	}

	// Commit transaction -> MUST be delivered.
	txCommit := conn.Begin()
	if err := txCommit.Send(dest, "text/plain", []byte("committed-tx-msg")); err != nil {
		t.Fatalf("txCommit send: %v", err)
	}
	if err := txCommit.Commit(); err != nil {
		t.Fatalf("txCommit commit: %v", err)
	}

	m := recvStompMsg(t, sub, 3*time.Second)
	if string(m.Body) != "committed-tx-msg" {
		t.Fatalf("STOMP tx body mismatch: got %q, want committed-tx-msg", string(m.Body))
	}
	if err := conn.Ack(m); err != nil {
		t.Fatalf("ack committed msg: %v", err)
	}
}

func TestSTOMP_NackRedelivery(t *testing.T) {
	conn := dialStomp(t)
	dest := "/queue/" + uniqueName("stomp.nack")

	sub, err := conn.Subscribe(dest, stomp.AckClientIndividual, stomp.SubscribeOpt.Receipt(""))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer sub.Unsubscribe()

	if err := conn.Send(dest, "text/plain", []byte("nack-requeue-msg"), stomp.SendOpt.Receipt); err != nil {
		t.Fatalf("send: %v", err)
	}

	// RabbitMQ STOMP spec: NACK without explicit requeue=false defaults to requeue=true -> redelivers.
	m1 := recvStompMsg(t, sub, 3*time.Second)
	if string(m1.Body) != "nack-requeue-msg" {
		t.Fatalf("first delivery mismatch: %q", string(m1.Body))
	}
	if err := conn.Nack(m1); err != nil {
		t.Fatalf("stomp Nack: %v", err)
	}

	m2 := recvStompMsg(t, sub, 3*time.Second)
	if string(m2.Body) != "nack-requeue-msg" {
		t.Fatalf("redelivery after Nack mismatch: %q", string(m2.Body))
	}
	if err := conn.Ack(m2); err != nil {
		t.Fatalf("ack redelivered msg: %v", err)
	}
}

func TestSTOMP_BinaryPayloadWithNulBytesAndCustomHeaders(t *testing.T) {
	conn := dialStomp(t)
	dest := "/queue/" + uniqueName("stomp.bin")

	sub, err := conn.Subscribe(dest, stomp.AckAuto, stomp.SubscribeOpt.Receipt(""))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer sub.Unsubscribe()

	binPayload := []byte{0x00, 0x01, 'H', 'E', 0x00, 0xFF, 0xFE, 0x00, 'L', 'O', 0x00}
	if err := conn.Send(dest, "application/octet-stream", binPayload,
		stomp.SendOpt.Receipt,
		stomp.SendOpt.Header("x-custom-app", "rustmq-qa"),
		stomp.SendOpt.Header("x-trace-id", "trace-9876"),
	); err != nil {
		t.Fatalf("send binary payload: %v", err)
	}

	m := recvStompMsg(t, sub, 3*time.Second)
	if !bytes.Equal(m.Body, binPayload) {
		t.Fatalf("binary payload with NUL bytes corrupted: got %x, want %x", m.Body, binPayload)
	}
	if m.ContentType != "application/octet-stream" {
		t.Fatalf("content-type mismatch: %q", m.ContentType)
	}
	if got := m.Header.Get("x-custom-app"); got != "rustmq-qa" {
		t.Fatalf("custom header x-custom-app mismatch: got %q, want rustmq-qa", got)
	}
	if got := m.Header.Get("x-trace-id"); got != "trace-9876" {
		t.Fatalf("custom header x-trace-id mismatch: got %q, want trace-9876", got)
	}
}

func TestSTOMP_CrossProtocolWithAMQP091AndAuthFailure(t *testing.T) {
	// 1. Bad credentials MUST be rejected by STOMP server with ERROR frame.
	badConn, err := stomp.Dial("tcp", rustmqStompAddr(),
		stomp.ConnOpt.Login("guest", "wrong-stomp-pass"),
		stomp.ConnOpt.Host("/"),
	)
	if err == nil {
		_ = badConn.Disconnect()
		t.Fatalf("expected STOMP auth failure for wrong password, but dial succeeded")
	}

	// 2. STOMP -> AMQP 0-9-1
	stompConn := dialStomp(t)
	_, ch091 := dialAmqp091(t)
	if err := ch091.Confirm(false); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	confirms := ch091.NotifyPublish(make(chan amqp091.Confirmation, 8))

	qStompTo091 := uniqueName("q.stomp.to.091")
	if _, err := ch091.QueueDeclare(qStompTo091, false, true, false, false, nil); err != nil {
		t.Fatalf("declare qStompTo091: %v", err)
	}
	if err := stompConn.Send("/queue/"+qStompTo091, "text/plain", []byte("stomp-to-amqp091"), stomp.SendOpt.Receipt); err != nil {
		t.Fatalf("stomp send: %v", err)
	}
	d, ok, err := ch091.Get(qStompTo091, true)
	if err != nil || !ok || string(d.Body) != "stomp-to-amqp091" {
		t.Fatalf("STOMP -> AMQP 0-9-1 mismatch: ok=%v body=%q err=%v", ok, string(d.Body), err)
	}

	// 3. AMQP 0-9-1 -> STOMP
	q091ToStomp := uniqueName("q.091.to.stomp")
	if _, err := ch091.QueueDeclare(q091ToStomp, false, true, false, false, nil); err != nil {
		t.Fatalf("declare q091ToStomp: %v", err)
	}
	sub, err := stompConn.Subscribe("/queue/"+q091ToStomp, stomp.AckAuto, stomp.SubscribeOpt.Receipt(""))
	if err != nil {
		t.Fatalf("stomp subscribe: %v", err)
	}
	defer sub.Unsubscribe()

	mustPublishConfirm(t, ch091, confirms, "", q091ToStomp, false, amqp091.Publishing{
		ContentType: "text/plain",
		Body:        []byte("amqp091-to-stomp"),
	})
	m := recvStompMsg(t, sub, 3*time.Second)
	if string(m.Body) != "amqp091-to-stomp" {
		t.Fatalf("AMQP 0-9-1 -> STOMP mismatch: %q", string(m.Body))
	}
}
