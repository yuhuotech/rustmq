package compat

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Azure/go-amqp"
	amqp091 "github.com/rabbitmq/amqp091-go"
)

func dialAmqp10(t *testing.T) (*amqp.Conn, *amqp.Session) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := amqp.Dial(ctx, "amqp://"+rustmqAmqpAddr(), &amqp.ConnOptions{
		SASLType: amqp.SASLTypePlain("guest", "guest"),
	})
	if err != nil {
		t.Fatalf("amqp 1.0 dial failed: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	sess, err := conn.NewSession(ctx, nil)
	if err != nil {
		t.Fatalf("amqp 1.0 new session failed: %v", err)
	}
	t.Cleanup(func() {
		cCtx, cCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cCancel()
		_ = sess.Close(cCtx)
	})
	return conn, sess
}

func TestAMQP10_QueueSendReceiveAndProperties(t *testing.T) {
	_, sess := dialAmqp10(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	q := uniqueName("q.amqp10.props")
	addr := "/queues/" + q

	sender, err := sess.NewSender(ctx, addr, nil)
	if err != nil {
		t.Fatalf("new sender %s: %v", addr, err)
	}
	defer sender.Close(ctx)

	msg := &amqp.Message{
		Data: [][]byte{[]byte("amqp10-props-payload")},
		Properties: &amqp.MessageProperties{
			MessageID:     "id-1001",
			CorrelationID: "corr-2002",
			Subject:       ptrStr("orders.created"),
			ContentType:   ptrStr("application/json"),
			ReplyTo:       ptrStr("/queues/reply.target"),
		},
		ApplicationProperties: map[string]any{
			"region": "us-east",
			"retry":  int64(3),
			"urgent": true,
		},
	}
	if err := sender.Send(ctx, msg, nil); err != nil {
		t.Fatalf("send: %v", err)
	}

	receiver, err := sess.NewReceiver(ctx, addr, nil)
	if err != nil {
		t.Fatalf("new receiver %s: %v", addr, err)
	}
	defer receiver.Close(ctx)

	got, err := receiver.Receive(ctx, nil)
	if err != nil {
		t.Fatalf("receive: %v", err)
	}
	if string(got.GetData()) != "amqp10-props-payload" {
		t.Fatalf("payload mismatch: %q", string(got.GetData()))
	}
	if got.Properties == nil {
		t.Fatalf("received message missing Properties")
	}
	if got.Properties.MessageID != "id-1001" {
		t.Fatalf("MessageID mismatch: got %#v, want id-1001", got.Properties.MessageID)
	}
	if got.Properties.CorrelationID != "corr-2002" {
		t.Fatalf("CorrelationID mismatch: got %#v, want corr-2002", got.Properties.CorrelationID)
	}
	if got.Properties.Subject == nil || *got.Properties.Subject != "orders.created" {
		gotSubj := "<nil>"
		if got.Properties.Subject != nil {
			gotSubj = *got.Properties.Subject
		}
		t.Fatalf("Subject mismatch: got %q, want %q", gotSubj, "orders.created")
	}
	if got.Properties.ContentType == nil || *got.Properties.ContentType != "application/json" {
		gotCT := "<nil>"
		if got.Properties.ContentType != nil {
			gotCT = *got.Properties.ContentType
		}
		t.Fatalf("ContentType mismatch: got %q, want %q", gotCT, "application/json")
	}
	if got.Properties.ReplyTo == nil || *got.Properties.ReplyTo != "/queues/reply.target" {
		gotRT := "<nil>"
		if got.Properties.ReplyTo != nil {
			gotRT = *got.Properties.ReplyTo
		}
		t.Fatalf("ReplyTo mismatch: got %q, want %q", gotRT, "/queues/reply.target")
	}
	if got.ApplicationProperties["region"] != "us-east" || got.ApplicationProperties["urgent"] != true {
		t.Fatalf("ApplicationProperties mismatch: %#v", got.ApplicationProperties)
	}
	if err := receiver.AcceptMessage(ctx, got); err != nil {
		t.Fatalf("accept: %v", err)
	}
}

func TestAMQP10_ExchangeTargetSendAndBoundQueueReceive(t *testing.T) {
	// Pre-declare exchange and bound queue via AMQP 0-9-1 (RabbitMQ topology standard).
	_, ch091 := dialAmqp091(t)
	ex := uniqueName("ex.amqp10.topic")
	q := uniqueName("q.amqp10.bound")
	if err := ch091.ExchangeDeclare(ex, "topic", false, true, false, false, nil); err != nil {
		t.Fatalf("declare ex: %v", err)
	}
	if _, err := ch091.QueueDeclare(q, false, true, false, false, nil); err != nil {
		t.Fatalf("declare q: %v", err)
	}
	if err := ch091.QueueBind(q, "sensor.#", ex, false, nil); err != nil {
		t.Fatalf("bind q: %v", err)
	}

	_, sess := dialAmqp10(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	targetAddr := fmt.Sprintf("/exchanges/%s/sensor.room1.temp", ex)
	sender, err := sess.NewSender(ctx, targetAddr, nil)
	if err != nil {
		t.Fatalf("new exchange sender %s: %v", targetAddr, err)
	}
	defer sender.Close(ctx)

	if err := sender.Send(ctx, &amqp.Message{
		Data: [][]byte{[]byte("temp=22.4")},
	}, nil); err != nil {
		t.Fatalf("send to exchange target: %v", err)
	}

	receiver, err := sess.NewReceiver(ctx, "/queues/"+q, nil)
	if err != nil {
		t.Fatalf("new queue receiver: %v", err)
	}
	defer receiver.Close(ctx)

	got, err := receiver.Receive(ctx, nil)
	if err != nil {
		t.Fatalf("receive: %v", err)
	}
	if string(got.GetData()) != "temp=22.4" {
		t.Fatalf("exchange-routed body mismatch: %q", string(got.GetData()))
	}
	if err := receiver.AcceptMessage(ctx, got); err != nil {
		t.Fatalf("accept: %v", err)
	}
}

func TestAMQP10_SettlementOutcomes_AcceptRejectReleaseModify(t *testing.T) {
	// Pre-create queue with DLX via AMQP 0-9-1 so Rejected outcome dead-letters cleanly.
	_, ch091 := dialAmqp091(t)
	dlx := uniqueName("ex.amqp10.dlx")
	dlq := uniqueName("q.amqp10.dlq")
	q := uniqueName("q.amqp10.settle")
	if err := ch091.ExchangeDeclare(dlx, "direct", false, true, false, false, nil); err != nil {
		t.Fatalf("declare dlx: %v", err)
	}
	if _, err := ch091.QueueDeclare(dlq, false, true, false, false, nil); err != nil {
		t.Fatalf("declare dlq: %v", err)
	}
	if err := ch091.QueueBind(dlq, "dead", dlx, false, nil); err != nil {
		t.Fatalf("bind dlq: %v", err)
	}
	if _, err := ch091.QueueDeclare(q, false, true, false, false, amqp091.Table{
		"x-dead-letter-exchange":    dlx,
		"x-dead-letter-routing-key": "dead",
	}); err != nil {
		t.Fatalf("declare q: %v", err)
	}

	_, sess := dialAmqp10(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sender, err := sess.NewSender(ctx, "/queues/"+q, nil)
	if err != nil {
		t.Fatalf("new sender: %v", err)
	}
	defer sender.Close(ctx)

	sendOne := func(body string) {
		t.Helper()
		if err := sender.Send(ctx, &amqp.Message{Data: [][]byte{[]byte(body)}}, nil); err != nil {
			t.Fatalf("send %q: %v", body, err)
		}
	}

	receiver, err := sess.NewReceiver(ctx, "/queues/"+q, &amqp.ReceiverOptions{Credit: 1})
	if err != nil {
		t.Fatalf("new receiver: %v", err)
	}
	defer receiver.Close(ctx)

	// 1. AcceptMessage
	sendOne("outcome-accept")
	mAccept, err := receiver.Receive(ctx, nil)
	if err != nil || string(mAccept.GetData()) != "outcome-accept" {
		t.Fatalf("recv accept msg failed: err=%v", err)
	}
	if err := receiver.AcceptMessage(ctx, mAccept); err != nil {
		t.Fatalf("AcceptMessage failed: %v", err)
	}

	// 2. RejectMessage -> dead-letters to DLX
	sendOne("outcome-reject")
	mReject, err := receiver.Receive(ctx, nil)
	if err != nil || string(mReject.GetData()) != "outcome-reject" {
		t.Fatalf("recv reject msg failed: err=%v", err)
	}
	if err := receiver.RejectMessage(ctx, mReject, &amqp.Error{
		Condition:   amqp.ErrCond("amqp:internal-error"),
		Description: "reject-to-dlx",
	}); err != nil {
		t.Fatalf("RejectMessage failed: %v", err)
	}
	waitUntil(t, 2*time.Second, 25*time.Millisecond, func() bool {
		m, ok, err := ch091.Get(dlq, true)
		return err == nil && ok && string(m.Body) == "outcome-reject"
	}, "rejected AMQP 1.0 message to appear in DLQ")

	// 3. ReleaseMessage -> requeues and redelivers with incremented delivery count
	sendOne("outcome-release")
	mRel1, err := receiver.Receive(ctx, nil)
	if err != nil || string(mRel1.GetData()) != "outcome-release" {
		t.Fatalf("recv release-1 failed: err=%v", err)
	}
	if err := receiver.ReleaseMessage(ctx, mRel1); err != nil {
		t.Fatalf("ReleaseMessage failed: %v", err)
	}
	mRel2, err := receiver.Receive(ctx, nil)
	if err != nil {
		t.Fatalf("recv after ReleaseMessage failed: %v", err)
	}
	if string(mRel2.GetData()) != "outcome-release" {
		t.Fatalf("redelivered body after release mismatch: %q", string(mRel2.GetData()))
	}
	if mRel2.Header == nil || mRel2.Header.DeliveryCount < 1 {
		var dc uint32
		if mRel2.Header != nil {
			dc = mRel2.Header.DeliveryCount
		}
		t.Fatalf("expected incremented DeliveryCount >= 1 after ReleaseMessage requeue, got %d", dc)
	}
	if err := receiver.AcceptMessage(ctx, mRel2); err != nil {
		t.Fatalf("accept after release: %v", err)
	}

	// 4. ModifyMessage (DeliveryFailed=true) -> requeues with incremented delivery count
	sendOne("outcome-modify")
	mMod1, err := receiver.Receive(ctx, nil)
	if err != nil || string(mMod1.GetData()) != "outcome-modify" {
		t.Fatalf("recv modify-1 failed: err=%v", err)
	}
	if err := receiver.ModifyMessage(ctx, mMod1, &amqp.ModifyMessageOptions{
		DeliveryFailed: true,
	}); err != nil {
		t.Fatalf("ModifyMessage failed: %v", err)
	}
	mMod2, err := receiver.Receive(ctx, nil)
	if err != nil {
		t.Fatalf("recv after ModifyMessage failed: %v", err)
	}
	if string(mMod2.GetData()) != "outcome-modify" {
		t.Fatalf("redelivered body after modify mismatch: %q", string(mMod2.GetData()))
	}
	if mMod2.Header == nil || mMod2.Header.DeliveryCount < 1 {
		var dc uint32
		if mMod2.Header != nil {
			dc = mMod2.Header.DeliveryCount
		}
		t.Fatalf("expected DeliveryCount >= 1 after ModifyMessage(DeliveryFailed=true), got %d", dc)
	}
	if err := receiver.AcceptMessage(ctx, mMod2); err != nil {
		t.Fatalf("accept after modify: %v", err)
	}
}

func TestAMQP10_LargeMultiFrameTransfer(t *testing.T) {
	_, sess := dialAmqp10(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	q := uniqueName("q.amqp10.large")
	addr := "/queues/" + q

	// 180 KiB payload (> 150 KiB) requiring multi-frame Transfer assembly.
	payload := make([]byte, 180*1024+19)
	for i := range payload {
		payload[i] = byte((i*13 + 7) & 0xff)
	}

	sender, err := sess.NewSender(ctx, addr, nil)
	if err != nil {
		t.Fatalf("new sender: %v", err)
	}
	defer sender.Close(ctx)
	if err := sender.Send(ctx, &amqp.Message{Data: [][]byte{payload}}, nil); err != nil {
		t.Fatalf("send large message: %v", err)
	}

	receiver, err := sess.NewReceiver(ctx, addr, nil)
	if err != nil {
		t.Fatalf("new receiver: %v", err)
	}
	defer receiver.Close(ctx)
	got, err := receiver.Receive(ctx, nil)
	if err != nil {
		t.Fatalf("receive large message: %v", err)
	}
	if !bytes.Equal(got.GetData(), payload) {
		t.Fatalf("large AMQP 1.0 payload mismatch: got len=%d want len=%d", len(got.GetData()), len(payload))
	}
	if err := receiver.AcceptMessage(ctx, got); err != nil {
		t.Fatalf("accept large: %v", err)
	}
}

func TestAMQP10_AnonymousRelayRouting(t *testing.T) {
	_, sess := dialAmqp10(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	q1 := uniqueName("q.amqp10.anon1")
	q2 := uniqueName("q.amqp10.anon2")

	// Pre-create queues via AMQP 0-9-1 so both destinations exist.
	_, ch091 := dialAmqp091(t)
	for _, q := range []string{q1, q2} {
		if _, err := ch091.QueueDeclare(q, false, true, false, false, nil); err != nil {
			t.Fatalf("declare %s: %v", q, err)
		}
	}

	// Anonymous sender (empty target address); destination is chosen per message via Properties.To.
	sender, err := sess.NewSender(ctx, "", nil)
	if err != nil {
		t.Fatalf("new anonymous sender: %v", err)
	}
	defer sender.Close(ctx)

	if err := sender.Send(ctx, &amqp.Message{
		Properties: &amqp.MessageProperties{To: ptrStr("/queues/" + q1)},
		Data:       [][]byte{[]byte("to-queue-1")},
	}, nil); err != nil {
		t.Fatalf("anonymous send to q1: %v", err)
	}
	if err := sender.Send(ctx, &amqp.Message{
		Properties: &amqp.MessageProperties{To: ptrStr("/queues/" + q2)},
		Data:       [][]byte{[]byte("to-queue-2")},
	}, nil); err != nil {
		t.Fatalf("anonymous send to q2: %v", err)
	}

	for _, tc := range []struct{ q, want string }{{q1, "to-queue-1"}, {q2, "to-queue-2"}} {
		r, err := sess.NewReceiver(ctx, "/queues/"+tc.q, nil)
		if err != nil {
			t.Fatalf("receiver %s: %v", tc.q, err)
		}
		m, err := r.Receive(ctx, nil)
		if err != nil {
			t.Fatalf("receive %s: %v", tc.q, err)
		}
		if string(m.GetData()) != tc.want {
			t.Fatalf("anonymous relay %s mismatch: got %q want %q", tc.q, string(m.GetData()), tc.want)
		}
		if err := r.AcceptMessage(ctx, m); err != nil {
			t.Fatalf("accept %s: %v", tc.q, err)
		}
		_ = r.Close(ctx)
	}
}

func TestAMQP10_CrossProtocolInterop_WithAMQP091(t *testing.T) {
	_, ch091 := dialAmqp091(t)
	if err := ch091.Confirm(false); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	confirms := ch091.NotifyPublish(make(chan amqp091.Confirmation, 8))

	_, sess10 := dialAmqp10(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Direction 1: AMQP 1.0 -> AMQP 0-9-1
	q10to091 := uniqueName("q.interop.10to091")
	if _, err := ch091.QueueDeclare(q10to091, false, true, false, false, nil); err != nil {
		t.Fatalf("declare q10to091: %v", err)
	}
	sender10, err := sess10.NewSender(ctx, "/queues/"+q10to091, nil)
	if err != nil {
		t.Fatalf("new sender10: %v", err)
	}
	if err := sender10.Send(ctx, &amqp.Message{
		Data: [][]byte{[]byte("from-10-to-091")},
		Properties: &amqp.MessageProperties{
			ContentType:   ptrStr("text/plain"),
			CorrelationID: "interop-c1",
		},
		ApplicationProperties: map[string]any{"origin": "amqp10"},
	}, nil); err != nil {
		t.Fatalf("sender10 send: %v", err)
	}
	_ = sender10.Close(ctx)

	m091, ok, err := ch091.Get(q10to091, true)
	if err != nil || !ok {
		t.Fatalf("amqp091 get from amqp10 failed: ok=%v err=%v", ok, err)
	}
	if string(m091.Body) != "from-10-to-091" || m091.CorrelationId != "interop-c1" || m091.Headers["origin"] != "amqp10" {
		t.Fatalf("AMQP 1.0 -> 0-9-1 interop mismatch: body=%q corr=%q headers=%#v", string(m091.Body), m091.CorrelationId, m091.Headers)
	}

	// Direction 2: AMQP 0-9-1 -> AMQP 1.0
	q091to10 := uniqueName("q.interop.091to10")
	if _, err := ch091.QueueDeclare(q091to10, false, true, false, false, nil); err != nil {
		t.Fatalf("declare q091to10: %v", err)
	}
	mustPublishConfirm(t, ch091, confirms, "", q091to10, false, amqp091.Publishing{
		ContentType:   "text/plain",
		CorrelationId: "interop-c2",
		Headers:       amqp091.Table{"origin": "amqp091"},
		Body:          []byte("from-091-to-10"),
	})

	recv10, err := sess10.NewReceiver(ctx, "/queues/"+q091to10, nil)
	if err != nil {
		t.Fatalf("new recv10: %v", err)
	}
	defer recv10.Close(ctx)
	m10, err := recv10.Receive(ctx, nil)
	if err != nil {
		t.Fatalf("recv10 receive: %v", err)
	}
	if string(m10.GetData()) != "from-091-to-10" {
		t.Fatalf("AMQP 0-9-1 -> 1.0 body mismatch: %q", string(m10.GetData()))
	}
	if m10.Properties == nil || m10.Properties.CorrelationID != "interop-c2" {
		t.Fatalf("AMQP 0-9-1 -> 1.0 CorrelationID mismatch: %#v", m10.Properties)
	}
	if m10.ApplicationProperties["origin"] != "amqp091" {
		t.Fatalf("AMQP 0-9-1 -> 1.0 ApplicationProperties mismatch: %#v", m10.ApplicationProperties)
	}
	if err := recv10.AcceptMessage(ctx, m10); err != nil {
		t.Fatalf("recv10 accept: %v", err)
	}
}

func TestAMQP10_InvalidSASLPlainRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := amqp.Dial(ctx, "amqp://"+rustmqAmqpAddr(), &amqp.ConnOptions{
		SASLType: amqp.SASLTypePlain("guest", "definitely-wrong-pass"),
	})
	if err == nil {
		_ = conn.Close()
		t.Fatalf("expected AMQP 1.0 SASL PLAIN auth failure, but dial succeeded")
	}
}
