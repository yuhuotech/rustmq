package compat

import (
	"context"
	"fmt"
	"testing"
	"time"

	rmq5 "github.com/apache/rocketmq-clients/golang/v5"
	"github.com/apache/rocketmq-clients/golang/v5/credentials"
)

func newRMQ5Producer(t *testing.T, topic string, extraOpts ...rmq5.ProducerOption) rmq5.Producer {
	t.Helper()
	opts := []rmq5.ProducerOption{rmq5.WithTopics(topic)}
	opts = append(opts, extraOpts...)
	p, err := rmq5.NewProducer(&rmq5.Config{
		Endpoint:    rustmqGrpcAddr(),
		Credentials: &credentials.SessionCredentials{},
	}, opts...)
	if err != nil {
		t.Fatalf("rmq5 NewProducer: %v", err)
	}
	if err := p.Start(); err != nil {
		t.Fatalf("rmq5 Producer.Start: %v", err)
	}
	t.Cleanup(func() { _ = p.GracefulStop() })
	return p
}

func newRMQ5SimpleConsumer(t *testing.T, group, topic, tagExpr string, await time.Duration) rmq5.SimpleConsumer {
	t.Helper()
	sc, err := rmq5.NewSimpleConsumer(&rmq5.Config{
		Endpoint:      rustmqGrpcAddr(),
		ConsumerGroup: group,
		Credentials:   &credentials.SessionCredentials{},
	},
		rmq5.WithSimpleAwaitDuration(await),
		rmq5.WithSimpleSubscriptionExpressions(map[string]*rmq5.FilterExpression{
			topic: rmq5.NewFilterExpression(tagExpr),
		}),
	)
	if err != nil {
		t.Fatalf("rmq5 NewSimpleConsumer: %v", err)
	}
	if err := sc.Start(); err != nil {
		t.Fatalf("rmq5 SimpleConsumer.Start: %v", err)
	}
	t.Cleanup(func() { _ = sc.GracefulStop() })
	return sc
}

func isRMQ5NotFound(err error) bool {
	if err == nil {
		return false
	}
	if rpcErr, ok := rmq5.AsErrRpcStatus(err); ok {
		// Apache RocketMQ 5.x CODE_MESSAGE_NOT_FOUND = 40401
		return rpcErr.GetCode() == 40401
	}
	return false
}

// receiveRMQ5Until polls SimpleConsumer.Receive until at least one message arrives or deadline expires.
func receiveRMQ5Until(t *testing.T, sc rmq5.SimpleConsumer, maxNum int32, invisible time.Duration, timeout time.Duration) []*rmq5.MessageView {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		mvs, err := sc.Receive(ctx, maxNum, invisible)
		cancel()
		if err != nil {
			if isRMQ5NotFound(err) {
				time.Sleep(50 * time.Millisecond)
				continue
			}
			t.Fatalf("rmq5 Receive unexpected error: %v", err)
		}
		if len(mvs) > 0 {
			return mvs
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("rmq5 Receive timed out after %v waiting for message", timeout)
	return nil
}

func assertNoRMQ5Message(t *testing.T, sc rmq5.SimpleConsumer, wait time.Duration) {
	t.Helper()
	deadline := time.Now().Add(wait)
	for time.Now().Before(deadline) {
		rem := time.Until(deadline)
		if rem <= 0 {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), rem+500*time.Millisecond)
		mvs, err := sc.Receive(ctx, 4, 5*time.Second)
		cancel()
		if err != nil {
			if isRMQ5NotFound(err) || ctx.Err() != nil {
				continue
			}
			t.Fatalf("rmq5 Receive unexpected error while asserting empty: %v", err)
		}
		if len(mvs) > 0 {
			t.Fatalf("expected no rmq5 message, but received %q (msgId=%s)", string(mvs[0].GetBody()), mvs[0].GetMessageId())
		}
	}
}

func TestRocketMQ5x_NormalSendReceiveAndAck(t *testing.T) {
	topic := uniqueName("RMQ5xNormal")
	group := uniqueName("rmq5x_cg_normal")
	p := newRMQ5Producer(t, topic)

	msg := &rmq5.Message{
		Topic: topic,
		Body:  []byte("rmq5-normal-payload"),
	}
	msg.SetTag("NormalTag")
	msg.SetKeys("k-alpha", "k-beta")
	msg.AddProperty("env", "compat")

	receipts, err := p.Send(context.Background(), msg)
	if err != nil || len(receipts) == 0 || receipts[0].MessageID == "" {
		t.Fatalf("rmq5 Send failed: err=%v receipts=%+v", err, receipts)
	}

	sc := newRMQ5SimpleConsumer(t, group, topic, "NormalTag", 1*time.Second)
	mvs := receiveRMQ5Until(t, sc, 4, 10*time.Second, 10*time.Second)
	if len(mvs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(mvs))
	}
	mv := mvs[0]
	if string(mv.GetBody()) != "rmq5-normal-payload" {
		t.Fatalf("body mismatch: %q", string(mv.GetBody()))
	}
	if mv.GetTag() == nil || *mv.GetTag() != "NormalTag" {
		t.Fatalf("tag mismatch: %v", mv.GetTag())
	}
	if mv.GetProperties()["env"] != "compat" {
		t.Fatalf("property mismatch: %#v", mv.GetProperties())
	}
	if err := sc.Ack(context.Background(), mv); err != nil {
		t.Fatalf("rmq5 Ack failed: %v", err)
	}

	// Once acknowledged, no duplicate should be received.
	assertNoRMQ5Message(t, sc, 600*time.Millisecond)
}

func TestRocketMQ5x_FIFOMessageGroupOrdering(t *testing.T) {
	topic := uniqueName("RMQ5xFIFO")
	group := uniqueName("rmq5x_cg_fifo")
	p := newRMQ5Producer(t, topic)

	const total = 5
	msgGroup := "order-serial-group-1"
	for i := 0; i < total; i++ {
		msg := &rmq5.Message{
			Topic: topic,
			Body:  []byte(fmt.Sprintf("fifo-%d", i)),
		}
		msg.SetTag("FifoTag")
		msg.SetMessageGroup(msgGroup)
		if _, err := p.Send(context.Background(), msg); err != nil {
			t.Fatalf("FIFO send %d failed: %v", i, err)
		}
	}

	sc := newRMQ5SimpleConsumer(t, group, topic, "FifoTag", 600*time.Millisecond)

	// Receive 1st message with maxMessageNum=1 and do NOT ack yet.
	firstBatch := receiveRMQ5Until(t, sc, 1, 10*time.Second, 10*time.Second)
	if len(firstBatch) != 1 || string(firstBatch[0].GetBody()) != "fifo-0" {
		t.Fatalf("expected fifo-0 first, got len=%d body=%q", len(firstBatch), string(firstBatch[0].GetBody()))
	}

	// Serial lock verification: while fifo-0 is in-flight (unacked) for msgGroup,
	// fifo-1 of the SAME MessageGroup MUST NOT be delivered concurrently!
	assertNoRMQ5Message(t, sc, 800*time.Millisecond)

	// Ack fifo-0 -> remaining fifo-1..fifo-4 must arrive strictly in order.
	if err := sc.Ack(context.Background(), firstBatch[0]); err != nil {
		t.Fatalf("ack fifo-0: %v", err)
	}

	got := []string{"fifo-0"}
	for len(got) < total {
		mvs := receiveRMQ5Until(t, sc, 1, 10*time.Second, 10*time.Second)
		for _, mv := range mvs {
			got = append(got, string(mv.GetBody()))
			if err := sc.Ack(context.Background(), mv); err != nil {
				t.Fatalf("ack %s: %v", string(mv.GetBody()), err)
			}
		}
	}
	want := []string{"fifo-0", "fifo-1", "fifo-2", "fifo-3", "fifo-4"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("FIFO ordering violated: got %v, want %v", got, want)
	}
}

func TestRocketMQ5x_ArbitraryMillisecondDelay(t *testing.T) {
	topic := uniqueName("RMQ5xDelayMs")
	group := uniqueName("rmq5x_cg_delayms")
	p := newRMQ5Producer(t, topic)

	delayDur := 800 * time.Millisecond
	deliverAt := time.Now().Add(delayDur)
	msg := &rmq5.Message{
		Topic: topic,
		Body:  []byte("rmq5-delay-800ms"),
	}
	msg.SetTag("DelayMsTag")
	msg.SetDelayTimestamp(deliverAt)

	sentAt := time.Now()
	if _, err := p.Send(context.Background(), msg); err != nil {
		t.Fatalf("send delayed message: %v", err)
	}

	sc := newRMQ5SimpleConsumer(t, group, topic, "DelayMsTag", 500*time.Millisecond)
	mvs := receiveRMQ5Until(t, sc, 4, 10*time.Second, 10*time.Second)
	elapsed := time.Since(sentAt)

	if string(mvs[0].GetBody()) != "rmq5-delay-800ms" {
		t.Fatalf("delay body mismatch: %q", string(mvs[0].GetBody()))
	}
	if elapsed < 600*time.Millisecond {
		t.Fatalf("arbitrary ms delay delivered too early: elapsed=%v (target=%v)", elapsed, delayDur)
	}
	if err := sc.Ack(context.Background(), mvs[0]); err != nil {
		t.Fatalf("ack delayed msg: %v", err)
	}
}

func TestRocketMQ5x_ChangeInvisibleDurationAndShortInvisibleAutoRevive(t *testing.T) {
	topic := uniqueName("RMQ5xRevive")
	group := uniqueName("rmq5x_cg_revive")
	p := newRMQ5Producer(t, topic)

	msg := &rmq5.Message{
		Topic: topic,
		Body:  []byte("revive-and-extend"),
	}
	msg.SetTag("ReviveTag")
	if _, err := p.Send(context.Background(), msg); err != nil {
		t.Fatalf("send revive msg: %v", err)
	}

	sc := newRMQ5SimpleConsumer(t, group, topic, "ReviveTag", 600*time.Millisecond)

	// 1. Receive with short 1s invisible duration and do NOT Ack -> must auto-revive after ~1s!
	mvs1 := receiveRMQ5Until(t, sc, 1, 1*time.Second, 10*time.Second)
	if string(mvs1[0].GetBody()) != "revive-and-extend" {
		t.Fatalf("first receive body mismatch: %q", string(mvs1[0].GetBody()))
	}

	// Wait for auto-revive redelivery.
	mvs2 := receiveRMQ5Until(t, sc, 1, 1*time.Second, 10*time.Second)
	if string(mvs2[0].GetBody()) != "revive-and-extend" {
		t.Fatalf("revived receive body mismatch: %q", string(mvs2[0].GetBody()))
	}
	if mvs2[0].GetDeliveryAttempt() < 2 {
		t.Fatalf("expected DeliveryAttempt >= 2 after auto-revive, got %d", mvs2[0].GetDeliveryAttempt())
	}

	// 2. Extend invisible duration to 10s -> message MUST remain invisible beyond the original 1s window!
	if err := sc.ChangeInvisibleDuration(mvs2[0], 10*time.Second); err != nil {
		t.Fatalf("ChangeInvisibleDuration failed: %v", err)
	}
	assertNoRMQ5Message(t, sc, 1600*time.Millisecond)

	// 3. Ack using the updated receipt handle (SDK mutates mvs2[0].ReceiptHandle on ChangeInvisibleDuration).
	if err := sc.Ack(context.Background(), mvs2[0]); err != nil {
		t.Fatalf("Ack after ChangeInvisibleDuration failed: %v", err)
	}
}

func TestRocketMQ5x_TransactionCommitAndRollback(t *testing.T) {
	topic := uniqueName("RMQ5xTx")
	group := uniqueName("rmq5x_cg_tx")

	p := newRMQ5Producer(t, topic, rmq5.WithTransactionChecker(&rmq5.TransactionChecker{
		Check: func(_ *rmq5.MessageView) rmq5.TransactionResolution {
			return rmq5.ROLLBACK
		},
	}))

	// 1. Rollback transaction -> MUST NOT be delivered to consumer.
	txRollback := p.BeginTransaction()
	mRollback := &rmq5.Message{
		Topic: topic,
		Body:  []byte("tx5-rolled-back"),
	}
	mRollback.SetTag("TxTag")
	if _, err := p.SendWithTransaction(context.Background(), mRollback, txRollback); err != nil {
		t.Fatalf("SendWithTransaction (rollback): %v", err)
	}
	if err := txRollback.RollBack(); err != nil {
		t.Fatalf("tx.RollBack: %v", err)
	}

	// 2. Commit transaction -> MUST be delivered to consumer.
	txCommit := p.BeginTransaction()
	mCommit := &rmq5.Message{
		Topic: topic,
		Body:  []byte("tx5-committed"),
	}
	mCommit.SetTag("TxTag")
	if _, err := p.SendWithTransaction(context.Background(), mCommit, txCommit); err != nil {
		t.Fatalf("SendWithTransaction (commit): %v", err)
	}
	if err := txCommit.Commit(); err != nil {
		t.Fatalf("tx.Commit: %v", err)
	}

	sc := newRMQ5SimpleConsumer(t, group, topic, "TxTag", 800*time.Millisecond)
	mvs := receiveRMQ5Until(t, sc, 4, 10*time.Second, 10*time.Second)
	if len(mvs) != 1 || string(mvs[0].GetBody()) != "tx5-committed" {
		t.Fatalf("expected only tx5-committed, got count=%d first=%q", len(mvs), string(mvs[0].GetBody()))
	}
	if err := sc.Ack(context.Background(), mvs[0]); err != nil {
		t.Fatalf("ack committed tx msg: %v", err)
	}

	// Ensure rolled-back message never arrives.
	assertNoRMQ5Message(t, sc, 700*time.Millisecond)
}
