package compat

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	amqp091 "github.com/rabbitmq/amqp091-go"
)

func assertAmqpErrorCode(t *testing.T, err error, wantCode int, desc string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected AMQP error code %d, got nil", desc, wantCode)
	}
	var amqpErr *amqp091.Error
	if !errors.As(err, &amqpErr) {
		t.Fatalf("%s: expected *amqp091.Error code %d, got %T: %v", desc, wantCode, err, err)
	}
	if amqpErr.Code != wantCode {
		t.Fatalf("%s: expected AMQP error code %d, got %d (%s)", desc, wantCode, amqpErr.Code, amqpErr.Reason)
	}
}

func TestAMQP091_ExchangeTypes_DirectFanoutTopicHeaders(t *testing.T) {
	_, ch := dialAmqp091(t)
	if err := ch.Confirm(false); err != nil {
		t.Fatalf("confirm mode: %v", err)
	}
	confirms := ch.NotifyPublish(make(chan amqp091.Confirmation, 64))

	// 1. Direct exchange
	directEx := uniqueName("ex.direct")
	qDirectA := uniqueName("q.direct.a")
	qDirectB := uniqueName("q.direct.b")
	if err := ch.ExchangeDeclare(directEx, "direct", false, true, false, false, nil); err != nil {
		t.Fatalf("declare direct ex: %v", err)
	}
	for _, q := range []string{qDirectA, qDirectB} {
		if _, err := ch.QueueDeclare(q, false, true, false, false, nil); err != nil {
			t.Fatalf("declare %s: %v", q, err)
		}
	}
	if err := ch.QueueBind(qDirectA, "key.a", directEx, false, nil); err != nil {
		t.Fatalf("bind direct a: %v", err)
	}
	if err := ch.QueueBind(qDirectB, "key.b", directEx, false, nil); err != nil {
		t.Fatalf("bind direct b: %v", err)
	}
	mustPublishConfirm(t, ch, confirms, directEx, "key.a", false, amqp091.Publishing{Body: []byte("for-a")})
	mustPublishConfirm(t, ch, confirms, directEx, "key.unmatched", false, amqp091.Publishing{Body: []byte("drop")})

	msg, ok, err := ch.Get(qDirectA, true)
	if err != nil || !ok || string(msg.Body) != "for-a" {
		t.Fatalf("direct qA mismatch: ok=%v body=%q err=%v", ok, string(msg.Body), err)
	}
	if _, ok, err := ch.Get(qDirectB, true); err != nil || ok {
		t.Fatalf("direct qB should be empty: ok=%v err=%v", ok, err)
	}

	// 2. Fanout exchange
	fanoutEx := uniqueName("ex.fanout")
	qFan1 := uniqueName("q.fanout.1")
	qFan2 := uniqueName("q.fanout.2")
	if err := ch.ExchangeDeclare(fanoutEx, "fanout", false, true, false, false, nil); err != nil {
		t.Fatalf("declare fanout ex: %v", err)
	}
	for _, q := range []string{qFan1, qFan2} {
		if _, err := ch.QueueDeclare(q, false, true, false, false, nil); err != nil {
			t.Fatalf("declare %s: %v", q, err)
		}
		if err := ch.QueueBind(q, "ignored-key", fanoutEx, false, nil); err != nil {
			t.Fatalf("bind %s: %v", q, err)
		}
	}
	mustPublishConfirm(t, ch, confirms, fanoutEx, "any.routing.key", false, amqp091.Publishing{Body: []byte("broadcast")})
	for _, q := range []string{qFan1, qFan2} {
		m, ok, err := ch.Get(q, true)
		if err != nil || !ok || string(m.Body) != "broadcast" {
			t.Fatalf("fanout %s mismatch: ok=%v body=%q err=%v", q, ok, string(m.Body), err)
		}
	}

	// 3. Topic exchange (* and # edge patterns)
	topicEx := uniqueName("ex.topic")
	qStar := uniqueName("q.topic.star")   // *.b
	qHashMid := uniqueName("q.topic.mid") // a.#.b
	qHashAll := uniqueName("q.topic.all") // #
	if err := ch.ExchangeDeclare(topicEx, "topic", false, true, false, false, nil); err != nil {
		t.Fatalf("declare topic ex: %v", err)
	}
	for _, tc := range []struct{ q, pattern string }{
		{qStar, "*.b"},
		{qHashMid, "a.#.b"},
		{qHashAll, "#"},
	} {
		if _, err := ch.QueueDeclare(tc.q, false, true, false, false, nil); err != nil {
			t.Fatalf("declare %s: %v", tc.q, err)
		}
		if err := ch.QueueBind(tc.q, tc.pattern, topicEx, false, nil); err != nil {
			t.Fatalf("bind %s=%s: %v", tc.q, tc.pattern, err)
		}
	}
	routingKeys := []string{"b", "x.b", "a.b", "a.x.b", "a.x.y.b", "x.y.b"}
	for _, rk := range routingKeys {
		mustPublishConfirm(t, ch, confirms, topicEx, rk, false, amqp091.Publishing{Body: []byte(rk)})
	}
	drainAll := func(q string) []string {
		var out []string
		for {
			m, ok, err := ch.Get(q, true)
			if err != nil {
				t.Fatalf("get %s: %v", q, err)
			}
			if !ok {
				break
			}
			out = append(out, string(m.Body))
		}
		return out
	}
	gotStar := drainAll(qStar)
	wantStar := []string{"x.b", "a.b"}
	if fmt.Sprint(gotStar) != fmt.Sprint(wantStar) {
		t.Fatalf("topic *.b mismatch: got %v, want %v", gotStar, wantStar)
	}
	gotMid := drainAll(qHashMid)
	wantMid := []string{"a.b", "a.x.b", "a.x.y.b"}
	if fmt.Sprint(gotMid) != fmt.Sprint(wantMid) {
		t.Fatalf("topic a.#.b mismatch: got %v, want %v", gotMid, wantMid)
	}
	gotAll := drainAll(qHashAll)
	if fmt.Sprint(gotAll) != fmt.Sprint(routingKeys) {
		t.Fatalf("topic # mismatch: got %v, want %v", gotAll, routingKeys)
	}

	// 4. Headers exchange (x-match=all and x-match=any)
	hdrEx := uniqueName("ex.headers")
	qHdrAll := uniqueName("q.hdr.all")
	qHdrAny := uniqueName("q.hdr.any")
	if err := ch.ExchangeDeclare(hdrEx, "headers", false, true, false, false, nil); err != nil {
		t.Fatalf("declare headers ex: %v", err)
	}
	for _, q := range []string{qHdrAll, qHdrAny} {
		if _, err := ch.QueueDeclare(q, false, true, false, false, nil); err != nil {
			t.Fatalf("declare %s: %v", q, err)
		}
	}
	if err := ch.QueueBind(qHdrAll, "", hdrEx, false, amqp091.Table{
		"x-match": "all",
		"env":     "prod",
		"tier":    "gold",
	}); err != nil {
		t.Fatalf("bind hdr all: %v", err)
	}
	if err := ch.QueueBind(qHdrAny, "", hdrEx, false, amqp091.Table{
		"x-match": "any",
		"env":     "prod",
		"tier":    "gold",
	}); err != nil {
		t.Fatalf("bind hdr any: %v", err)
	}
	mustPublishConfirm(t, ch, confirms, hdrEx, "", false, amqp091.Publishing{
		Headers: amqp091.Table{"env": "prod", "tier": "silver"},
		Body:    []byte("partial"),
	})
	mustPublishConfirm(t, ch, confirms, hdrEx, "", false, amqp091.Publishing{
		Headers: amqp091.Table{"env": "prod", "tier": "gold"},
		Body:    []byte("both"),
	})
	mustPublishConfirm(t, ch, confirms, hdrEx, "", false, amqp091.Publishing{
		Headers: amqp091.Table{"env": "dev", "tier": "bronze"},
		Body:    []byte("none"),
	})

	if got := drainAll(qHdrAll); fmt.Sprint(got) != "[both]" {
		t.Fatalf("headers x-match=all mismatch: got %v, want [both]", got)
	}
	if got := drainAll(qHdrAny); fmt.Sprint(got) != "[partial both]" {
		t.Fatalf("headers x-match=any mismatch: got %v, want [partial both]", got)
	}
}

func TestAMQP091_ExchangeToExchange_MultiHopAndCycleDetection(t *testing.T) {
	_, ch := dialAmqp091(t)
	if err := ch.Confirm(false); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	confirms := ch.NotifyPublish(make(chan amqp091.Confirmation, 16))

	// Multi-hop: ex1 (direct) -> ex2 (topic) -> ex3 (fanout) -> qHop
	ex1 := uniqueName("e2e.ex1")
	ex2 := uniqueName("e2e.ex2")
	ex3 := uniqueName("e2e.ex3")
	qHop := uniqueName("e2e.q.hop")
	if err := ch.ExchangeDeclare(ex1, "direct", false, true, false, false, nil); err != nil {
		t.Fatalf("declare ex1: %v", err)
	}
	if err := ch.ExchangeDeclare(ex2, "topic", false, true, false, false, nil); err != nil {
		t.Fatalf("declare ex2: %v", err)
	}
	if err := ch.ExchangeDeclare(ex3, "fanout", false, true, false, false, nil); err != nil {
		t.Fatalf("declare ex3: %v", err)
	}
	if _, err := ch.QueueDeclare(qHop, false, true, false, false, nil); err != nil {
		t.Fatalf("declare qHop: %v", err)
	}
	if err := ch.ExchangeBind(ex2, "orders.created", ex1, false, nil); err != nil {
		t.Fatalf("bind ex1->ex2: %v", err)
	}
	if err := ch.ExchangeBind(ex3, "orders.*", ex2, false, nil); err != nil {
		t.Fatalf("bind ex2->ex3: %v", err)
	}
	if err := ch.QueueBind(qHop, "", ex3, false, nil); err != nil {
		t.Fatalf("bind ex3->qHop: %v", err)
	}

	mustPublishConfirm(t, ch, confirms, ex1, "orders.created", false, amqp091.Publishing{Body: []byte("multi-hop-ok")})
	m, ok, err := ch.Get(qHop, true)
	if err != nil || !ok || string(m.Body) != "multi-hop-ok" {
		t.Fatalf("multi-hop delivery mismatch: ok=%v body=%q err=%v", ok, string(m.Body), err)
	}

	// Cycle detection: loopA <-> loopB -> qLoop (must deliver exactly once, no infinite loop)
	loopA := uniqueName("e2e.loopA")
	loopB := uniqueName("e2e.loopB")
	qLoop := uniqueName("e2e.q.loop")
	if err := ch.ExchangeDeclare(loopA, "fanout", false, true, false, false, nil); err != nil {
		t.Fatalf("declare loopA: %v", err)
	}
	if err := ch.ExchangeDeclare(loopB, "fanout", false, true, false, false, nil); err != nil {
		t.Fatalf("declare loopB: %v", err)
	}
	if _, err := ch.QueueDeclare(qLoop, false, true, false, false, nil); err != nil {
		t.Fatalf("declare qLoop: %v", err)
	}
	if err := ch.ExchangeBind(loopB, "", loopA, false, nil); err != nil {
		t.Fatalf("bind loopA->loopB: %v", err)
	}
	if err := ch.ExchangeBind(loopA, "", loopB, false, nil); err != nil {
		t.Fatalf("bind loopB->loopA: %v", err)
	}
	if err := ch.QueueBind(qLoop, "", loopB, false, nil); err != nil {
		t.Fatalf("bind loopB->qLoop: %v", err)
	}

	mustPublishConfirm(t, ch, confirms, loopA, "", false, amqp091.Publishing{Body: []byte("cycle-once")})
	m1, ok, err := ch.Get(qLoop, true)
	if err != nil || !ok || string(m1.Body) != "cycle-once" {
		t.Fatalf("cycle first get failed: ok=%v body=%q err=%v", ok, string(m1.Body), err)
	}
	if m2, ok2, err := ch.Get(qLoop, true); err != nil || ok2 {
		t.Fatalf("cycle produced duplicate delivery: ok=%v body=%q err=%v", ok2, string(m2.Body), err)
	}
}

func TestAMQP091_AlternateExchange(t *testing.T) {
	_, ch := dialAmqp091(t)
	if err := ch.Confirm(false); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	confirms := ch.NotifyPublish(make(chan amqp091.Confirmation, 16))

	aeEx := uniqueName("ex.ae.fallback")
	mainEx := uniqueName("ex.ae.main")
	qMain := uniqueName("q.ae.main")
	qFallback := uniqueName("q.ae.fallback")

	if err := ch.ExchangeDeclare(aeEx, "fanout", false, true, false, false, nil); err != nil {
		t.Fatalf("declare ae: %v", err)
	}
	if err := ch.ExchangeDeclare(mainEx, "direct", false, true, false, false, amqp091.Table{
		"alternate-exchange": aeEx,
	}); err != nil {
		t.Fatalf("declare main ex with AE: %v", err)
	}
	for _, q := range []string{qMain, qFallback} {
		if _, err := ch.QueueDeclare(q, false, true, false, false, nil); err != nil {
			t.Fatalf("declare %s: %v", q, err)
		}
	}
	if err := ch.QueueBind(qMain, "known", mainEx, false, nil); err != nil {
		t.Fatalf("bind qMain: %v", err)
	}
	if err := ch.QueueBind(qFallback, "", aeEx, false, nil); err != nil {
		t.Fatalf("bind qFallback: %v", err)
	}

	mustPublishConfirm(t, ch, confirms, mainEx, "known", false, amqp091.Publishing{Body: []byte("routed-normal")})
	mustPublishConfirm(t, ch, confirms, mainEx, "unknown", false, amqp091.Publishing{Body: []byte("routed-ae")})

	mMain, ok, err := ch.Get(qMain, true)
	if err != nil || !ok || string(mMain.Body) != "routed-normal" {
		t.Fatalf("main queue mismatch: ok=%v body=%q err=%v", ok, string(mMain.Body), err)
	}
	mAE, ok, err := ch.Get(qFallback, true)
	if err != nil || !ok || string(mAE.Body) != "routed-ae" {
		t.Fatalf("AE queue mismatch: ok=%v body=%q err=%v", ok, string(mAE.Body), err)
	}
	if _, ok2, err := ch.Get(qFallback, true); err != nil || ok2 {
		t.Fatalf("AE queue should only contain unroutable message, got extra ok=%v err=%v", ok2, err)
	}
}

func TestAMQP091_CustomExchanges_DelayedConsistentHashRandom(t *testing.T) {
	_, ch := dialAmqp091(t)
	if err := ch.Confirm(false); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	confirms := ch.NotifyPublish(make(chan amqp091.Confirmation, 64))

	// 1. x-delayed-message
	delayEx := uniqueName("ex.delayed")
	qDelay := uniqueName("q.delayed")
	if err := ch.ExchangeDeclare(delayEx, "x-delayed-message", false, true, false, false, amqp091.Table{
		"x-delayed-type": "direct",
	}); err != nil {
		t.Fatalf("declare x-delayed-message: %v", err)
	}
	if _, err := ch.QueueDeclare(qDelay, false, true, false, false, nil); err != nil {
		t.Fatalf("declare qDelay: %v", err)
	}
	if err := ch.QueueBind(qDelay, "delayed.rk", delayEx, false, nil); err != nil {
		t.Fatalf("bind qDelay: %v", err)
	}
	delayDeliveries, err := ch.Consume(qDelay, uniqueName("c.delay"), true, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume qDelay: %v", err)
	}
	start := time.Now()
	mustPublishConfirm(t, ch, confirms, delayEx, "delayed.rk", false, amqp091.Publishing{
		Headers: amqp091.Table{"x-delay": int32(250)},
		Body:    []byte("delayed-250ms"),
	})
	dm := recvDelivery(t, delayDeliveries, 3*time.Second)
	elapsed := time.Since(start)
	if string(dm.Body) != "delayed-250ms" {
		t.Fatalf("delayed body mismatch: %q", string(dm.Body))
	}
	if elapsed < 180*time.Millisecond {
		t.Fatalf("x-delayed-message arrived too early: elapsed=%v (want >= 180ms for 250ms delay)", elapsed)
	}

	// 2. x-consistent-hash deterministic routing across multiple queues
	chashEx := uniqueName("ex.chash")
	if err := ch.ExchangeDeclare(chashEx, "x-consistent-hash", false, true, false, false, nil); err != nil {
		t.Fatalf("declare x-consistent-hash: %v", err)
	}
	chashQueues := []string{uniqueName("q.ch.1"), uniqueName("q.ch.2"), uniqueName("q.ch.3")}
	for _, q := range chashQueues {
		if _, err := ch.QueueDeclare(q, false, true, false, false, nil); err != nil {
			t.Fatalf("declare %s: %v", q, err)
		}
		if err := ch.QueueBind(q, "10", chashEx, false, nil); err != nil {
			t.Fatalf("bind %s: %v", q, err)
		}
	}
	const chashMsgs = 6
	for i := 0; i < chashMsgs; i++ {
		mustPublishConfirm(t, ch, confirms, chashEx, "consistent-key-42", false, amqp091.Publishing{
			Body: []byte(fmt.Sprintf("ch-%d", i)),
		})
	}
	nonEmptyQueues := 0
	totalChash := 0
	for _, q := range chashQueues {
		cnt := 0
		for {
			_, ok, err := ch.Get(q, true)
			if err != nil {
				t.Fatalf("get %s: %v", q, err)
			}
			if !ok {
				break
			}
			cnt++
		}
		if cnt > 0 {
			nonEmptyQueues++
		}
		totalChash += cnt
	}
	if totalChash != chashMsgs || nonEmptyQueues != 1 {
		t.Fatalf("x-consistent-hash determinism failed: total=%d (want %d), nonEmptyQueues=%d (want 1)", totalChash, chashMsgs, nonEmptyQueues)
	}

	// 3. x-random unicast routing across multiple queues
	randEx := uniqueName("ex.random")
	if err := ch.ExchangeDeclare(randEx, "x-random", false, true, false, false, nil); err != nil {
		t.Fatalf("declare x-random: %v", err)
	}
	randQueues := []string{uniqueName("q.rnd.1"), uniqueName("q.rnd.2"), uniqueName("q.rnd.3")}
	for _, q := range randQueues {
		if _, err := ch.QueueDeclare(q, false, true, false, false, nil); err != nil {
			t.Fatalf("declare %s: %v", q, err)
		}
		if err := ch.QueueBind(q, "", randEx, false, nil); err != nil {
			t.Fatalf("bind %s: %v", q, err)
		}
	}
	const randMsgs = 12
	for i := 0; i < randMsgs; i++ {
		mustPublishConfirm(t, ch, confirms, randEx, "", false, amqp091.Publishing{
			Body: []byte(fmt.Sprintf("rnd-%d", i)),
		})
	}
	totalRand := 0
	for _, q := range randQueues {
		for {
			_, ok, err := ch.Get(q, true)
			if err != nil {
				t.Fatalf("get %s: %v", q, err)
			}
			if !ok {
				break
			}
			totalRand++
		}
	}
	if totalRand != randMsgs {
		t.Fatalf("x-random total routed count=%d, want %d (must route each message to exactly one queue)", totalRand, randMsgs)
	}
}

func TestAMQP091_PublisherConfirmsAndMandatoryReturn(t *testing.T) {
	_, ch := dialAmqp091(t)
	if err := ch.Confirm(false); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	confirms := ch.NotifyPublish(make(chan amqp091.Confirmation, 32))
	returns := ch.NotifyReturn(make(chan amqp091.Return, 8))

	ex := uniqueName("ex.confirm")
	q := uniqueName("q.confirm")
	if err := ch.ExchangeDeclare(ex, "direct", false, true, false, false, nil); err != nil {
		t.Fatalf("declare ex: %v", err)
	}
	if _, err := ch.QueueDeclare(q, false, true, false, false, nil); err != nil {
		t.Fatalf("declare q: %v", err)
	}
	if err := ch.QueueBind(q, "ok", ex, false, nil); err != nil {
		t.Fatalf("bind q: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Single confirm
	if err := ch.PublishWithContext(ctx, ex, "ok", true, false, amqp091.Publishing{Body: []byte("single")}); err != nil {
		t.Fatalf("single publish: %v", err)
	}
	c1 := <-confirms
	if !c1.Ack || c1.DeliveryTag != 1 {
		t.Fatalf("single confirm mismatch: %+v", c1)
	}

	// Batch confirm (10 messages, tags 2..11)
	const batchN = 10
	for i := 0; i < batchN; i++ {
		if err := ch.PublishWithContext(ctx, ex, "ok", true, false, amqp091.Publishing{
			Body: []byte(fmt.Sprintf("batch-%d", i)),
		}); err != nil {
			t.Fatalf("batch publish %d: %v", i, err)
		}
	}
	var lastTag uint64 = 1
	for i := 0; i < batchN; i++ {
		select {
		case c := <-confirms:
			if !c.Ack {
				t.Fatalf("batch publish tag %d NACKed", c.DeliveryTag)
			}
			if c.DeliveryTag != lastTag+1 {
				t.Fatalf("expected confirm DeliveryTag %d, got %d", lastTag+1, c.DeliveryTag)
			}
			lastTag = c.DeliveryTag
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for batch confirm %d/%d", i+1, batchN)
		}
	}

	// Mandatory Basic.Return (312 NO_ROUTE)
	if err := ch.PublishWithContext(ctx, ex, "no.such.route", true, false, amqp091.Publishing{
		Body: []byte("unroutable-mandatory"),
	}); err != nil {
		t.Fatalf("mandatory publish: %v", err)
	}
	select {
	case ret := <-returns:
		if ret.ReplyCode != amqp091.NoRoute {
			t.Fatalf("Basic.Return ReplyCode=%d (%s), want %d (NO_ROUTE)", ret.ReplyCode, ret.ReplyText, amqp091.NoRoute)
		}
		if ret.Exchange != ex || ret.RoutingKey != "no.such.route" || string(ret.Body) != "unroutable-mandatory" {
			t.Fatalf("Basic.Return content mismatch: ex=%q rk=%q body=%q", ret.Exchange, ret.RoutingKey, string(ret.Body))
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for mandatory Basic.Return")
	}
	// Per RabbitMQ spec, mandatory unroutable publish still receives basic.ack after basic.return.
	select {
	case c := <-confirms:
		if !c.Ack {
			t.Fatalf("expected ack after basic.return, got nack")
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for confirm after mandatory basic.return")
	}
}

func TestAMQP091_LocalTransaction_CommitAndRollback(t *testing.T) {
	conn, txCh := dialAmqp091(t)
	checkCh, err := conn.Channel()
	if err != nil {
		t.Fatalf("open check channel: %v", err)
	}
	defer checkCh.Close()

	q := uniqueName("q.tx")
	if _, err := txCh.QueueDeclare(q, false, true, false, false, nil); err != nil {
		t.Fatalf("declare q: %v", err)
	}
	if err := txCh.Tx(); err != nil {
		t.Fatalf("tx.select: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Publish inside TX, verify not yet visible before commit, then rollback.
	if err := txCh.PublishWithContext(ctx, "", q, false, false, amqp091.Publishing{Body: []byte("tx-rollback-1")}); err != nil {
		t.Fatalf("tx publish rollback: %v", err)
	}
	if _, ok, err := checkCh.Get(q, true); err != nil || ok {
		t.Fatalf("uncommitted tx publish leaked before commit: ok=%v err=%v", ok, err)
	}
	if err := txCh.TxRollback(); err != nil {
		t.Fatalf("tx.rollback: %v", err)
	}
	if _, ok, err := checkCh.Get(q, true); err != nil || ok {
		t.Fatalf("rolled-back tx publish should not be present: ok=%v err=%v", ok, err)
	}

	// Publish inside TX and commit -> must become visible atomically.
	if err := txCh.PublishWithContext(ctx, "", q, false, false, amqp091.Publishing{Body: []byte("tx-commit-1")}); err != nil {
		t.Fatalf("tx publish commit 1: %v", err)
	}
	if err := txCh.PublishWithContext(ctx, "", q, false, false, amqp091.Publishing{Body: []byte("tx-commit-2")}); err != nil {
		t.Fatalf("tx publish commit 2: %v", err)
	}
	if err := txCh.TxCommit(); err != nil {
		t.Fatalf("tx.commit: %v", err)
	}

	for _, want := range []string{"tx-commit-1", "tx-commit-2"} {
		m, ok, err := checkCh.Get(q, true)
		if err != nil || !ok || string(m.Body) != want {
			t.Fatalf("tx committed get mismatch: ok=%v body=%q want=%q err=%v", ok, string(m.Body), want, err)
		}
	}
}

func TestAMQP091_ConsumerQoSPrefetchAndAckNackRejectRecover(t *testing.T) {
	conn, pubCh := dialAmqp091(t)
	if err := pubCh.Confirm(false); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	confirms := pubCh.NotifyPublish(make(chan amqp091.Confirmation, 32))

	dlx := uniqueName("ex.qos.dlx")
	dlq := uniqueName("q.qos.dlq")
	q := uniqueName("q.qos.main")
	if err := pubCh.ExchangeDeclare(dlx, "direct", false, true, false, false, nil); err != nil {
		t.Fatalf("declare dlx: %v", err)
	}
	if _, err := pubCh.QueueDeclare(dlq, false, true, false, false, nil); err != nil {
		t.Fatalf("declare dlq: %v", err)
	}
	if err := pubCh.QueueBind(dlq, "dead", dlx, false, nil); err != nil {
		t.Fatalf("bind dlq: %v", err)
	}
	if _, err := pubCh.QueueDeclare(q, false, false, false, false, amqp091.Table{
		"x-dead-letter-exchange":    dlx,
		"x-dead-letter-routing-key": "dead",
	}); err != nil {
		t.Fatalf("declare q: %v", err)
	}
	defer pubCh.QueueDelete(q, false, false, false)

	// 1. QoS prefetch=1 backpressure
	consCh, err := conn.Channel()
	if err != nil {
		t.Fatalf("open consCh: %v", err)
	}
	defer consCh.Close()
	if err := consCh.Qos(1, 0, false); err != nil {
		t.Fatalf("qos 1: %v", err)
	}
	for i := 1; i <= 3; i++ {
		mustPublishConfirm(t, pubCh, confirms, "", q, false, amqp091.Publishing{Body: []byte(fmt.Sprintf("qos-%d", i))})
	}
	deliveries, err := consCh.Consume(q, uniqueName("c.qos"), false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume: %v", err)
	}
	d1 := recvDelivery(t, deliveries, 3*time.Second)
	if string(d1.Body) != "qos-1" {
		t.Fatalf("expected qos-1, got %q", string(d1.Body))
	}
	// Second delivery MUST be blocked while d1 is unacked under prefetch=1.
	assertNoDelivery(t, deliveries, 220*time.Millisecond)
	if err := d1.Ack(false); err != nil {
		t.Fatalf("ack d1: %v", err)
	}
	d2 := recvDelivery(t, deliveries, 3*time.Second)
	if string(d2.Body) != "qos-2" {
		t.Fatalf("expected qos-2, got %q", string(d2.Body))
	}
	// Reject(requeue=true) -> must be redelivered with Redelivered=true
	if err := d2.Reject(true); err != nil {
		t.Fatalf("reject requeue: %v", err)
	}
	d2Redel := recvDelivery(t, deliveries, 3*time.Second)
	if string(d2Redel.Body) != "qos-2" || !d2Redel.Redelivered {
		t.Fatalf("expected redelivered qos-2, got body=%q redelivered=%v", string(d2Redel.Body), d2Redel.Redelivered)
	}
	// Reject(requeue=false) -> dead-lettered to DLQ
	if err := d2Redel.Reject(false); err != nil {
		t.Fatalf("reject dead-letter: %v", err)
	}
	d3 := recvDelivery(t, deliveries, 3*time.Second)
	if string(d3.Body) != "qos-3" {
		t.Fatalf("expected qos-3, got %q", string(d3.Body))
	}
	// Nack(false, false) -> dead-lettered to DLQ
	if err := d3.Nack(false, false); err != nil {
		t.Fatalf("nack dead-letter: %v", err)
	}
	_ = consCh.Close()

	// Verify both qos-2 and qos-3 landed in DLQ.
	dlqBodies := map[string]bool{}
	waitUntil(t, 2*time.Second, 20*time.Millisecond, func() bool {
		for {
			m, ok, err := pubCh.Get(dlq, true)
			if err != nil || !ok {
				break
			}
			dlqBodies[string(m.Body)] = true
		}
		return dlqBodies["qos-2"] && dlqBodies["qos-3"]
	}, "qos-2 and qos-3 in DLQ")

	// 2. Basic.Nack(multiple=true, requeue=true) and Basic.Ack(multiple=true)
	batchCh, err := conn.Channel()
	if err != nil {
		t.Fatalf("open batchCh: %v", err)
	}
	defer batchCh.Close()
	if err := batchCh.Qos(5, 0, false); err != nil {
		t.Fatalf("qos 5: %v", err)
	}
	mustPublishConfirm(t, pubCh, confirms, "", q, false, amqp091.Publishing{Body: []byte("multi-1")})
	mustPublishConfirm(t, pubCh, confirms, "", q, false, amqp091.Publishing{Body: []byte("multi-2")})
	bDel, err := batchCh.Consume(q, uniqueName("c.batch"), false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume batch: %v", err)
	}
	b1 := recvDelivery(t, bDel, 3*time.Second)
	b2 := recvDelivery(t, bDel, 3*time.Second)
	if string(b1.Body) != "multi-1" || string(b2.Body) != "multi-2" {
		t.Fatalf("unexpected batch bodies: %q, %q", string(b1.Body), string(b2.Body))
	}
	// Nack multiple=true, requeue=true -> both requeued with Redelivered=true
	if err := b2.Nack(true, true); err != nil {
		t.Fatalf("nack multiple requeue: %v", err)
	}
	rb1 := recvDelivery(t, bDel, 3*time.Second)
	rb2 := recvDelivery(t, bDel, 3*time.Second)
	if !rb1.Redelivered || !rb2.Redelivered {
		t.Fatalf("expected both redelivered after Nack(multiple=true,requeue=true): rb1=%v rb2=%v", rb1.Redelivered, rb2.Redelivered)
	}
	// Ack multiple=true on rb2 acknowledges both rb1 and rb2
	if err := rb2.Ack(true); err != nil {
		t.Fatalf("ack multiple: %v", err)
	}
	_ = batchCh.Close()
	if _, ok, err := pubCh.Get(q, true); err != nil || ok {
		t.Fatalf("queue should be empty after Ack(multiple=true): ok=%v err=%v", ok, err)
	}

	// 3. Basic.Recover(requeue=true)
	recCh, err := conn.Channel()
	if err != nil {
		t.Fatalf("open recCh: %v", err)
	}
	defer recCh.Close()
	mustPublishConfirm(t, pubCh, confirms, "", q, false, amqp091.Publishing{Body: []byte("recover-me")})
	recDel, err := recCh.Consume(q, uniqueName("c.rec"), false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume recover: %v", err)
	}
	r1 := recvDelivery(t, recDel, 3*time.Second)
	if string(r1.Body) != "recover-me" || r1.Redelivered {
		t.Fatalf("initial recover delivery unexpected: body=%q redel=%v", string(r1.Body), r1.Redelivered)
	}
	if err := recCh.Recover(true); err != nil {
		t.Fatalf("basic.recover(true): %v", err)
	}
	r2 := recvDelivery(t, recDel, 3*time.Second)
	if string(r2.Body) != "recover-me" || !r2.Redelivered {
		t.Fatalf("recovered delivery unexpected: body=%q redel=%v", string(r2.Body), r2.Redelivered)
	}
	if err := r2.Ack(false); err != nil {
		t.Fatalf("ack r2: %v", err)
	}
}

func TestAMQP091_PriorityQueueAndBasicCancel(t *testing.T) {
	_, ch := dialAmqp091(t)
	if err := ch.Confirm(false); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	confirms := ch.NotifyPublish(make(chan amqp091.Confirmation, 16))

	q := uniqueName("q.prio")
	if _, err := ch.QueueDeclare(q, false, false, false, false, amqp091.Table{
		"x-max-priority": int32(10),
	}); err != nil {
		t.Fatalf("declare priority queue: %v", err)
	}
	defer ch.QueueDelete(q, false, false, false)

	prios := []uint8{1, 9, 5, 10, 3}
	for _, p := range prios {
		mustPublishConfirm(t, ch, confirms, "", q, false, amqp091.Publishing{
			Priority: p,
			Body:     []byte(fmt.Sprintf("p-%d", p)),
		})
	}

	ctag := uniqueName("c.prio")
	deliveries, err := ch.Consume(q, ctag, false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume: %v", err)
	}
	wantOrder := []string{"p-10", "p-9", "p-5", "p-3", "p-1"}
	for _, want := range wantOrder {
		d := recvDelivery(t, deliveries, 3*time.Second)
		if string(d.Body) != want {
			t.Fatalf("priority order mismatch: got %q (prio=%d), want %q", string(d.Body), d.Priority, want)
		}
		if err := d.Ack(false); err != nil {
			t.Fatalf("ack: %v", err)
		}
	}

	// Basic.Cancel must close the delivery channel and stop further deliveries.
	if err := ch.Cancel(ctag, false); err != nil {
		t.Fatalf("basic.cancel: %v", err)
	}
	select {
	case _, open := <-deliveries:
		if open {
			t.Fatalf("expected deliveries channel to close after Basic.Cancel")
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for deliveries channel close after Basic.Cancel")
	}

	mustPublishConfirm(t, ch, confirms, "", q, false, amqp091.Publishing{Body: []byte("after-cancel")})
	m, ok, err := ch.Get(q, true)
	if err != nil || !ok || string(m.Body) != "after-cancel" {
		t.Fatalf("message after cancel should remain queued for Get: ok=%v body=%q err=%v", ok, string(m.Body), err)
	}
}

func TestAMQP091_TTLAndDLX_XDeathAndLoopPrevention(t *testing.T) {
	_, ch := dialAmqp091(t)
	if err := ch.Confirm(false); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	confirms := ch.NotifyPublish(make(chan amqp091.Confirmation, 16))

	dlx := uniqueName("ex.ttl.dlx")
	dlq := uniqueName("q.ttl.dlq")
	if err := ch.ExchangeDeclare(dlx, "direct", false, true, false, false, nil); err != nil {
		t.Fatalf("declare dlx: %v", err)
	}
	if _, err := ch.QueueDeclare(dlq, false, true, false, false, nil); err != nil {
		t.Fatalf("declare dlq: %v", err)
	}
	if err := ch.QueueBind(dlq, "expired", dlx, false, nil); err != nil {
		t.Fatalf("bind dlq: %v", err)
	}

	// 1. Per-message TTL (Expiration) -> DLX with x-death header
	qMsgTTL := uniqueName("q.msg.ttl")
	if _, err := ch.QueueDeclare(qMsgTTL, false, true, false, false, amqp091.Table{
		"x-dead-letter-exchange":    dlx,
		"x-dead-letter-routing-key": "expired",
	}); err != nil {
		t.Fatalf("declare qMsgTTL: %v", err)
	}
	mustPublishConfirm(t, ch, confirms, "", qMsgTTL, false, amqp091.Publishing{
		Expiration: "150",
		Body:       []byte("msg-ttl-expired"),
	})

	// 2. Per-queue x-message-ttl -> DLX with x-death header
	qQueueTTL := uniqueName("q.queue.ttl")
	if _, err := ch.QueueDeclare(qQueueTTL, false, true, false, false, amqp091.Table{
		"x-message-ttl":             int32(150),
		"x-dead-letter-exchange":    dlx,
		"x-dead-letter-routing-key": "expired",
	}); err != nil {
		t.Fatalf("declare qQueueTTL: %v", err)
	}
	mustPublishConfirm(t, ch, confirms, "", qQueueTTL, false, amqp091.Publishing{
		Body: []byte("queue-ttl-expired"),
	})

	gotDLQ := map[string]amqp091.Delivery{}
	waitUntil(t, 3*time.Second, 30*time.Millisecond, func() bool {
		for {
			m, ok, err := ch.Get(dlq, true)
			if err != nil || !ok {
				break
			}
			gotDLQ[string(m.Body)] = m
		}
		return len(gotDLQ) >= 2
	}, "both TTL messages to arrive in DLQ")

	for body, wantSrcQueue := range map[string]string{
		"msg-ttl-expired":   qMsgTTL,
		"queue-ttl-expired": qQueueTTL,
	} {
		d, ok := gotDLQ[body]
		if !ok {
			t.Fatalf("missing %q in DLQ", body)
		}
		rawDeath, hasDeath := d.Headers["x-death"]
		if !hasDeath {
			t.Fatalf("%q missing x-death header", body)
		}
		deathList, ok := rawDeath.([]any)
		if !ok || len(deathList) == 0 {
			t.Fatalf("%q x-death is not a non-empty array: %T %#v", body, rawDeath, rawDeath)
		}
		entry, ok := deathList[0].(amqp091.Table)
		if !ok {
			t.Fatalf("%q x-death[0] is not amqp091.Table: %T", body, deathList[0])
		}
		if entry["reason"] != "expired" {
			t.Fatalf("%q x-death[0].reason=%v, want expired", body, entry["reason"])
		}
		if entry["queue"] != wantSrcQueue {
			t.Fatalf("%q x-death[0].queue=%v, want %s", body, entry["queue"], wantSrcQueue)
		}
	}

	// 3. DLX cycle prevention: loopQ1 --(TTL)--> loopQ2 --(TTL)--> loopQ1 must terminate and drop the message.
	loopQ1 := uniqueName("q.dlx.loop1")
	loopQ2 := uniqueName("q.dlx.loop2")
	if _, err := ch.QueueDeclare(loopQ1, false, true, false, false, amqp091.Table{
		"x-message-ttl":             int32(100),
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": loopQ2,
	}); err != nil {
		t.Fatalf("declare loopQ1: %v", err)
	}
	if _, err := ch.QueueDeclare(loopQ2, false, true, false, false, amqp091.Table{
		"x-message-ttl":             int32(100),
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": loopQ1,
	}); err != nil {
		t.Fatalf("declare loopQ2: %v", err)
	}
	mustPublishConfirm(t, ch, confirms, "", loopQ1, false, amqp091.Publishing{Body: []byte("loop-msg")})

	// After 2 TTL hops (~200ms), DLX loop prevention drops the message; verify both queues settle at 0.
	time.Sleep(550 * time.Millisecond)
	q1Info, err := ch.QueueDeclarePassive(loopQ1, false, true, false, false, nil)
	if err != nil {
		t.Fatalf("inspect loopQ1: %v", err)
	}
	q2Info, err := ch.QueueDeclarePassive(loopQ2, false, true, false, false, nil)
	if err != nil {
		t.Fatalf("inspect loopQ2: %v", err)
	}
	if q1Info.Messages != 0 || q2Info.Messages != 0 {
		t.Fatalf("DLX cycle was not broken: loopQ1=%d loopQ2=%d (want 0, 0)", q1Info.Messages, q2Info.Messages)
	}
}

func TestAMQP091_QueueOverflow_DropHeadRejectPublishAndDlx(t *testing.T) {
	_, ch := dialAmqp091(t)
	if err := ch.Confirm(false); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	confirms := ch.NotifyPublish(make(chan amqp091.Confirmation, 32))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 1. drop-head
	qDrop := uniqueName("q.ovf.drop")
	if _, err := ch.QueueDeclare(qDrop, false, true, false, false, amqp091.Table{
		"x-max-length": int32(2),
		"x-overflow":   "drop-head",
	}); err != nil {
		t.Fatalf("declare drop-head queue: %v", err)
	}
	for i := 1; i <= 3; i++ {
		mustPublishConfirm(t, ch, confirms, "", qDrop, false, amqp091.Publishing{Body: []byte(fmt.Sprintf("dh-%d", i))})
	}
	for _, want := range []string{"dh-2", "dh-3"} {
		m, ok, err := ch.Get(qDrop, true)
		if err != nil || !ok || string(m.Body) != want {
			t.Fatalf("drop-head mismatch: ok=%v body=%q want=%q err=%v", ok, string(m.Body), want, err)
		}
	}

	// 2. reject-publish
	qReject := uniqueName("q.ovf.reject")
	if _, err := ch.QueueDeclare(qReject, false, true, false, false, amqp091.Table{
		"x-max-length": int32(2),
		"x-overflow":   "reject-publish",
	}); err != nil {
		t.Fatalf("declare reject-publish queue: %v", err)
	}
	mustPublishConfirm(t, ch, confirms, "", qReject, false, amqp091.Publishing{Body: []byte("rp-1")})
	mustPublishConfirm(t, ch, confirms, "", qReject, false, amqp091.Publishing{Body: []byte("rp-2")})
	if err := ch.PublishWithContext(ctx, "", qReject, false, false, amqp091.Publishing{Body: []byte("rp-3")}); err != nil {
		t.Fatalf("publish rp-3: %v", err)
	}
	select {
	case c := <-confirms:
		if c.Ack {
			t.Fatalf("reject-publish expected NACK for 3rd message, got ACK")
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for reject-publish NACK")
	}
	for _, want := range []string{"rp-1", "rp-2"} {
		m, ok, err := ch.Get(qReject, true)
		if err != nil || !ok || string(m.Body) != want {
			t.Fatalf("reject-publish retained mismatch: ok=%v body=%q want=%q err=%v", ok, string(m.Body), want, err)
		}
	}

	// 3. reject-publish-dlx
	dlx := uniqueName("ex.ovf.dlx")
	dlq := uniqueName("q.ovf.dlq")
	qRejectDlx := uniqueName("q.ovf.rejectdlx")
	if err := ch.ExchangeDeclare(dlx, "direct", false, true, false, false, nil); err != nil {
		t.Fatalf("declare dlx: %v", err)
	}
	if _, err := ch.QueueDeclare(dlq, false, true, false, false, nil); err != nil {
		t.Fatalf("declare dlq: %v", err)
	}
	if err := ch.QueueBind(dlq, "ovf", dlx, false, nil); err != nil {
		t.Fatalf("bind dlq: %v", err)
	}
	if _, err := ch.QueueDeclare(qRejectDlx, false, true, false, false, amqp091.Table{
		"x-max-length":              int32(2),
		"x-overflow":                "reject-publish-dlx",
		"x-dead-letter-exchange":    dlx,
		"x-dead-letter-routing-key": "ovf",
	}); err != nil {
		t.Fatalf("declare reject-publish-dlx queue: %v", err)
	}
	mustPublishConfirm(t, ch, confirms, "", qRejectDlx, false, amqp091.Publishing{Body: []byte("rpd-1")})
	mustPublishConfirm(t, ch, confirms, "", qRejectDlx, false, amqp091.Publishing{Body: []byte("rpd-2")})
	if err := ch.PublishWithContext(ctx, "", qRejectDlx, false, false, amqp091.Publishing{Body: []byte("rpd-3")}); err != nil {
		t.Fatalf("publish rpd-3: %v", err)
	}
	select {
	case c := <-confirms:
		if c.Ack {
			t.Fatalf("reject-publish-dlx expected NACK for 3rd message, got ACK")
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for reject-publish-dlx NACK")
	}
	mDlx, ok, err := ch.Get(dlq, true)
	if err != nil || !ok || string(mDlx.Body) != "rpd-3" {
		t.Fatalf("reject-publish-dlx DLQ mismatch: ok=%v body=%q err=%v", ok, string(mDlx.Body), err)
	}
	for _, want := range []string{"rpd-1", "rpd-2"} {
		m, ok, err := ch.Get(qRejectDlx, true)
		if err != nil || !ok || string(m.Body) != want {
			t.Fatalf("reject-publish-dlx retained mismatch: ok=%v body=%q want=%q err=%v", ok, string(m.Body), want, err)
		}
	}
}

func TestAMQP091_QuorumQueue_DeliveryLimitToDLX(t *testing.T) {
	_, ch := dialAmqp091(t)
	if err := ch.Confirm(false); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	confirms := ch.NotifyPublish(make(chan amqp091.Confirmation, 16))

	dlx := uniqueName("ex.quorum.dlx")
	dlq := uniqueName("q.quorum.dlq")
	qq := uniqueName("q.quorum")
	if err := ch.ExchangeDeclare(dlx, "direct", true, false, false, false, nil); err != nil {
		t.Fatalf("declare dlx: %v", err)
	}
	defer ch.ExchangeDelete(dlx, false, false)
	if _, err := ch.QueueDeclare(dlq, true, false, false, false, nil); err != nil {
		t.Fatalf("declare dlq: %v", err)
	}
	defer ch.QueueDelete(dlq, false, false, false)
	if err := ch.QueueBind(dlq, "poison", dlx, false, nil); err != nil {
		t.Fatalf("bind dlq: %v", err)
	}
	if _, err := ch.QueueDeclare(qq, true, false, false, false, amqp091.Table{
		"x-queue-type":              "quorum",
		"x-delivery-limit":          int32(2),
		"x-dead-letter-exchange":    dlx,
		"x-dead-letter-routing-key": "poison",
	}); err != nil {
		t.Fatalf("declare quorum queue: %v", err)
	}
	defer ch.QueueDelete(qq, false, false, false)

	mustPublishConfirm(t, ch, confirms, "", qq, false, amqp091.Publishing{
		DeliveryMode: amqp091.Persistent,
		Body:         []byte("poison-pill"),
	})

	deliveries, err := ch.Consume(qq, uniqueName("c.quorum"), false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume quorum queue: %v", err)
	}

	// RabbitMQ quorum queue spec: x-delivery-limit=2 allows 2 unsuccessful deliveries (initial + 1 redelivery);
	// upon being requeued after the 2nd delivery (delivery count reaches 2), it is dead-lettered.
	d1 := recvDelivery(t, deliveries, 3*time.Second)
	if string(d1.Body) != "poison-pill" {
		t.Fatalf("delivery 1 body mismatch: %q", string(d1.Body))
	}
	if err := d1.Nack(false, true); err != nil {
		t.Fatalf("nack 1: %v", err)
	}

	d2 := recvDelivery(t, deliveries, 3*time.Second)
	if string(d2.Body) != "poison-pill" || !d2.Redelivered {
		t.Fatalf("delivery 2 mismatch: body=%q redelivered=%v", string(d2.Body), d2.Redelivered)
	}
	if err := d2.Nack(false, true); err != nil {
		t.Fatalf("nack 2: %v", err)
	}

	// Must NOT be delivered a 3rd time; must appear in DLQ instead.
	assertNoDelivery(t, deliveries, 250*time.Millisecond)

	var dlqMsg amqp091.Delivery
	waitUntil(t, 2*time.Second, 25*time.Millisecond, func() bool {
		m, ok, err := ch.Get(dlq, true)
		if err == nil && ok {
			dlqMsg = m
			return true
		}
		return false
	}, "poison-pill dead-lettered after reaching x-delivery-limit=2")

	if string(dlqMsg.Body) != "poison-pill" {
		t.Fatalf("dlq body mismatch: %q", string(dlqMsg.Body))
	}
	if _, hasDeath := dlqMsg.Headers["x-death"]; !hasDeath {
		t.Fatalf("quorum DLQ message missing x-death header")
	}
}

func TestAMQP091_StreamQueueViaAMQP091_NonDestructiveDualConsumers(t *testing.T) {
	conn, pubCh := dialAmqp091(t)
	if err := pubCh.Confirm(false); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	confirms := pubCh.NotifyPublish(make(chan amqp091.Confirmation, 16))

	sq := uniqueName("q.amqp.stream")
	if _, err := pubCh.QueueDeclare(sq, true, false, false, false, amqp091.Table{
		"x-queue-type": "stream",
	}); err != nil {
		t.Fatalf("declare stream queue: %v", err)
	}
	defer pubCh.QueueDelete(sq, false, false, false)

	want := []string{"s-msg-0", "s-msg-1", "s-msg-2"}
	for _, body := range want {
		mustPublishConfirm(t, pubCh, confirms, "", sq, false, amqp091.Publishing{
			DeliveryMode: amqp091.Persistent,
			Body:         []byte(body),
		})
	}

	consumeAllFromFirst := func(tag string) []string {
		cCh, err := conn.Channel()
		if err != nil {
			t.Fatalf("open stream consumer channel: %v", err)
		}
		defer cCh.Close()
		if err := cCh.Qos(10, 0, false); err != nil {
			t.Fatalf("stream consumer qos: %v", err)
		}
		dels, err := cCh.Consume(sq, tag, false, false, false, false, amqp091.Table{
			"x-stream-offset": "first",
		})
		if err != nil {
			t.Fatalf("consume stream %s: %v", tag, err)
		}
		got := make([]string, 0, len(want))
		for range want {
			d := recvDelivery(t, dels, 3*time.Second)
			got = append(got, string(d.Body))
			if err := d.Ack(false); err != nil {
				t.Fatalf("stream ack (%s): %v", tag, err)
			}
		}
		return got
	}

	got1 := consumeAllFromFirst(uniqueName("c.stream.1"))
	if fmt.Sprint(got1) != fmt.Sprint(want) {
		t.Fatalf("stream consumer 1 mismatch: got %v want %v", got1, want)
	}

	// Second independent consumer reading from "first" must also receive all 3 messages (non-destructive).
	got2 := consumeAllFromFirst(uniqueName("c.stream.2"))
	if fmt.Sprint(got2) != fmt.Sprint(want) {
		t.Fatalf("stream consumer 2 non-destructive replay mismatch: got %v want %v", got2, want)
	}
}

func TestAMQP091_SingleActiveConsumer(t *testing.T) {
	conn, pubCh := dialAmqp091(t)
	if err := pubCh.Confirm(false); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	confirms := pubCh.NotifyPublish(make(chan amqp091.Confirmation, 32))

	q := uniqueName("q.sac")
	if _, err := pubCh.QueueDeclare(q, false, true, false, false, amqp091.Table{
		"x-single-active-consumer": true,
	}); err != nil {
		t.Fatalf("declare SAC queue: %v", err)
	}

	ch1, err := conn.Channel()
	if err != nil {
		t.Fatalf("open ch1: %v", err)
	}
	defer ch1.Close()
	ch2, err := conn.Channel()
	if err != nil {
		t.Fatalf("open ch2: %v", err)
	}
	defer ch2.Close()

	tag1 := uniqueName("c.sac.1")
	tag2 := uniqueName("c.sac.2")
	del1, err := ch1.Consume(q, tag1, false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume c1: %v", err)
	}
	del2, err := ch2.Consume(q, tag2, false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume c2: %v", err)
	}

	// Publish 5 messages: consumer 1 must receive all 5; consumer 2 must receive 0.
	for i := 0; i < 5; i++ {
		mustPublishConfirm(t, pubCh, confirms, "", q, false, amqp091.Publishing{
			Body: []byte(fmt.Sprintf("phase1-%d", i)),
		})
	}
	for i := 0; i < 5; i++ {
		d := recvDelivery(t, del1, 3*time.Second)
		if string(d.Body) != fmt.Sprintf("phase1-%d", i) {
			t.Fatalf("c1 phase1 mismatch: got %q", string(d.Body))
		}
		if err := d.Ack(false); err != nil {
			t.Fatalf("c1 ack: %v", err)
		}
	}
	assertNoDelivery(t, del2, 200*time.Millisecond)

	// Cancel consumer 1 -> consumer 2 must automatically become the active consumer!
	if err := ch1.Cancel(tag1, false); err != nil {
		t.Fatalf("cancel c1: %v", err)
	}

	for i := 0; i < 3; i++ {
		mustPublishConfirm(t, pubCh, confirms, "", q, false, amqp091.Publishing{
			Body: []byte(fmt.Sprintf("phase2-%d", i)),
		})
	}
	for i := 0; i < 3; i++ {
		d := recvDelivery(t, del2, 3*time.Second)
		if string(d.Body) != fmt.Sprintf("phase2-%d", i) {
			t.Fatalf("c2 takeover mismatch: got %q", string(d.Body))
		}
		if err := d.Ack(false); err != nil {
			t.Fatalf("c2 ack: %v", err)
		}
	}
}

func TestAMQP091_DirectReplyToRPC(t *testing.T) {
	conn, clientCh := dialAmqp091(t)
	serverCh, err := conn.Channel()
	if err != nil {
		t.Fatalf("open serverCh: %v", err)
	}
	defer serverCh.Close()

	rpcQueue := uniqueName("q.rpc")
	if _, err := serverCh.QueueDeclare(rpcQueue, false, true, false, false, nil); err != nil {
		t.Fatalf("declare rpc queue: %v", err)
	}
	serverDels, err := serverCh.Consume(rpcQueue, uniqueName("c.rpc.srv"), false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume rpc queue: %v", err)
	}

	// RabbitMQ Direct Reply-To requires autoAck=true on "amq.rabbitmq.reply-to".
	replyDels, err := clientCh.Consume("amq.rabbitmq.reply-to", "", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume amq.rabbitmq.reply-to: %v", err)
	}

	corrID := uniqueName("corr")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := clientCh.PublishWithContext(ctx, "", rpcQueue, false, false, amqp091.Publishing{
		ReplyTo:       "amq.rabbitmq.reply-to",
		CorrelationId: corrID,
		Body:          []byte("ping-rpc"),
	}); err != nil {
		t.Fatalf("publish rpc request: %v", err)
	}

	req := recvDelivery(t, serverDels, 3*time.Second)
	if string(req.Body) != "ping-rpc" || req.CorrelationId != corrID || req.ReplyTo == "" {
		t.Fatalf("rpc request mismatch: body=%q corr=%q replyTo=%q", string(req.Body), req.CorrelationId, req.ReplyTo)
	}
	if err := serverCh.PublishWithContext(ctx, "", req.ReplyTo, false, false, amqp091.Publishing{
		CorrelationId: req.CorrelationId,
		Body:          []byte("pong-rpc"),
	}); err != nil {
		t.Fatalf("publish rpc reply: %v", err)
	}
	if err := req.Ack(false); err != nil {
		t.Fatalf("ack rpc req: %v", err)
	}

	resp := recvDelivery(t, replyDels, 3*time.Second)
	if string(resp.Body) != "pong-rpc" || resp.CorrelationId != corrID {
		t.Fatalf("rpc reply mismatch: body=%q corr=%q", string(resp.Body), resp.CorrelationId)
	}
}

func TestAMQP091_QueueAndExchangeLifecycleAndErrors(t *testing.T) {
	conn1, ch1 := dialAmqp091(t)
	conn2, err := amqp091.Dial(fmt.Sprintf("amqp://guest:guest@%s/", rustmqAmqpAddr()))
	if err != nil {
		t.Fatalf("dial conn2: %v", err)
	}
	defer conn2.Close()

	// 1. Exclusive queue RESOURCE_LOCKED (405) from second connection
	exclQ := uniqueName("q.excl")
	if _, err := ch1.QueueDeclare(exclQ, false, false, true, false, nil); err != nil {
		t.Fatalf("declare exclusive queue: %v", err)
	}
	ch2Lock, err := conn2.Channel()
	if err != nil {
		t.Fatalf("open ch2Lock: %v", err)
	}
	_, err = ch2Lock.QueueDeclare(exclQ, false, false, true, false, nil)
	assertAmqpErrorCode(t, err, amqp091.ResourceLocked, "exclusive queue redeclare from 2nd connection")

	// 2. QueueDeclarePassive on missing queue -> 404 NOT_FOUND
	ch404, err := conn1.Channel()
	if err != nil {
		t.Fatalf("open ch404: %v", err)
	}
	_, err = ch404.QueueDeclarePassive(uniqueName("q.missing"), false, false, false, false, nil)
	assertAmqpErrorCode(t, err, amqp091.NotFound, "QueueDeclarePassive missing queue")

	// 3. Redeclare mismatch -> 406 PRECONDITION_FAILED
	qPrecond := uniqueName("q.precond")
	if _, err := ch1.QueueDeclare(qPrecond, true, false, false, false, nil); err != nil {
		t.Fatalf("declare durable queue: %v", err)
	}
	defer ch1.QueueDelete(qPrecond, false, false, false)

	ch406, err := conn1.Channel()
	if err != nil {
		t.Fatalf("open ch406: %v", err)
	}
	_, err = ch406.QueueDeclare(qPrecond, false, false, false, false, nil)
	assertAmqpErrorCode(t, err, amqp091.PreconditionFailed, "queue redeclare durable mismatch")

	// 4. QueuePurge & QueueDelete(ifUnused, ifEmpty)
	if err := ch1.Confirm(false); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	confirms := ch1.NotifyPublish(make(chan amqp091.Confirmation, 16))
	qLife := uniqueName("q.lifecycle")
	if _, err := ch1.QueueDeclare(qLife, false, false, false, false, nil); err != nil {
		t.Fatalf("declare qLife: %v", err)
	}
	for i := 0; i < 3; i++ {
		mustPublishConfirm(t, ch1, confirms, "", qLife, false, amqp091.Publishing{Body: []byte(fmt.Sprintf("m-%d", i))})
	}

	// QueueDelete with ifEmpty=true while non-empty MUST fail with 406.
	chDelErr, err := conn1.Channel()
	if err != nil {
		t.Fatalf("open chDelErr: %v", err)
	}
	_, err = chDelErr.QueueDelete(qLife, false, true, false)
	assertAmqpErrorCode(t, err, amqp091.PreconditionFailed, "QueueDelete(ifEmpty=true) on non-empty queue")

	purged, err := ch1.QueuePurge(qLife, false)
	if err != nil || purged != 3 {
		t.Fatalf("QueuePurge got (%d, %v), want (3, nil)", purged, err)
	}

	// QueueDelete with ifUnused=true while consumer attached MUST fail with 406.
	consCh, err := conn1.Channel()
	if err != nil {
		t.Fatalf("open consCh: %v", err)
	}
	ctag := uniqueName("c.life")
	if _, err := consCh.Consume(qLife, ctag, true, false, false, false, nil); err != nil {
		t.Fatalf("consume qLife: %v", err)
	}
	chDelUnusedErr, err := conn1.Channel()
	if err != nil {
		t.Fatalf("open chDelUnusedErr: %v", err)
	}
	_, err = chDelUnusedErr.QueueDelete(qLife, true, false, false)
	assertAmqpErrorCode(t, err, amqp091.PreconditionFailed, "QueueDelete(ifUnused=true) with active consumer")

	if err := consCh.Cancel(ctag, false); err != nil {
		t.Fatalf("cancel consumer: %v", err)
	}
	_ = consCh.Close()
	if _, err := ch1.QueueDelete(qLife, true, true, false); err != nil {
		t.Fatalf("QueueDelete(ifUnused=true, ifEmpty=true) after purge+cancel: %v", err)
	}

	// 5. QueueUnbind and ExchangeDelete
	exDel := uniqueName("ex.unbind.del")
	qUnbind := uniqueName("q.unbind")
	if err := ch1.ExchangeDeclare(exDel, "direct", false, false, false, false, nil); err != nil {
		t.Fatalf("declare exDel: %v", err)
	}
	if _, err := ch1.QueueDeclare(qUnbind, false, false, false, false, nil); err != nil {
		t.Fatalf("declare qUnbind: %v", err)
	}
	defer ch1.QueueDelete(qUnbind, false, false, false)
	if err := ch1.QueueBind(qUnbind, "k", exDel, false, nil); err != nil {
		t.Fatalf("queue bind: %v", err)
	}
	mustPublishConfirm(t, ch1, confirms, exDel, "k", false, amqp091.Publishing{Body: []byte("before-unbind")})
	if m, ok, err := ch1.Get(qUnbind, true); err != nil || !ok || string(m.Body) != "before-unbind" {
		t.Fatalf("before unbind get failed: ok=%v body=%q err=%v", ok, string(m.Body), err)
	}

	if err := ch1.QueueUnbind(qUnbind, "k", exDel, nil); err != nil {
		t.Fatalf("queue unbind: %v", err)
	}
	mustPublishConfirm(t, ch1, confirms, exDel, "k", false, amqp091.Publishing{Body: []byte("after-q-unbind")})
	if _, ok, err := ch1.Get(qUnbind, true); err != nil || ok {
		t.Fatalf("message routed after QueueUnbind: ok=%v err=%v", ok, err)
	}

	if err := ch1.ExchangeDelete(exDel, false, false); err != nil {
		t.Fatalf("exchange delete exDel: %v", err)
	}
	chEx404, err := conn1.Channel()
	if err != nil {
		t.Fatalf("open chEx404: %v", err)
	}
	err = chEx404.ExchangeDeclarePassive(exDel, "direct", false, false, false, false, nil)
	assertAmqpErrorCode(t, err, amqp091.NotFound, "ExchangeDeclarePassive after ExchangeDelete")
}

func TestAMQP091_ExchangeUnbind(t *testing.T) {
	_, ch := dialAmqp091(t)
	if err := ch.Confirm(false); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	confirms := ch.NotifyPublish(make(chan amqp091.Confirmation, 16))

	exSrc := uniqueName("ex.e2e.unbind.src")
	exDst := uniqueName("ex.e2e.unbind.dst")
	q := uniqueName("q.e2e.unbind")
	if err := ch.ExchangeDeclare(exSrc, "direct", false, false, false, false, nil); err != nil {
		t.Fatalf("declare exSrc: %v", err)
	}
	defer ch.ExchangeDelete(exSrc, false, false)
	if err := ch.ExchangeDeclare(exDst, "direct", false, false, false, false, nil); err != nil {
		t.Fatalf("declare exDst: %v", err)
	}
	defer ch.ExchangeDelete(exDst, false, false)
	if _, err := ch.QueueDeclare(q, false, false, false, false, nil); err != nil {
		t.Fatalf("declare q: %v", err)
	}
	defer ch.QueueDelete(q, false, false, false)

	if err := ch.ExchangeBind(exDst, "k", exSrc, false, nil); err != nil {
		t.Fatalf("exchange bind: %v", err)
	}
	if err := ch.QueueBind(q, "k", exDst, false, nil); err != nil {
		t.Fatalf("queue bind: %v", err)
	}
	mustPublishConfirm(t, ch, confirms, exSrc, "k", false, amqp091.Publishing{Body: []byte("before-ex-unbind")})
	if m, ok, err := ch.Get(q, true); err != nil || !ok || string(m.Body) != "before-ex-unbind" {
		t.Fatalf("before ExchangeUnbind get failed: ok=%v body=%q err=%v", ok, string(m.Body), err)
	}

	// RabbitMQ AMQP 0-9-1 spec: Exchange.Unbind (40,40) -> Exchange.Unbind-Ok (40,51).
	if err := ch.ExchangeUnbind(exDst, "k", exSrc, false, nil); err != nil {
		t.Fatalf("exchange unbind: %v", err)
	}
	mustPublishConfirm(t, ch, confirms, exSrc, "k", false, amqp091.Publishing{Body: []byte("after-ex-unbind")})
	if _, ok, err := ch.Get(q, true); err != nil || ok {
		t.Fatalf("message routed after ExchangeUnbind: ok=%v err=%v", ok, err)
	}
}

func TestAMQP091_CCAndBCCHeaderRouting(t *testing.T) {
	_, ch := dialAmqp091(t)
	if err := ch.Confirm(false); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	confirms := ch.NotifyPublish(make(chan amqp091.Confirmation, 16))

	ex := uniqueName("ex.ccbcc")
	qMain := uniqueName("q.ccbcc.main")
	qCC := uniqueName("q.ccbcc.cc")
	qBCC := uniqueName("q.ccbcc.bcc")
	if err := ch.ExchangeDeclare(ex, "direct", false, true, false, false, nil); err != nil {
		t.Fatalf("declare ex: %v", err)
	}
	for _, tc := range []struct{ q, rk string }{
		{qMain, "rk.main"},
		{qCC, "rk.cc"},
		{qBCC, "rk.bcc"},
	} {
		if _, err := ch.QueueDeclare(tc.q, false, true, false, false, nil); err != nil {
			t.Fatalf("declare %s: %v", tc.q, err)
		}
		if err := ch.QueueBind(tc.q, tc.rk, ex, false, nil); err != nil {
			t.Fatalf("bind %s: %v", tc.q, err)
		}
	}

	mustPublishConfirm(t, ch, confirms, ex, "rk.main", false, amqp091.Publishing{
		Headers: amqp091.Table{
			"CC":   []any{"rk.cc"},
			"BCC":  []any{"rk.bcc"},
			"keep": "visible",
		},
		Body: []byte("cc-bcc-msg"),
	})

	for _, q := range []string{qMain, qCC, qBCC} {
		m, ok, err := ch.Get(q, true)
		if err != nil || !ok || string(m.Body) != "cc-bcc-msg" {
			t.Fatalf("queue %s missing CC/BCC message: ok=%v body=%q err=%v", q, ok, string(m.Body), err)
		}
		if _, hasBCC := m.Headers["BCC"]; hasBCC {
			t.Fatalf("queue %s leaked BCC header: %#v", q, m.Headers["BCC"])
		}
		if _, hasCC := m.Headers["CC"]; !hasCC {
			t.Fatalf("queue %s missing preserved CC header: %#v", q, m.Headers)
		}
		if m.Headers["keep"] != "visible" {
			t.Fatalf("queue %s custom header mismatch: %#v", q, m.Headers["keep"])
		}
	}
}

func TestAMQP091_LargeMultiFramePayloadAndFullProperties(t *testing.T) {
	_, ch := dialAmqp091(t)
	if err := ch.Confirm(false); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	confirms := ch.NotifyPublish(make(chan amqp091.Confirmation, 8))

	q := uniqueName("q.large.props")
	if _, err := ch.QueueDeclare(q, false, true, false, false, nil); err != nil {
		t.Fatalf("declare q: %v", err)
	}

	// 220 KiB exceeds 128 KiB frame_max -> spans multiple AMQP Body frames.
	payload := make([]byte, 220*1024+37)
	for i := range payload {
		payload[i] = byte((i*31 + 17) & 0xff)
	}
	ts := time.Unix(1735689600, 0).UTC()

	mustPublishConfirm(t, ch, confirms, "", q, false, amqp091.Publishing{
		ContentType:     "application/octet-stream",
		ContentEncoding: "identity",
		DeliveryMode:    amqp091.Persistent,
		Priority:        7,
		CorrelationId:   "corr-999",
		ReplyTo:         "reply.queue",
		MessageId:       "msg-id-42",
		Timestamp:       ts,
		Type:            "compat.large",
		UserId:          "guest",
		AppId:           "go-compat-suite",
		Headers: amqp091.Table{
			"str":   "hello",
			"i32":   int32(-12345),
			"i64":   int64(9876543210),
			"flag":  true,
			"flt":   float64(3.14159),
			"arr":   []any{"a", int32(2), true},
			"child": amqp091.Table{"k1": "v1", "k2": int32(42)},
		},
		Body: payload,
	})

	deliveries, err := ch.Consume(q, uniqueName("c.large"), true, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume: %v", err)
	}
	d := recvDelivery(t, deliveries, 5*time.Second)
	if !bytes.Equal(d.Body, payload) {
		t.Fatalf("large payload mismatch: got len=%d want len=%d", len(d.Body), len(payload))
	}
	if d.ContentType != "application/octet-stream" ||
		d.ContentEncoding != "identity" ||
		d.DeliveryMode != amqp091.Persistent ||
		d.Priority != 7 ||
		d.CorrelationId != "corr-999" ||
		d.ReplyTo != "reply.queue" ||
		d.MessageId != "msg-id-42" ||
		!d.Timestamp.Equal(ts) ||
		d.Type != "compat.large" ||
		d.UserId != "guest" ||
		d.AppId != "go-compat-suite" {
		t.Fatalf("BasicProperties mismatch: ct=%q ce=%q dm=%d prio=%d corr=%q reply=%q mid=%q ts=%v type=%q uid=%q app=%q",
			d.ContentType, d.ContentEncoding, d.DeliveryMode, d.Priority, d.CorrelationId,
			d.ReplyTo, d.MessageId, d.Timestamp, d.Type, d.UserId, d.AppId)
	}
	if d.Headers["str"] != "hello" || d.Headers["flag"] != true {
		t.Fatalf("top-level headers mismatch: %#v", d.Headers)
	}
	child, ok := d.Headers["child"].(amqp091.Table)
	if !ok || child["k1"] != "v1" {
		t.Fatalf("nested table mismatch: %#v", d.Headers["child"])
	}
	arr, ok := d.Headers["arr"].([]any)
	if !ok || len(arr) != 3 || arr[0] != "a" || arr[2] != true {
		t.Fatalf("array header mismatch: %#v", d.Headers["arr"])
	}
}

func TestAMQP091_AuthFailureAndUserIdSpoofing(t *testing.T) {
	// 1. Wrong password must be rejected during AMQP handshake.
	badConn, err := amqp091.Dial(fmt.Sprintf("amqp://guest:wrong-password@%s/", rustmqAmqpAddr()))
	if err == nil {
		_ = badConn.Close()
		t.Fatalf("expected auth failure with wrong password, but dial succeeded")
	}

	// 2. Authenticated as "guest" publishing with spoofed UserId "impostor" must fail with 406 PRECONDITION_FAILED.
	conn, err := amqp091.Dial(fmt.Sprintf("amqp://guest:guest@%s/", rustmqAmqpAddr()))
	if err != nil {
		t.Fatalf("dial valid user: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("open channel: %v", err)
	}
	q := uniqueName("q.spoof")
	if _, err := ch.QueueDeclare(q, false, true, false, false, nil); err != nil {
		t.Fatalf("declare q: %v", err)
	}
	closeCh := ch.NotifyClose(make(chan *amqp091.Error, 1))
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = ch.PublishWithContext(ctx, "", q, false, false, amqp091.Publishing{
		UserId: "impostor",
		Body:   []byte("spoofed"),
	})

	select {
	case amqpErr := <-closeCh:
		if amqpErr == nil {
			t.Fatalf("channel closed without AMQP error on user_id spoofing")
		}
		if amqpErr.Code != amqp091.PreconditionFailed {
			t.Fatalf("user_id spoofing closed channel with code %d (%s), want %d (PRECONDITION_FAILED)",
				amqpErr.Code, amqpErr.Reason, amqp091.PreconditionFailed)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("expected channel close with 406 PRECONDITION_FAILED on spoofed user_id, but channel stayed open")
	}
}
