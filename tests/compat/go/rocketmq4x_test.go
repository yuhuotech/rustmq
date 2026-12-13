package compat

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/rocketmq-client-go/v2"
	"github.com/apache/rocketmq-client-go/v2/consumer"
	"github.com/apache/rocketmq-client-go/v2/primitive"
	"github.com/apache/rocketmq-client-go/v2/producer"
)

func newRMQ4xProducer(t *testing.T, extraOpts ...producer.Option) rocketmq.Producer {
	t.Helper()
	opts := []producer.Option{
		producer.WithNameServer([]string{rustmqNameSrvAddr()}),
		producer.WithGroupName(uniqueName("rmq4x_pg")),
		producer.WithInstanceName(uniqueName("rmq4x_pi")),
		producer.WithRetry(2),
	}
	opts = append(opts, extraOpts...)
	p, err := rocketmq.NewProducer(opts...)
	if err != nil {
		t.Fatalf("new rmq4x producer: %v", err)
	}
	if err := p.Start(); err != nil {
		t.Fatalf("start rmq4x producer: %v", err)
	}
	t.Cleanup(func() { _ = p.Shutdown() })
	return p
}

func TestRocketMQ4x_SendModes_SyncAsyncOneWayAndClusteringConsume(t *testing.T) {
	topic := uniqueName("RMQ4xSendModes")
	p := newRMQ4xProducer(t)
	ctx := context.Background()

	// 1. Sync send
	mSync := primitive.NewMessage(topic, []byte("mode-sync"))
	mSync.WithTag("ModeTag")
	mSync.WithProperty("mode", "sync")
	res, err := p.SendSync(ctx, mSync)
	if err != nil || res == nil || res.Status != primitive.SendOK {
		t.Fatalf("SendSync failed: err=%v res=%+v", err, res)
	}

	// 2. Async send
	asyncDone := make(chan error, 1)
	mAsync := primitive.NewMessage(topic, []byte("mode-async"))
	mAsync.WithTag("ModeTag")
	mAsync.WithProperty("mode", "async")
	if err := p.SendAsync(ctx, func(_ context.Context, r *primitive.SendResult, e error) {
		if e != nil {
			asyncDone <- e
			return
		}
		if r == nil || r.Status != primitive.SendOK {
			asyncDone <- fmt.Errorf("SendAsync unexpected status: %+v", r)
			return
		}
		asyncDone <- nil
	}, mAsync); err != nil {
		t.Fatalf("SendAsync invoke failed: %v", err)
	}
	select {
	case err := <-asyncDone:
		if err != nil {
			t.Fatalf("SendAsync callback failed: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("SendAsync callback timed out")
	}

	// 3. OneWay send
	mOneWay := primitive.NewMessage(topic, []byte("mode-oneway"))
	mOneWay.WithTag("ModeTag")
	mOneWay.WithProperty("mode", "oneway")
	if err := p.SendOneWay(ctx, mOneWay); err != nil {
		t.Fatalf("SendOneWay failed: %v", err)
	}

	// Consume all 3 via Clustering PushConsumer
	var mu sync.Mutex
	got := map[string]string{}
	done := make(chan struct{})
	c, err := rocketmq.NewPushConsumer(
		consumer.WithNameServer([]string{rustmqNameSrvAddr()}),
		consumer.WithGroupName(uniqueName("rmq4x_cg_modes")),
		consumer.WithInstance(uniqueName("rmq4x_ci_modes")),
		consumer.WithConsumerModel(consumer.Clustering),
		consumer.WithConsumeFromWhere(consumer.ConsumeFromFirstOffset),
	)
	if err != nil {
		t.Fatalf("new push consumer: %v", err)
	}
	if err := c.Subscribe(topic, consumer.MessageSelector{Type: consumer.TAG, Expression: "ModeTag"},
		func(_ context.Context, msgs ...*primitive.MessageExt) (consumer.ConsumeResult, error) {
			mu.Lock()
			defer mu.Unlock()
			for _, m := range msgs {
				got[string(m.Body)] = m.GetProperty("mode")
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
		t.Fatalf("subscribe: %v", err)
	}
	if err := c.Start(); err != nil {
		t.Fatalf("start consumer: %v", err)
	}
	defer c.Shutdown()

	select {
	case <-done:
	case <-time.After(15 * time.Second):
		mu.Lock()
		t.Fatalf("timed out waiting for Sync/Async/OneWay messages, got %v", got)
	}

	mu.Lock()
	defer mu.Unlock()
	for body, wantProp := range map[string]string{
		"mode-sync":   "sync",
		"mode-async":  "async",
		"mode-oneway": "oneway",
	} {
		if got[body] != wantProp {
			t.Fatalf("message %q property mismatch: got %q want %q", body, got[body], wantProp)
		}
	}
}

func TestRocketMQ4x_BatchSendAndLargeCompressedMessage(t *testing.T) {
	topic := uniqueName("RMQ4xBatchLarge")
	p := newRMQ4xProducer(t, producer.WithCompressMsgBodyOverHowmuch(4096))
	ctx := context.Background()

	// 1. Batch send (3 messages in one SendSync call)
	batchMsgs := []*primitive.Message{
		primitive.NewMessage(topic, []byte("batch-0")),
		primitive.NewMessage(topic, []byte("batch-1")),
		primitive.NewMessage(topic, []byte("batch-2")),
	}
	res, err := p.SendSync(ctx, batchMsgs...)
	if err != nil || res == nil || res.Status != primitive.SendOK {
		t.Fatalf("batch SendSync failed: err=%v res=%+v", err, res)
	}

	// 2. Large (> 8 KiB) compressible payload exceeding 4 KiB compression threshold
	largePayload := bytes.Repeat([]byte("RustMQ-RocketMQ4x-Compressible-Block-0123456789!"), 250) // 12 KiB
	mLarge := primitive.NewMessage(topic, largePayload)
	mLarge.WithTag("LargeTag")
	resLarge, err := p.SendSync(ctx, mLarge)
	if err != nil || resLarge == nil || resLarge.Status != primitive.SendOK {
		t.Fatalf("large compressed SendSync failed: err=%v res=%+v", err, resLarge)
	}

	var mu sync.Mutex
	gotBatch := map[string]bool{}
	gotLarge := false
	done := make(chan struct{})

	c, err := rocketmq.NewPushConsumer(
		consumer.WithNameServer([]string{rustmqNameSrvAddr()}),
		consumer.WithGroupName(uniqueName("rmq4x_cg_batch")),
		consumer.WithInstance(uniqueName("rmq4x_ci_batch")),
		consumer.WithConsumeFromWhere(consumer.ConsumeFromFirstOffset),
	)
	if err != nil {
		t.Fatalf("new consumer: %v", err)
	}
	if err := c.Subscribe(topic, consumer.MessageSelector{Type: consumer.TAG, Expression: "*"},
		func(_ context.Context, msgs ...*primitive.MessageExt) (consumer.ConsumeResult, error) {
			mu.Lock()
			defer mu.Unlock()
			for _, m := range msgs {
				if len(m.Body) == len(largePayload) && bytes.Equal(m.Body, largePayload) {
					gotLarge = true
				} else {
					gotBatch[string(m.Body)] = true
				}
				if gotLarge && len(gotBatch) == 3 {
					select {
					case <-done:
					default:
						close(done)
					}
				}
			}
			return consumer.ConsumeSuccess, nil
		}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := c.Start(); err != nil {
		t.Fatalf("start consumer: %v", err)
	}
	defer c.Shutdown()

	select {
	case <-done:
	case <-time.After(15 * time.Second):
		mu.Lock()
		t.Fatalf("timed out waiting for batch+large messages: gotBatch=%v gotLarge=%v", gotBatch, gotLarge)
	}
}

func TestRocketMQ4x_TagFiltering(t *testing.T) {
	topic := uniqueName("RMQ4xTagFilter")
	p := newRMQ4xProducer(t)
	ctx := context.Background()

	tags := []string{"TagA", "TagB", "TagC", "TagD"}
	for _, tag := range tags {
		m := primitive.NewMessage(topic, []byte("body-"+tag))
		m.WithTag(tag)
		res, err := p.SendSync(ctx, m)
		if err != nil || res.Status != primitive.SendOK {
			t.Fatalf("send tag %s failed: err=%v res=%+v", tag, err, res)
		}
	}

	collectTags := func(expr string, wantCount int) map[string]bool {
		t.Helper()
		var mu sync.Mutex
		got := map[string]bool{}
		done := make(chan struct{})
		c, err := rocketmq.NewPushConsumer(
			consumer.WithNameServer([]string{rustmqNameSrvAddr()}),
			consumer.WithGroupName(uniqueName("rmq4x_cg_tag")),
			consumer.WithInstance(uniqueName("rmq4x_ci_tag")),
			consumer.WithConsumeFromWhere(consumer.ConsumeFromFirstOffset),
		)
		if err != nil {
			t.Fatalf("new consumer (%s): %v", expr, err)
		}
		if err := c.Subscribe(topic, consumer.MessageSelector{Type: consumer.TAG, Expression: expr},
			func(_ context.Context, msgs ...*primitive.MessageExt) (consumer.ConsumeResult, error) {
				mu.Lock()
				defer mu.Unlock()
				for _, m := range msgs {
					got[m.GetTags()] = true
					if len(got) >= wantCount {
						select {
						case <-done:
						default:
							close(done)
						}
					}
				}
				return consumer.ConsumeSuccess, nil
			}); err != nil {
			t.Fatalf("subscribe (%s): %v", expr, err)
		}
		if err := c.Start(); err != nil {
			t.Fatalf("start consumer (%s): %v", expr, err)
		}
		defer c.Shutdown()

		select {
		case <-done:
		case <-time.After(15 * time.Second):
			mu.Lock()
			t.Fatalf("tag expression %q timed out: got %v (want %d)", expr, got, wantCount)
		}
		// Give a brief window to catch any leaked non-matching tags.
		time.Sleep(400 * time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		return got
	}

	// 1. Single tag: TagA only
	gotSingle := collectTags("TagA", 1)
	if len(gotSingle) != 1 || !gotSingle["TagA"] {
		t.Fatalf("single tag filter 'TagA' mismatch: got %v", gotSingle)
	}

	// 2. Multi-tag OR: TagA || TagB
	gotOr := collectTags("TagA || TagB", 2)
	if len(gotOr) != 2 || !gotOr["TagA"] || !gotOr["TagB"] {
		t.Fatalf("multi-tag OR filter 'TagA || TagB' mismatch: got %v", gotOr)
	}

	// 3. Wildcard: *
	gotAll := collectTags("*", 4)
	if len(gotAll) != 4 {
		t.Fatalf("wildcard '*' filter mismatch: got %v (want all 4 tags)", gotAll)
	}
}

func TestRocketMQ4x_DelayedMessage(t *testing.T) {
	topic := uniqueName("RMQ4xDelay")
	p := newRMQ4xProducer(t)
	ctx := context.Background()

	// Warmup message with a different tag ensures topic route exists immediately for consumer.
	warm := primitive.NewMessage(topic, []byte("warmup"))
	warm.WithTag("WarmTag")
	if res, err := p.SendSync(ctx, warm); err != nil || res.Status != primitive.SendOK {
		t.Fatalf("warmup send failed: err=%v res=%+v", err, res)
	}

	recvTimeCh := make(chan time.Time, 1)
	c, err := rocketmq.NewPushConsumer(
		consumer.WithNameServer([]string{rustmqNameSrvAddr()}),
		consumer.WithGroupName(uniqueName("rmq4x_cg_delay")),
		consumer.WithInstance(uniqueName("rmq4x_ci_delay")),
		consumer.WithConsumeFromWhere(consumer.ConsumeFromFirstOffset),
	)
	if err != nil {
		t.Fatalf("new consumer: %v", err)
	}
	if err := c.Subscribe(topic, consumer.MessageSelector{Type: consumer.TAG, Expression: "DelayTag"},
		func(_ context.Context, msgs ...*primitive.MessageExt) (consumer.ConsumeResult, error) {
			for _, m := range msgs {
				if string(m.Body) == "delayed-level-1" {
					select {
					case recvTimeCh <- time.Now():
					default:
					}
				}
			}
			return consumer.ConsumeSuccess, nil
		}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := c.Start(); err != nil {
		t.Fatalf("start consumer: %v", err)
	}
	defer c.Shutdown()

	// Delay level 1 = 1s in rustmq.compat.toml
	msg := primitive.NewMessage(topic, []byte("delayed-level-1"))
	msg.WithTag("DelayTag")
	msg.WithDelayTimeLevel(1)
	sentAt := time.Now()
	res, err := p.SendSync(ctx, msg)
	if err != nil || res.Status != primitive.SendOK {
		t.Fatalf("send delayed message failed: err=%v res=%+v", err, res)
	}

	select {
	case recvAt := <-recvTimeCh:
		elapsed := recvAt.Sub(sentAt)
		if elapsed < 900*time.Millisecond {
			t.Fatalf("delayed message (level 1 = 1s) delivered too early: elapsed=%v", elapsed)
		}
	case <-time.After(15 * time.Second):
		t.Fatalf("timed out waiting for RocketMQ 4.x level-1 delayed message")
	}
}

func TestRocketMQ4x_BroadcastingConsumerModel(t *testing.T) {
	topic := uniqueName("RMQ4xBroadcast")
	sharedGroup := uniqueName("rmq4x_cg_bcast")
	p := newRMQ4xProducer(t)
	ctx := context.Background()

	const msgCount = 3
	for i := 0; i < msgCount; i++ {
		m := primitive.NewMessage(topic, []byte(fmt.Sprintf("bcast-%d", i)))
		if res, err := p.SendSync(ctx, m); err != nil || res.Status != primitive.SendOK {
			t.Fatalf("send bcast-%d failed: err=%v res=%+v", i, err, res)
		}
	}

	startBroadcaster := func(idx int) (chan struct{}, *sync.Mutex, map[string]bool, func()) {
		var mu sync.Mutex
		got := map[string]bool{}
		done := make(chan struct{})
		c, err := rocketmq.NewPushConsumer(
			consumer.WithNameServer([]string{rustmqNameSrvAddr()}),
			consumer.WithGroupName(sharedGroup),
			consumer.WithInstance(uniqueName(fmt.Sprintf("rmq4x_bcast_%d", idx))),
			consumer.WithConsumerModel(consumer.BroadCasting),
			consumer.WithConsumeFromWhere(consumer.ConsumeFromFirstOffset),
		)
		if err != nil {
			t.Fatalf("new broadcast consumer %d: %v", idx, err)
		}
		if err := c.Subscribe(topic, consumer.MessageSelector{Type: consumer.TAG, Expression: "*"},
			func(_ context.Context, msgs ...*primitive.MessageExt) (consumer.ConsumeResult, error) {
				mu.Lock()
				defer mu.Unlock()
				for _, m := range msgs {
					got[string(m.Body)] = true
					if len(got) == msgCount {
						select {
						case <-done:
						default:
							close(done)
						}
					}
				}
				return consumer.ConsumeSuccess, nil
			}); err != nil {
			t.Fatalf("subscribe broadcast consumer %d: %v", idx, err)
		}
		if err := c.Start(); err != nil {
			t.Fatalf("start broadcast consumer %d: %v", idx, err)
		}
		return done, &mu, got, func() { _ = c.Shutdown() }
	}

	done1, mu1, got1, stop1 := startBroadcaster(1)
	defer stop1()
	done2, mu2, got2, stop2 := startBroadcaster(2)
	defer stop2()

	for idx, ch := range []chan struct{}{done1, done2} {
		select {
		case <-ch:
		case <-time.After(15 * time.Second):
			mu1.Lock()
			mu2.Lock()
			t.Fatalf("broadcast consumer %d timed out: c1=%v c2=%v", idx+1, got1, got2)
		}
	}
}

func TestRocketMQ4x_ConsumerRetryLater(t *testing.T) {
	topic := uniqueName("RMQ4xRetry")
	group := uniqueName("rmq4x_cg_retry")
	p := newRMQ4xProducer(t)
	ctx := context.Background()

	m := primitive.NewMessage(topic, []byte("retry-then-succeed"))
	if res, err := p.SendSync(ctx, m); err != nil || res.Status != primitive.SendOK {
		t.Fatalf("send retry msg failed: err=%v res=%+v", err, res)
	}

	var attempts atomic.Int32
	var retryReconsumeTimes atomic.Int32
	succeeded := make(chan struct{})

	c, err := rocketmq.NewPushConsumer(
		consumer.WithNameServer([]string{rustmqNameSrvAddr()}),
		consumer.WithGroupName(group),
		consumer.WithInstance(uniqueName("rmq4x_ci_retry")),
		consumer.WithConsumerModel(consumer.Clustering),
		consumer.WithConsumeFromWhere(consumer.ConsumeFromFirstOffset),
		consumer.WithMaxReconsumeTimes(3),
	)
	if err != nil {
		t.Fatalf("new retry consumer: %v", err)
	}
	if err := c.Subscribe(topic, consumer.MessageSelector{Type: consumer.TAG, Expression: "*"},
		func(_ context.Context, msgs ...*primitive.MessageExt) (consumer.ConsumeResult, error) {
			for _, msg := range msgs {
				if string(msg.Body) != "retry-then-succeed" {
					continue
				}
				n := attempts.Add(1)
				if n == 1 {
					return consumer.ConsumeRetryLater, nil
				}
				retryReconsumeTimes.Store(msg.ReconsumeTimes)
				select {
				case <-succeeded:
				default:
					close(succeeded)
				}
			}
			return consumer.ConsumeSuccess, nil
		}); err != nil {
		t.Fatalf("subscribe retry consumer: %v", err)
	}
	if err := c.Start(); err != nil {
		t.Fatalf("start retry consumer: %v", err)
	}
	defer c.Shutdown()

	// RocketMQ 4.x default first retry delay level is 3 (10s in delay_levels), so allow up to 25s.
	select {
	case <-succeeded:
	case <-time.After(25 * time.Second):
		t.Fatalf("timed out waiting for %%RETRY%%%s redelivery (attempts=%d)", group, attempts.Load())
	}

	if attempts.Load() < 2 {
		t.Fatalf("expected >= 2 delivery attempts, got %d", attempts.Load())
	}
	if retryReconsumeTimes.Load() < 1 {
		t.Fatalf("expected ReconsumeTimes >= 1 on retried message, got %d", retryReconsumeTimes.Load())
	}
}
