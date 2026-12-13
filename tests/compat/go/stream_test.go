package compat

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	stream_amqp "github.com/rabbitmq/rabbitmq-stream-go-client/pkg/amqp"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/message"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/stream"
)

func newStreamEnv(t *testing.T) *stream.Environment {
	t.Helper()
	env, err := stream.NewEnvironment(
		stream.NewEnvironmentOptions().
			SetHost(rustmqHost()).
			SetPort(rustmqStreamPort()).
			SetUser("guest").
			SetPassword("guest"),
	)
	if err != nil {
		t.Fatalf("new stream environment (%s:%d): %v", rustmqHost(), rustmqStreamPort(), err)
	}
	t.Cleanup(func() { _ = env.Close() })
	return env
}

func publishStreamAndWaitConfirm(t *testing.T, prod *stream.Producer, msgs []message.StreamMessage) {
	t.Helper()
	chConfirm := prod.NotifyPublishConfirmation()
	done := make(chan error, 1)
	var count atomic.Int32
	target := int32(len(msgs))

	go func() {
		for batch := range chConfirm {
			for _, c := range batch {
				if !c.IsConfirmed() {
					done <- fmt.Errorf("stream publish id=%d failed with status=%d", c.GetPublishingId(), c.GetError())
					return
				}
				if count.Add(1) == target {
					done <- nil
					return
				}
			}
		}
	}()

	for _, m := range msgs {
		if err := prod.Send(m); err != nil {
			t.Fatalf("stream Send failed: %v", err)
		}
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for stream confirms (%d/%d)", count.Load(), target)
	}
}

func TestStream_CreatePublishConfirmAndFirstOffsetOrder(t *testing.T) {
	env := newStreamEnv(t)
	name := uniqueName("stream_order")
	if err := env.DeclareStream(name, stream.NewStreamOptions()); err != nil {
		t.Fatalf("DeclareStream: %v", err)
	}
	defer env.DeleteStream(name)

	prod, err := env.NewProducer(name, stream.NewProducerOptions().SetProducerName(uniqueName("prod")))
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	const total = 10
	msgs := make([]message.StreamMessage, total)
	want := make([]string, total)
	for i := 0; i < total; i++ {
		body := fmt.Sprintf("order-msg-%02d", i)
		want[i] = body
		msgs[i] = stream_amqp.NewMessage([]byte(body))
	}
	publishStreamAndWaitConfirm(t, prod, msgs)
	_ = prod.Close()

	var mu sync.Mutex
	got := make([]string, 0, total)
	done := make(chan struct{})
	cons, err := env.NewConsumer(name, func(_ stream.ConsumerContext, m *stream_amqp.Message) {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, string(m.GetData()))
		if len(got) == total {
			select {
			case <-done:
			default:
				close(done)
			}
		}
	}, stream.NewConsumerOptions().SetOffset(stream.OffsetSpecification{}.First()))
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}
	defer cons.Close()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		mu.Lock()
		t.Fatalf("timed out waiting for stream deliveries (%d/%d): %v", len(got), total, got)
	}
	mu.Lock()
	defer mu.Unlock()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("stream order/payload mismatch:\ngot:  %v\nwant: %v", got, want)
	}
}

func TestStream_OffsetSpecifications_OffsetLastNext(t *testing.T) {
	env := newStreamEnv(t)
	name := uniqueName("stream_offsets")
	if err := env.DeclareStream(name, stream.NewStreamOptions()); err != nil {
		t.Fatalf("DeclareStream: %v", err)
	}
	defer env.DeleteStream(name)

	prod, err := env.NewProducer(name, stream.NewProducerOptions())
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer prod.Close()

	initial := make([]message.StreamMessage, 5)
	for i := 0; i < 5; i++ {
		initial[i] = stream_amqp.NewMessage([]byte(fmt.Sprintf("off-%d", i)))
	}
	publishStreamAndWaitConfirm(t, prod, initial)

	// 1. OffsetSpecification.Offset(2) -> must deliver offsets 2, 3, 4
	var muOff sync.Mutex
	var gotOff []string
	offDone := make(chan struct{})
	cOff, err := env.NewConsumer(name, func(_ stream.ConsumerContext, m *stream_amqp.Message) {
		muOff.Lock()
		defer muOff.Unlock()
		gotOff = append(gotOff, string(m.GetData()))
		if len(gotOff) == 3 {
			select {
			case <-offDone:
			default:
				close(offDone)
			}
		}
	}, stream.NewConsumerOptions().SetOffset(stream.OffsetSpecification{}.Offset(2)))
	if err != nil {
		t.Fatalf("NewConsumer Offset(2): %v", err)
	}
	select {
	case <-offDone:
	case <-time.After(5 * time.Second):
		t.Fatalf("Offset(2) timed out, got %v", gotOff)
	}
	_ = cOff.Close()
	if fmt.Sprint(gotOff) != "[off-2 off-3 off-4]" {
		t.Fatalf("Offset(2) mismatch: got %v, want [off-2 off-3 off-4]", gotOff)
	}

	// 2. OffsetSpecification.Last() -> must deliver the last chunk (including off-4)
	lastFound := make(chan struct{})
	var muLast sync.Mutex
	var gotLast []string
	cLast, err := env.NewConsumer(name, func(_ stream.ConsumerContext, m *stream_amqp.Message) {
		muLast.Lock()
		defer muLast.Unlock()
		s := string(m.GetData())
		gotLast = append(gotLast, s)
		if s == "off-4" {
			select {
			case <-lastFound:
			default:
				close(lastFound)
			}
		}
	}, stream.NewConsumerOptions().SetOffset(stream.OffsetSpecification{}.Last()))
	if err != nil {
		t.Fatalf("NewConsumer Last(): %v", err)
	}
	select {
	case <-lastFound:
	case <-time.After(5 * time.Second):
		muLast.Lock()
		t.Fatalf("Last() timed out waiting for off-4, got %v", gotLast)
	}
	_ = cLast.Close()

	// 3. OffsetSpecification.Next() -> live tailing: must NOT deliver historical 0..4, MUST deliver newly published off-5
	nextCh := make(chan string, 8)
	cNext, err := env.NewConsumer(name, func(_ stream.ConsumerContext, m *stream_amqp.Message) {
		nextCh <- string(m.GetData())
	}, stream.NewConsumerOptions().SetOffset(stream.OffsetSpecification{}.Next()))
	if err != nil {
		t.Fatalf("NewConsumer Next(): %v", err)
	}
	defer cNext.Close()

	// Ensure no historical messages leak to Next().
	select {
	case leaked := <-nextCh:
		t.Fatalf("Next() unexpectedly delivered historical message: %q", leaked)
	case <-time.After(200 * time.Millisecond):
	}

	if err := prod.Send(stream_amqp.NewMessage([]byte("live-tail-msg"))); err != nil {
		t.Fatalf("send live tail msg: %v", err)
	}
	select {
	case got := <-nextCh:
		if got != "live-tail-msg" {
			t.Fatalf("Next() live tail mismatch: got %q, want live-tail-msg", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("Next() timed out waiting for live tail message")
	}
}

func TestStream_StoreAndQueryOffsetPersistence(t *testing.T) {
	env := newStreamEnv(t)
	name := uniqueName("stream_store_off")
	if err := env.DeclareStream(name, stream.NewStreamOptions()); err != nil {
		t.Fatalf("DeclareStream: %v", err)
	}
	defer env.DeleteStream(name)

	prod, err := env.NewProducer(name, stream.NewProducerOptions())
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	msgs := make([]message.StreamMessage, 4)
	for i := 0; i < 4; i++ {
		msgs[i] = stream_amqp.NewMessage([]byte(fmt.Sprintf("item-%d", i)))
	}
	publishStreamAndWaitConfirm(t, prod, msgs)
	_ = prod.Close()

	consName := uniqueName("sub_off")
	done := make(chan struct{})
	var seen atomic.Int32
	cons, err := env.NewConsumer(name, func(_ stream.ConsumerContext, _ *stream_amqp.Message) {
		if seen.Add(1) == 4 {
			select {
			case <-done:
			default:
				close(done)
			}
		}
	}, stream.NewConsumerOptions().SetConsumerName(consName).SetOffset(stream.OffsetSpecification{}.First()))
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}
	defer cons.Close()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out consuming 4 messages (got %d)", seen.Load())
	}

	for _, targetOff := range []int64{1, 3} {
		if err := cons.StoreCustomOffset(targetOff); err != nil {
			t.Fatalf("StoreCustomOffset(%d): %v", targetOff, err)
		}
		waitUntil(t, 2*time.Second, 20*time.Millisecond, func() bool {
			qOff, err := env.QueryOffset(consName, name)
			return err == nil && qOff == targetOff
		}, fmt.Sprintf("QueryOffset to return stored offset %d", targetOff))
	}
}

func TestStream_NamedProducerDeduplicationAndQuerySequence(t *testing.T) {
	env := newStreamEnv(t)
	name := uniqueName("stream_dedup")
	if err := env.DeclareStream(name, stream.NewStreamOptions()); err != nil {
		t.Fatalf("DeclareStream: %v", err)
	}
	defer env.DeleteStream(name)

	prodName := uniqueName("dedup_prod")
	prod1, err := env.NewProducer(name, stream.NewProducerOptions().SetProducerName(prodName))
	if err != nil {
		t.Fatalf("NewProducer 1: %v", err)
	}

	m10 := stream_amqp.NewMessage([]byte("id-10"))
	m10.SetPublishingId(10)
	m11 := stream_amqp.NewMessage([]byte("id-11"))
	m11.SetPublishingId(11)
	publishStreamAndWaitConfirm(t, prod1, []message.StreamMessage{m10, m11})
	_ = prod1.Close()

	// QuerySequence MUST report the last published ID (11).
	seq, err := env.QuerySequence(prodName, name)
	if err != nil {
		t.Fatalf("QuerySequence: %v", err)
	}
	if seq != 11 {
		t.Fatalf("QuerySequence=%d, want 11", seq)
	}

	// Re-open producer with the SAME name and resend duplicate IDs 10, 11 plus new ID 12.
	prod2, err := env.NewProducer(name, stream.NewProducerOptions().SetProducerName(prodName))
	if err != nil {
		t.Fatalf("NewProducer 2: %v", err)
	}
	dup10 := stream_amqp.NewMessage([]byte("id-10-dup"))
	dup10.SetPublishingId(10)
	dup11 := stream_amqp.NewMessage([]byte("id-11-dup"))
	dup11.SetPublishingId(11)
	m12 := stream_amqp.NewMessage([]byte("id-12"))
	m12.SetPublishingId(12)
	publishStreamAndWaitConfirm(t, prod2, []message.StreamMessage{dup10, dup11, m12})
	_ = prod2.Close()

	seq2, err := env.QuerySequence(prodName, name)
	if err != nil || seq2 != 12 {
		t.Fatalf("QuerySequence after dedup=%d err=%v, want 12", seq2, err)
	}

	// Consume from First(): stream MUST contain exactly 3 deduplicated messages: id-10, id-11, id-12.
	var mu sync.Mutex
	var got []string
	got3 := make(chan struct{})
	cons, err := env.NewConsumer(name, func(_ stream.ConsumerContext, m *stream_amqp.Message) {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, string(m.GetData()))
		if len(got) == 3 {
			select {
			case <-got3:
			default:
				close(got3)
			}
		}
	}, stream.NewConsumerOptions().SetOffset(stream.OffsetSpecification{}.First()))
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}
	defer cons.Close()

	select {
	case <-got3:
	case <-time.After(5 * time.Second):
		mu.Lock()
		t.Fatalf("timed out waiting for deduplicated messages, got %v", got)
	}
	// Brief wait to catch any erroneous duplicates.
	time.Sleep(200 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if fmt.Sprint(got) != "[id-10 id-11 id-12]" {
		t.Fatalf("deduplication failed! got %v, want [id-10 id-11 id-12]", got)
	}
}

func TestStream_PublishV2FilterValueAndFilteredConsumer(t *testing.T) {
	env := newStreamEnv(t)
	name := uniqueName("stream_filter")
	if err := env.DeclareStream(name, stream.NewStreamOptions()); err != nil {
		t.Fatalf("DeclareStream: %v", err)
	}
	defer env.DeleteStream(name)

	prod, err := env.NewProducer(name, stream.NewProducerOptions().
		SetFilter(stream.NewProducerFilter(func(m message.StreamMessage) string {
			if props := m.GetApplicationProperties(); props != nil {
				if v, ok := props["region"].(string); ok {
					return v
				}
			}
			return ""
		})))
	if err != nil {
		t.Fatalf("NewProducer with filter: %v", err)
	}

	makeRegionMsg := func(region, body string) message.StreamMessage {
		m := stream_amqp.NewMessage([]byte(body))
		if region != "" {
			m.ApplicationProperties = map[string]any{"region": region}
		}
		return m
	}

	// Send region-us and region-eu in separate Publish v2 batches so server-side chunk filter values are distinct.
	// Note: rabbitmq-stream-go-client v1.10.0 has an upstream bug in sendWithFilter when FilterValue returns ""
	// (it omits the length addition and writes 4-byte int32(-1) instead of 2-byte int16(-1)), so unfiltered messages
	// are sent via a standard non-filtered producer.
	usBatch := []message.StreamMessage{
		makeRegionMsg("region-us", "us-1"),
		makeRegionMsg("region-us", "us-2"),
	}
	euBatch := []message.StreamMessage{
		makeRegionMsg("region-eu", "eu-1"),
		makeRegionMsg("region-eu", "eu-2"),
	}

	chConfirm := prod.NotifyPublishConfirmation()
	var confirmed atomic.Int32
	allConfirmed := make(chan struct{})
	go func() {
		for batch := range chConfirm {
			for _, c := range batch {
				if c.IsConfirmed() && confirmed.Add(1) == 4 {
					close(allConfirmed)
					return
				}
			}
		}
	}()

	if err := prod.BatchSend(usBatch); err != nil {
		t.Fatalf("BatchSend us: %v", err)
	}
	if err := prod.BatchSend(euBatch); err != nil {
		t.Fatalf("BatchSend eu: %v", err)
	}
	select {
	case <-allConfirmed:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for filtered publish confirms (%d/4)", confirmed.Load())
	}
	_ = prod.Close()

	// Publish an unfiltered message via a standard producer to verify MatchUnfiltered=false excludes it.
	plainProd, err := env.NewProducer(name, stream.NewProducerOptions())
	if err != nil {
		t.Fatalf("NewProducer plain: %v", err)
	}
	publishStreamAndWaitConfirm(t, plainProd, []message.StreamMessage{makeRegionMsg("", "plain-1")})
	_ = plainProd.Close()

	// Filtered consumer matching only "region-us" (MatchUnfiltered=false).
	var mu sync.Mutex
	var gotUS []string
	var postFilterSawEU atomic.Bool
	usDone := make(chan struct{})
	cons, err := env.NewConsumer(name, func(_ stream.ConsumerContext, m *stream_amqp.Message) {
		mu.Lock()
		defer mu.Unlock()
		gotUS = append(gotUS, string(m.GetData()))
		if len(gotUS) == 2 {
			select {
			case <-usDone:
			default:
				close(usDone)
			}
		}
	}, stream.NewConsumerOptions().
		SetOffset(stream.OffsetSpecification{}.First()).
		SetFilter(stream.NewConsumerFilter([]string{"region-us"}, false, func(m *stream_amqp.Message) bool {
			if m.ApplicationProperties != nil && m.ApplicationProperties["region"] == "region-eu" {
				postFilterSawEU.Store(true)
			}
			return m.ApplicationProperties != nil && m.ApplicationProperties["region"] == "region-us"
		})))
	if err != nil {
		t.Fatalf("NewConsumer with filter: %v", err)
	}
	defer cons.Close()

	select {
	case <-usDone:
	case <-time.After(5 * time.Second):
		mu.Lock()
		t.Fatalf("timed out waiting for region-us filtered messages, got %v", gotUS)
	}
	time.Sleep(200 * time.Millisecond)
	mu.Lock()
	gotCopy := append([]string(nil), gotUS...)
	mu.Unlock()
	if fmt.Sprint(gotCopy) != "[us-1 us-2]" {
		t.Fatalf("filtered consumer received unexpected messages: %v, want [us-1 us-2]", gotCopy)
	}
}

func TestStream_StatsDeleteAndNonExistentError(t *testing.T) {
	env := newStreamEnv(t)
	name := uniqueName("stream_stats")
	if err := env.DeclareStream(name, stream.NewStreamOptions()); err != nil {
		t.Fatalf("DeclareStream: %v", err)
	}

	exists, err := env.StreamExists(name)
	if err != nil || !exists {
		t.Fatalf("StreamExists before delete: exists=%v err=%v", exists, err)
	}

	prod, err := env.NewProducer(name, stream.NewProducerOptions())
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	msgs := make([]message.StreamMessage, 4)
	for i := 0; i < 4; i++ {
		msgs[i] = stream_amqp.NewMessage([]byte(fmt.Sprintf("st-%d", i)))
	}
	publishStreamAndWaitConfirm(t, prod, msgs)
	_ = prod.Close()

	stats, err := env.StreamStats(name)
	if err != nil {
		t.Fatalf("StreamStats: %v", err)
	}
	firstOff, err := stats.FirstOffset()
	if err != nil {
		t.Fatalf("stats.FirstOffset(): %v", err)
	}
	committedOff, err := stats.CommittedChunkId()
	if err != nil {
		t.Fatalf("stats.CommittedChunkId(): %v", err)
	}
	if firstOff != 0 || committedOff < 3 {
		t.Fatalf("StreamStats offsets unexpected: first=%d committed=%d (want first=0, committed>=3)", firstOff, committedOff)
	}

	if err := env.DeleteStream(name); err != nil {
		t.Fatalf("DeleteStream: %v", err)
	}
	existsAfter, err := env.StreamExists(name)
	if err != nil || existsAfter {
		t.Fatalf("StreamExists after delete: exists=%v err=%v", existsAfter, err)
	}

	// Non-existent stream operations must return errors.
	missing := uniqueName("stream_missing")
	if _, err := env.StreamStats(missing); err == nil {
		t.Fatalf("expected StreamStats error on non-existent stream %q, got nil", missing)
	}
	if err := env.DeleteStream(missing); err == nil {
		t.Fatalf("expected DeleteStream error on non-existent stream %q, got nil", missing)
	}
}
