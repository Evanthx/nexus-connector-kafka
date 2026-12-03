package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/generated/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/nexussend"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-kafka/setup"
	"github.com/temporalio/nexus-connector-kafka/test/testenv"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.temporal.io/sdk/client"
)

// fakeStarter records each start. fail, if set, decides an attempt's error.
type fakeStarter struct {
	mu       sync.Mutex
	started  []kafkaapi.Record   // every record started, in start order
	batches  [][]kafkaapi.Record // each start's records
	ids      []string            // each start's operation ID
	attempts map[string]int
	fail     func(input kafkaapi.ReceiveInput, attempt int) error
	notify   chan struct{}
}

func newFakeStarter() *fakeStarter {
	return &fakeStarter{attempts: map[string]int{}, notify: make(chan struct{}, 1000)}
}

func (f *fakeStarter) Send(_ context.Context, op nexussend.Operation) error {
	id, input := op.ID, op.Input.(kafkaapi.ReceiveInput)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attempts[id]++
	if f.fail != nil {
		if err := f.fail(input, f.attempts[id]); err != nil {
			return err
		}
	}
	f.started = append(f.started, input.Records...)
	f.batches = append(f.batches, input.Records)
	f.ids = append(f.ids, id)
	f.notify <- struct{}{}
	return nil
}

func (f *fakeStarter) values() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.started))
	for i, r := range f.started {
		out[i] = string(r.Value)
	}
	return out
}

// waitFor waits until operations have started for n records.
func (f *fakeStarter) waitFor(t *testing.T, n int) {
	t.Helper()
	deadline := time.After(30 * time.Second)
	for {
		f.mu.Lock()
		got := len(f.started)
		f.mu.Unlock()
		if got >= n {
			return
		}
		select {
		case <-f.notify:
		case <-deadline:
			t.Fatalf("started %d of %d operations: %v", got, n, f.values())
		}
	}
}

func produce(t *testing.T, cfg kafka.Config, partition int32, values ...string) {
	t.Helper()
	produceTo(t, cfg, testenv.Topic, partition, values...)
}

func produceTo(t *testing.T, cfg kafka.Config, topic string, partition int32, values ...string) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	require.NoError(t, err)
	defer cl.Close()
	for _, v := range values {
		require.NoError(t, cl.ProduceSync(context.Background(), &kgo.Record{Topic: topic, Partition: partition, Value: []byte(v)}).FirstErr())
	}
}

// deadLetters reads the dead-letter topic until it has n records.
func deadLetters(t *testing.T, cfg kafka.Config, n int) []*kgo.Record {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.ConsumeTopics(testenv.DeadLetterTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	require.NoError(t, err)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	var out []*kgo.Record
	for ctx.Err() == nil {
		out = append(out, cl.PollFetches(ctx).Records()...)
		if len(out) >= n {
			break
		}
	}
	return out
}

// running is an Inbound Connector running in the background.
type running struct {
	stop func()
	done chan error
}

// startInbound starts an Inbound Connector for group with starter, retrying as the real one does,
// and stops it when the test ends. options, if any, change the Inbound Connector before it starts.
func startInbound(t *testing.T, cfg kafka.Config, group string, starter nexussend.Sender, maxInputBytes int, options ...func(*reader)) running {
	t.Helper()
	member, err := kafka.NewGroupMember(cfg, testenv.Topic, group, kafka.StartFromOldest)
	require.NoError(t, err)
	writer, err := kafka.NewWriter(cfg)
	require.NoError(t, err)
	rd := &reader{
		member:          member,
		sender:          nexussend.NewRetrying(starter, func(int) time.Duration { return 10 * time.Millisecond }, slog.Default()),
		deadLetters:     writer,
		identify:        member.Identity,
		topic:           testenv.Topic,
		group:           group,
		deadLetterTopic: testenv.DeadLetterTopic,
		batchSize:       10,
		timeLimit:       0,
		maxInputBytes:   maxInputBytes,
		logger:          slog.Default(),
		retryDelay:      func(int) time.Duration { return 10 * time.Millisecond },
	}
	for _, option := range options {
		option(rd)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := running{done: make(chan error, 1)}
	go func() { r.done <- rd.run(ctx) }()
	var once sync.Once
	r.stop = func() {
		once.Do(func() {
			cancel()
			require.NoError(t, <-r.done)
			member.Close()
			writer.Close()
		})
	}
	t.Cleanup(r.stop)
	return r
}

const bigEnough = 2 * 1024 * 1024

// source is the Inbound Connector's source key for group, as main works it out.
func source(t *testing.T, cfg kafka.Config, group string) string {
	t.Helper()
	id, err := kafka.Identify(context.Background(), cfg, testenv.Topic)
	require.NoError(t, err)
	return sourceKey(id, testenv.Topic, group)
}

// opID is the operation ID for group "g" and the records of partition from first to last.
func opID(t *testing.T, cfg kafka.Config, partition, first, last int64) string {
	t.Helper()
	return operationID(source(t, cfg, "g"), []kafkaapi.Record{{Partition: partition, Offset: first}, {Partition: partition, Offset: last}})
}

// Each partition's part of a batch is one operation, named by its offsets, and within a partition
// messages start in order.
func TestInbound_DeliversEachPartitionInOrder(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "a0", "a1", "a2", "a3")
	produce(t, cfg, 1, "b0", "b1")
	starter := newFakeStarter()
	startInbound(t, cfg, "g", starter, bigEnough)
	starter.waitFor(t, 6)

	var a, b []string
	for _, v := range starter.values() {
		if strings.HasPrefix(v, "a") {
			a = append(a, v)
		} else {
			b = append(b, v)
		}
	}
	require.Equal(t, []string{"a0", "a1", "a2", "a3"}, a)
	require.Equal(t, []string{"b0", "b1"}, b)
	starter.mu.Lock()
	defer starter.mu.Unlock()
	require.Contains(t, starter.ids, opID(t, cfg, 0, 0, 3))
	require.Contains(t, starter.ids, opID(t, cfg, 1, 0, 1))
	for i, batch := range starter.batches {
		require.Equal(t, operationID(source(t, cfg, "g"), batch), starter.ids[i])
		for _, rec := range batch {
			require.Equal(t, batch[0].Partition, rec.Partition, "a batch holds one partition")
		}
	}
}

// A partition's records are split into as few operations as fit the input size limit.
func TestInbound_SplitsBatchesToFitTheInputLimit(t *testing.T) {
	cfg := testenv.Kafka(t)
	value := strings.Repeat("x", 300)
	produce(t, cfg, 0, value, value, value, value, value)
	// Room for two records; timestamps vary in length by a few bytes, far less than half a record.
	recSize := kafka.EncodedSize(kafkaapi.Record{Topic: "events", Timestamp: "2026-10-23T00:00:00.123456789Z", Value: []byte(value)})
	starter := newFakeStarter()
	startInbound(t, cfg, "g", starter, inputOverhead+2*recSize+recSize/2)
	starter.waitFor(t, 5)

	starter.mu.Lock()
	defer starter.mu.Unlock()
	var offsets []int64
	for _, batch := range starter.batches {
		require.LessOrEqual(t, len(batch), 2)
		for _, rec := range batch {
			offsets = append(offsets, rec.Offset)
		}
	}
	require.Equal(t, []int64{0, 1, 2, 3, 4}, offsets)
	require.Contains(t, starter.ids, opID(t, cfg, 0, 0, 1))
}

// A delivered batch is committed: an Inbound Connector started later for the group delivers only
// new messages.
func TestInbound_RestartDoesNotRedeliver(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "m0", "m1")
	first := newFakeStarter()
	r := startInbound(t, cfg, "g", first, bigEnough)
	first.waitFor(t, 2)
	r.stop()

	produce(t, cfg, 0, "m2")
	second := newFakeStarter()
	startInbound(t, cfg, "g", second, bigEnough)
	second.waitFor(t, 1)
	// Anything redelivered would arrive with m2.
	require.Never(t, func() bool { return len(second.values()) > 1 }, time.Second, 50*time.Millisecond)
	require.Equal(t, []string{"m2"}, second.values())
}

// An Inbound Connector stopped mid-batch commits nothing, so the next one delivers the whole batch
// again. If the batch is the same, so is its operation ID: the operation already started matches.
func TestInbound_UncommittedBatchIsDeliveredAgainWithTheSameID(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "m0", "m1", "m2")
	stuck := newFakeStarter()
	stuck.fail = func(kafkaapi.ReceiveInput, int) error { return errors.New("unavailable") }
	r := startInbound(t, cfg, "g", stuck, bigEnough)
	id := opID(t, cfg, 0, 0, 2)
	require.Eventually(t, func() bool {
		stuck.mu.Lock()
		defer stuck.mu.Unlock()
		return stuck.attempts[id] > 0
	}, 30*time.Second, 10*time.Millisecond)
	r.stop()

	again := newFakeStarter()
	startInbound(t, cfg, "g", again, bigEnough)
	again.waitFor(t, 3)
	require.Equal(t, []string{"m0", "m1", "m2"}, again.values())
	require.Equal(t, []string{opID(t, cfg, 0, 0, 2)}, again.ids)
}

// The duplicate the README warns about: a batch delivered again can end at a different offset,
// so it gets a different operation ID and its messages start a second operation.
func TestInbound_RedeliveredBatchWithMoreMessagesIsANewOperation(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "m0", "m1")
	produce(t, cfg, 1, "other")
	// Partition 0's operation starts; partition 1's never does, so the batch isn't committed.
	stuck := newFakeStarter()
	stuck.fail = func(input kafkaapi.ReceiveInput, _ int) error {
		if input.Records[0].Partition == 1 {
			return errors.New("unavailable")
		}
		return nil
	}
	r := startInbound(t, cfg, "g", stuck, bigEnough)
	stuck.waitFor(t, 2)
	r.stop()
	require.Equal(t, []string{opID(t, cfg, 0, 0, 1)}, stuck.ids)

	produce(t, cfg, 0, "m2")
	again := newFakeStarter()
	startInbound(t, cfg, "g", again, bigEnough)
	again.waitFor(t, 4)
	require.Contains(t, again.ids, opID(t, cfg, 0, 0, 2))
	require.Subset(t, again.values(), []string{"m0", "m1"}, "m0 and m1 are delivered a second time")
}

// A batch that can't be delivered doesn't hold up a rebalance: when another Inbound Connector joins
// the group, the stuck one gives up its batch without committing it, so the partitions it hands
// over are delivered by the newcomer and the ones it keeps are delivered again, not skipped.
func TestInbound_StuckBatchDoesNotBlockARebalance(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "a0", "a1")
	produce(t, cfg, 1, "b0", "b1")
	produce(t, cfg, 2, "c0", "c1")
	var down atomic.Bool
	down.Store(true)
	stuck := newFakeStarter()
	stuck.fail = func(kafkaapi.ReceiveInput, int) error {
		if down.Load() {
			return errors.New("unavailable")
		}
		return nil
	}
	startInbound(t, cfg, "g", stuck, bigEnough)
	require.Eventually(t, func() bool {
		stuck.mu.Lock()
		defer stuck.mu.Unlock()
		return len(stuck.attempts) > 0
	}, 30*time.Second, 10*time.Millisecond, "the first Inbound Connector has a batch")

	newcomer := newFakeStarter()
	startInbound(t, cfg, "g", newcomer, bigEnough)
	// Kafka's default rebalance timeout is a minute; a blocked rebalance would take that long.
	newcomer.waitFor(t, 2)

	down.Store(false)
	require.Eventually(t, func() bool {
		got := append(stuck.values(), newcomer.values()...)
		for _, v := range []string{"a0", "a1", "b0", "b1", "c0", "c1"} {
			if !slices.Contains(got, v) {
				return false
			}
		}
		return true
	}, 30*time.Second, 50*time.Millisecond, "every message is delivered by one Inbound Connector or the other")
}

// Errors other than an undeliverable message are retried until the start succeeds.
func TestInbound_RetriesUntilStarted(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "m0")
	starter := newFakeStarter()
	starter.fail = func(_ kafkaapi.ReceiveInput, attempt int) error {
		if attempt < 3 {
			return errors.New("unavailable")
		}
		return nil
	}
	startInbound(t, cfg, "g", starter, bigEnough)
	starter.waitFor(t, 1)
	require.Equal(t, 3, starter.attempts[opID(t, cfg, 0, 0, 0)])
}

// Messages the server refuses go to the dead-letter topic, with headers saying where each came
// from and why, and the stream carries on and commits past them.
func TestInbound_UndeliverableGoesToTheDeadLetterTopic(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "bad0", "bad1")
	produce(t, cfg, 1, "good")
	starter := newFakeStarter()
	starter.fail = func(input kafkaapi.ReceiveInput, _ int) error {
		if input.Records[0].Partition == 0 {
			return fmt.Errorf("%w: input exceeds size limit", nexussend.ErrTooLarge)
		}
		return nil
	}
	r := startInbound(t, cfg, "g", starter, bigEnough)
	starter.waitFor(t, 1)
	require.Equal(t, []string{"good"}, starter.values())

	dls := deadLetters(t, cfg, 2)
	require.Len(t, dls, 2)
	starter.mu.Lock()
	require.Equal(t, 1, starter.attempts[opID(t, cfg, 0, 0, 1)], "an undeliverable batch isn't retried")
	starter.mu.Unlock()
	for i, dl := range dls {
		require.Equal(t, fmt.Sprintf("bad%d", i), string(dl.Value))
		headers := map[string]string{}
		for _, h := range dl.Headers {
			headers[h.Key] = string(h.Value)
		}
		require.Equal(t, fmt.Sprintf("%s/0/%d", testenv.Topic, i), headers[kafka.DeadLetterSourceHeader])
		require.Equal(t, "g", headers[kafka.DeadLetterGroupHeader])
		require.Contains(t, headers[kafka.DeadLetterReasonHeader], "input exceeds size limit")
	}

	r.stop()
	produce(t, cfg, 0, "after")
	next := newFakeStarter()
	startInbound(t, cfg, "g", next, bigEnough)
	next.waitFor(t, 1)
	require.Equal(t, []string{"after"}, next.values(), "the dead-lettered messages were committed past")
}

// Messages the server refuses as too large together are split until each part is accepted, so
// none of them goes to the dead-letter topic.
func TestInbound_RefusedPartIsSplit(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "m0", "m1", "m2", "m3")
	starter := newFakeStarter()
	starter.fail = func(input kafkaapi.ReceiveInput, _ int) error {
		if len(input.Records) > 1 {
			return fmt.Errorf("%w: input exceeds size limit", nexussend.ErrTooLarge)
		}
		return nil
	}
	startInbound(t, cfg, "g", starter, bigEnough)
	starter.waitFor(t, 4)
	require.Equal(t, []string{"m0", "m1", "m2", "m3"}, starter.values(), "delivered in order")
	require.Equal(t, []string{opID(t, cfg, 0, 0, 0), opID(t, cfg, 0, 1, 1), opID(t, cfg, 0, 2, 2), opID(t, cfg, 0, 3, 3)}, starter.ids)
}

// The topic's identity is asked for every batch, so a topic deleted and created again while the
// Inbound Connector runs gets operation IDs of its own.
func TestInbound_IdentityIsCheckedForEveryBatch(t *testing.T) {
	cfg := testenv.Kafka(t)
	var current atomic.Value
	current.Store(kafka.TopicIdentity{Cluster: "c", TopicID: "first"})
	starter := newFakeStarter()
	startInbound(t, cfg, "g", starter, bigEnough, func(rd *reader) {
		rd.identify = func(context.Context) (kafka.TopicIdentity, error) { return current.Load().(kafka.TopicIdentity), nil }
	})

	produce(t, cfg, 0, "m0")
	starter.waitFor(t, 1)
	second := kafka.TopicIdentity{Cluster: "c", TopicID: "second"}
	current.Store(second)
	produce(t, cfg, 0, "m1")
	starter.waitFor(t, 2)

	starter.mu.Lock()
	defer starter.mu.Unlock()
	require.Equal(t, operationID(sourceKey(second, testenv.Topic, "g"), starter.batches[1]), starter.ids[1])
}

// With deleteDeadLetters, a message that can't be delivered is deleted: nothing is written, and
// the stream commits past it.
func TestInbound_DeleteDeadLetters(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "bad", "good")
	starter := newFakeStarter()
	starter.fail = func(input kafkaapi.ReceiveInput, _ int) error {
		if string(input.Records[0].Value) == "bad" {
			return fmt.Errorf("%w: input exceeds size limit", nexussend.ErrTooLarge)
		}
		return nil
	}
	r := startInbound(t, cfg, "g", starter, bigEnough, func(rd *reader) {
		rd.deleteDeadLetters = true
		rd.deadLetters = failingWriter{t}
	})
	starter.waitFor(t, 1)
	require.Equal(t, []string{"good"}, starter.values())
	require.Empty(t, deadLetters(t, cfg, 1), "nothing reaches the dead-letter topic")

	r.stop()
	produce(t, cfg, 0, "after")
	next := newFakeStarter()
	startInbound(t, cfg, "g", next, bigEnough)
	next.waitFor(t, 1)
	require.Equal(t, []string{"after"}, next.values(), "the deleted message was committed past")
}

// failingWriter fails the test if anything is written to the dead-letter topic.
type failingWriter struct{ t *testing.T }

func (w failingWriter) Write(context.Context, ...*kgo.Record) error {
	w.t.Error("wrote to the dead-letter topic")
	return nil
}

// A message too large to be an operation's input goes to the dead-letter topic without a start,
// and no operation spans it: the messages on either side of it start separate operations.
func TestInbound_OversizedMessageGoesToTheDeadLetterTopic(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "small0", strings.Repeat("x", 500), "small1")
	starter := newFakeStarter()
	startInbound(t, cfg, "g", starter, 400)
	starter.waitFor(t, 2)
	require.Equal(t, []string{"small0", "small1"}, starter.values())
	require.Equal(t, []string{opID(t, cfg, 0, 0, 0), opID(t, cfg, 0, 2, 2)}, starter.ids)

	dls := deadLetters(t, cfg, 1)
	require.Len(t, dls, 1)
	require.Len(t, dls[0].Value, 500)
}

func TestOperationID(t *testing.T) {
	recs := []kafkaapi.Record{{Partition: 2, Offset: 41}, {Partition: 2, Offset: 45}}
	require.Equal(t, "kafka-src-2-41-45", operationID("src", recs))
	require.Equal(t, "kafka-src-2-41-41", operationID("src", recs[:1]))
}

// The source key is stable, and differs for every part of the source, including names that
// would run together if joined with the ID's separator.
func TestSourceKey(t *testing.T) {
	id := kafka.TopicIdentity{Cluster: "cluster", TopicID: "topic-id"}
	key := sourceKey(id, "orders", "billing")
	require.Len(t, key, 32)
	require.Equal(t, key, sourceKey(id, "orders", "billing"))
	// Topic "a-b" with group "c", and topic "a" with group "b-c", both join to "a-b-c".
	require.NotEqual(t, sourceKey(id, "a-b", "c"), sourceKey(id, "a", "b-c"))
	require.NotEqual(t, key, sourceKey(id, "orders", "shipping"))
	require.NotEqual(t, key, sourceKey(id, "orders2", "billing"))
	require.NotEqual(t, key, sourceKey(kafka.TopicIdentity{Cluster: "other", TopicID: "topic-id"}, "orders", "billing"))
	require.NotEqual(t, key, sourceKey(kafka.TopicIdentity{Cluster: "cluster", TopicID: "recreated"}, "orders", "billing"))
}

// The Inbound Connector finds the topic's identity in Kafka.
func TestIdentify(t *testing.T) {
	cfg := testenv.Kafka(t)
	id, err := kafka.Identify(context.Background(), cfg, testenv.Topic)
	require.NoError(t, err)
	require.NotEmpty(t, id.Cluster)
	require.NotEmpty(t, id.TopicID)
}

// inboundEnv is a valid Inbound Connector environment, with one route, with vars added; an empty
// value unsets a variable.
func inboundEnv(vars settings.Map) settings.Map {
	env := settings.Map{
		"KAFKA_BROKERS": "localhost:9092",
		"INBOUND_CONFIG": `{"routes": [{"topic": "events", "endpoint": "ep", "group": "events-reader", ` +
			`"service": "KafkaMessageReceiver", "operation": "receive", "deadLetterTopic": "events-dlq"}]}`,
	}
	for k, v := range vars {
		if v == "" {
			delete(env, k)
		} else {
			env[k] = v
		}
	}
	return env
}

func TestConfigFrom(t *testing.T) {
	cfg, err := configFrom(inboundEnv(nil))
	require.NoError(t, err)
	require.Len(t, cfg.routes, 1)
	r := cfg.routes[0]
	require.Equal(t, "events", r.Topic)
	require.Equal(t, "events-reader", r.Group)
	require.Equal(t, "ep", r.Endpoint)
	require.Equal(t, "events-dlq", r.DeadLetterTopic)
	require.Equal(t, 100, r.BatchSize)
	require.Equal(t, 24*time.Hour, r.OperationTimeout)
	require.Equal(t, kafkaapi.KafkaMessageReceiver.ServiceName, r.Service)
	require.Equal(t, kafkaapi.KafkaMessageReceiver.Receive.Name(), r.Operation)
	require.Equal(t, setup.DefaultMaxInputBytes, r.MaxInputBytes)
	require.Equal(t, "INBOUND_CONFIG", cfg.source)
	require.Equal(t, 5*time.Minute, cfg.statusInterval)

	_, err = configFrom(inboundEnv(settings.Map{"INBOUND_CONFIG": `{"routes": [{"topic": "events"}]}`}))
	require.ErrorContains(t, err, "routes[0] (events): set endpoint")

	_, err = configFrom(inboundEnv(settings.Map{"INBOUND_CONFIG": ""}))
	require.EqualError(t, err, "set INBOUND_CONFIG to the routes, as JSON, or INBOUND_CONFIG_FILE to a file holding them")
}

// The startup report shows every route's settings, marks where each came from, never shows the
// password, and says what each route will do.
func TestReport(t *testing.T) {
	env := inboundEnv(settings.Map{
		"KAFKA_USERNAME": "connector", "KAFKA_PASSWORD": "secret-password",
		"INBOUND_CONFIG": `{"defaults": {"batchSize": 10, "service": "KafkaMessageReceiver", "operation": "receive"}, "routes": [
			{"topic": "events", "endpoint": "ep", "group": "eg", "deadLetterTopic": "events-dlq"},
			{"topic": "orders", "endpoint": "op", "group": "og", "deleteDeadLetters": true, "batchSize": 1}]}`,
	})
	cfg, err := configFrom(env)
	require.NoError(t, err)
	report := cfg.report(env, client.Options{Namespace: "connectors", HostPort: "localhost:7233"})
	require.NotContains(t, report, "secret-password")
	require.Contains(t, report, "KAFKA_PASSWORD is set")
	require.Regexp(t, `routes +INBOUND_CONFIG\n`, report)
	require.Contains(t, report, "Route 0: events")
	require.Contains(t, report, "Route 1: orders")
	require.Regexp(t, `batchSize +10 \(from defaults\)`, report)
	require.Regexp(t, `batchSize +1\n`, report)
	require.Regexp(t, `startFrom +oldest \(default\)`, report)
	require.Regexp(t, `group +eg\n`, report)
	require.Regexp(t, `group +og\n`, report)
	require.Regexp(t, `service +KafkaMessageReceiver \(from defaults\)`, report)
	require.Regexp(t, `operation +receive \(from defaults\)`, report)
	require.Contains(t, report, `Topic "events": Send messages that can't be delivered to the topic "events-dlq".`)
	require.Contains(t, report, `Topic "orders": Delete messages that can't be delivered`)
	require.Contains(t, report, `Topic "events": After a crash or a rebalance, a message can be delivered twice`)
	require.Contains(t, report, "INBOUND_STATUS_INTERVAL")
	require.Contains(t, report, "KAFKA_CLIENT_LOG_LEVEL")
}

// With nothing delivered for statusInterval, the Inbound Connector says it is waiting and which
// partitions it has, or that it has none, so a quiet topic can be told from a stall.
func TestReportStatus(t *testing.T) {
	for _, tc := range []struct {
		name  string
		parts []int32
		want  string
	}{
		{"with partitions", []int32{0, 2}, `msg="Waiting for messages" topic=events partitions="[0 2]"`},
		{"without partitions", nil, "the consumer group has given this Inbound Connector no partitions"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf syncBuffer
			r := &reader{
				topic: "events", group: "g", statusInterval: 20 * time.Millisecond,
				partitions: func() []int32 { return tc.parts },
				logger:     slog.New(slog.NewTextHandler(&buf, nil)).With("topic", "events"),
			}
			r.lastDelivered.Store(time.Now().Add(-time.Hour).UnixNano())
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			go r.reportStatus(ctx)
			require.Eventually(t, func() bool { return strings.Contains(buf.String(), tc.want) }, 2*time.Second, 10*time.Millisecond, buf.String())
			require.Contains(t, buf.String(), "lastDelivered=")
		})
	}
}

// No status line while batches are being delivered.
func TestReportStatus_QuietWhileDelivering(t *testing.T) {
	var buf syncBuffer
	r := &reader{statusInterval: 50 * time.Millisecond, partitions: func() []int32 { return []int32{0} }, logger: slog.New(slog.NewTextHandler(&buf, nil))}
	r.lastDelivered.Store(time.Now().UnixNano())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.reportStatus(ctx)
	delivering := time.NewTicker(5 * time.Millisecond)
	defer delivering.Stop()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-delivering.C:
				r.lastDelivered.Store(time.Now().UnixNano())
			}
		}
	}()
	require.Never(t, func() bool { return buf.String() != "" }, 300*time.Millisecond, 10*time.Millisecond)
}

// syncBuffer is a strings.Builder safe to write from another goroutine.
type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// In ordered mode, an operation that failed was delivered: it isn't started again, nothing goes to
// the dead-letter topic, and the partition carries on past it.
func TestInbound_FailedOperationIsCommittedNotDeadLettered(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "bad0", "bad1")
	produce(t, cfg, 1, "good")
	starter := newFakeStarter()
	starter.fail = func(input kafkaapi.ReceiveInput, _ int) error {
		if input.Records[0].Partition == 0 {
			return fmt.Errorf("%w: bad message (type: Transient, retryable: true)", nexussend.ErrFailed)
		}
		return nil
	}
	r := startInbound(t, cfg, "g", starter, bigEnough, func(rd *reader) { rd.deadLetters = failingWriter{t} })
	starter.waitFor(t, 1)
	require.Eventually(t, func() bool {
		starter.mu.Lock()
		defer starter.mu.Unlock()
		return starter.attempts[opID(t, cfg, 0, 0, 1)] == 1
	}, 10*time.Second, 50*time.Millisecond)
	require.Empty(t, deadLetters(t, cfg, 1), "nothing reaches the dead-letter topic")
	starter.mu.Lock()
	require.Equal(t, 1, starter.attempts[opID(t, cfg, 0, 0, 1)], "a failure isn't started again, even a retryable one")
	starter.mu.Unlock()

	r.stop()
	produce(t, cfg, 0, "after")
	next := newFakeStarter()
	startInbound(t, cfg, "g", next, bigEnough)
	next.waitFor(t, 1)
	require.Equal(t, []string{"after"}, next.values(), "the failed operation's messages were committed past")
}

// While a batch is being delivered, such as ordered mode waiting for a long operation, the status
// line says so instead of "Waiting for messages".
func TestReportStatus_StillDelivering(t *testing.T) {
	var buf syncBuffer
	r := &reader{topic: "events", statusInterval: 20 * time.Millisecond, partitions: func() []int32 { return []int32{0} }, logger: slog.New(slog.NewTextHandler(&buf, nil))}
	r.lastDelivered.Store(time.Now().Add(-time.Hour).UnixNano())
	r.batchStarted.Store(time.Now().Add(-time.Minute).UnixNano())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.reportStatus(ctx)
	require.Eventually(t, func() bool { return strings.Contains(buf.String(), "Still delivering a batch") }, 2*time.Second, 10*time.Millisecond)
	require.NotContains(t, buf.String(), "Waiting for messages")
}

// newRouteReader joins group for topic and returns a reader that sends through sender, not yet
// running.
func newRouteReader(t *testing.T, cfg kafka.Config, topic, group string, sender nexussend.Sender) *reader {
	t.Helper()
	member, err := kafka.NewGroupMember(cfg, topic, group, kafka.StartFromOldest)
	require.NoError(t, err)
	return &reader{
		member:            member,
		sender:            nexussend.NewRetrying(sender, func(int) time.Duration { return 10 * time.Millisecond }, slog.Default()),
		identify:          member.Identity,
		topic:             topic,
		group:             group,
		deleteDeadLetters: true,
		batchSize:         10,
		maxInputBytes:     bigEnough,
		logger:            slog.Default().With("topic", topic),
		retryDelay:        func(int) time.Duration { return 10 * time.Millisecond },
		partitions:        member.Partitions,
	}
}

// groupMembers is how many members group has in Kafka.
func groupMembers(t *testing.T, cfg kafka.Config, group string) int {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...))
	require.NoError(t, err)
	defer cl.Close()
	groups, err := kadm.NewClient(cl).DescribeGroups(context.Background(), group)
	require.NoError(t, err)
	return len(groups[group].Members)
}

// When one route fails, every route stops: runReaders returns that route's error, and every member,
// the healthy route's too, has left its group, so the partitions go to other Inbound Connectors.
func TestRunReaders_OneRouteFailingStopsEveryRoute(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "c0")
	starter := newFakeStarter()
	customers := newRouteReader(t, cfg, testenv.Topic, "customers-group", starter)
	orders := newRouteReader(t, cfg, testenv.OrdersTopic, "orders-group", starter)

	done := make(chan error, 1)
	go func() { done <- runReaders(context.Background(), []*reader{customers, orders}) }()
	starter.waitFor(t, 1)
	require.Eventually(t, func() bool { return groupMembers(t, cfg, "orders-group") == 1 }, 20*time.Second, 50*time.Millisecond)

	customers.member.Close() // its next read fails: the Kafka client is closed
	select {
	case err := <-done:
		require.ErrorContains(t, err, `streaming the topic "customers" stopped`)
	case <-time.After(30 * time.Second):
		t.Fatal("runReaders didn't stop when a route failed")
	}
	require.Zero(t, groupMembers(t, cfg, "orders-group"), "the healthy route left its group")
}

// A route whose endpoint doesn't exist retries forever, and the other route still delivers.
func TestRunReaders_RoutesAreIsolated(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "c0")
	produceTo(t, cfg, testenv.OrdersTopic, 1, "o0")
	stuck := nexussend.SenderFunc(func(context.Context, nexussend.Operation) error {
		return errors.New("endpoint not found")
	})
	starter := newFakeStarter()
	customers := newRouteReader(t, cfg, testenv.Topic, "customers-group", stuck)
	orders := newRouteReader(t, cfg, testenv.OrdersTopic, "orders-group", starter)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runReaders(ctx, []*reader{customers, orders}) }()
	starter.waitFor(t, 1)
	require.Equal(t, []string{"o0"}, starter.values())
	cancel()
	require.NoError(t, <-done, "stopping isn't an error")
}
