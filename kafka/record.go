package kafka

import (
	"time"

	"github.com/temporalio/nexus-connector-kafka/generated/kafkaapi"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Record is a message read from Kafka, with where it was read from. The Inbound Connector sends
// only its value; the rest names the operation and its dead letter.
type Record struct {
	Topic     string
	Partition int64
	// Offset, together with Topic and Partition, identifies the message.
	Offset int64
	// Timestamp is when the message was written, in RFC 3339 format.
	Timestamp string
	// Key is nil if the message has none.
	Key []byte
	// Value is empty, never nil, for a tombstone.
	Value []byte
	// Tombstone is true if the message has no value at all (null in Kafka), as when it deletes its
	// key from a compacted topic. An empty value is not a tombstone.
	Tombstone bool
	Headers   []kafkaapi.Header
}

// toRecord converts a record read from Kafka to a Record. A null value is a tombstone, which is
// marked apart from an empty value.
func toRecord(r *kgo.Record) Record {
	value := r.Value
	if value == nil {
		value = []byte{}
	}
	rec := Record{
		Topic:     r.Topic,
		Partition: int64(r.Partition),
		Offset:    r.Offset,
		Timestamp: r.Timestamp.UTC().Format(time.RFC3339Nano),
		Key:       r.Key,
		Value:     value,
		Tombstone: r.Value == nil,
	}
	for _, h := range r.Headers {
		rec.Headers = append(rec.Headers, kafkaapi.Header{Key: h.Key, Value: h.Value})
	}
	return rec
}

// ToKafkaRecord is a Kafka record for topic with key, value and headers, with extra headers after
// those.
func ToKafkaRecord(topic string, key, value []byte, headers []kafkaapi.Header, extra ...kgo.RecordHeader) *kgo.Record {
	r := &kgo.Record{Topic: topic, Key: key, Value: value}
	for _, h := range headers {
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: h.Key, Value: h.Value})
	}
	r.Headers = append(r.Headers, extra...)
	return r
}
