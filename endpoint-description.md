# Kafka Connector

Writes to the Kafka topics this Outbound Connector allows. The `KafkaService` service has one
operation:

- `write` writes one message to the topic it names and returns its partition and offset. The
  message gets a `dedupe-id` header that stays the same if the write is retried.

A write fails at once with an `ApplicationError` of type `Rejected` if Kafka refused the message
for good, such as one over the broker's size limit, or the topic isn't one this Outbound Connector
writes to. Nothing was written. Other failures are retried until the caller's Nexus operation
times out, so give the call a timeout.
