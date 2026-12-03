package main

import (
	"errors"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/temporalio/nexus-connector-kafka/kafka"
	"go.temporal.io/sdk/temporal"
)

// ErrorTypeRejected is the type of the ApplicationError a caller gets when Kafka refused the
// message for a reason retrying can't fix, for example a message larger than the broker allows, or
// the write named a topic the Outbound Connector doesn't write to. Nothing was written. It is final:
// the caller's server doesn't retry the write. Callers find it with errors.As. A write that failed
// with an error retrying could fix is retried instead, until the caller's Nexus operation times
// out.
const ErrorTypeRejected = "Rejected"

// handlerError turns an error from writing into what the write operation returns: a write to a
// topic not allowed, or a rejected message, is Rejected, a non-retryable handler error carrying
// Kafka's message; anything else is a retryable UNAVAILABLE handler error, so the caller's server
// retries the write.
func handlerError(err error) error {
	var notAllowed *topicNotAllowed
	if errors.As(err, &notAllowed) || errors.Is(err, kafka.ErrRejected) {
		return &nexus.HandlerError{
			Type:          nexus.HandlerErrorTypeInternal,
			Message:       err.Error(),
			Cause:         temporal.NewNonRetryableApplicationError(err.Error(), ErrorTypeRejected, nil),
			RetryBehavior: nexus.HandlerErrorRetryBehaviorNonRetryable,
		}
	}
	return &nexus.HandlerError{Type: nexus.HandlerErrorTypeUnavailable, Message: err.Error(), Cause: err}
}
