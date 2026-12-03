package nexussend

import (
	"context"
	"fmt"
	"time"

	"golang.org/x/time/rate"
)

// RateLimited sends at most a set number of messages a minute, spread evenly: it waits before
// each operation, which holds one message, until its turn. The limit is per RateLimited, so per
// process: two Inbound Connectors with a limit of 600 send up to 1,200 a minute between them.
//
// Waiting messages stay in the system they came from, not in Temporal. A wait ends early if ctx
// ends, and the message it was waiting for isn't counted.
type RateLimited struct {
	next    Sender
	limiter *rate.Limiter
}

// NewRateLimited returns a RateLimited that sends through next at most perMinute messages a minute
// on average, one at a time: any one minute sees at most perMinute + 1. perMinute must be at least 1.
func NewRateLimited(next Sender, perMinute int) (*RateLimited, error) {
	if perMinute < 1 {
		return nil, fmt.Errorf("a rate limit must be at least 1 message a minute; got %d", perMinute)
	}
	return &RateLimited{next: next, limiter: rate.NewLimiter(rate.Every(time.Minute/time.Duration(perMinute)), 1)}, nil
}

// Send waits until op's turn in the rate, then sends op. It returns ctx's error if ctx ends first.
func (r *RateLimited) Send(ctx context.Context, op Operation) error {
	// Reserve and wait here rather than with Wait, which gives up at once when ctx has a deadline
	// sooner than the wait: this waits until ctx actually ends.
	reservation := r.limiter.Reserve()
	if delay := reservation.Delay(); delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			reservation.Cancel() // the message wasn't sent, so it doesn't count
			return ctx.Err()
		}
	}
	return r.next.Send(ctx, op)
}
