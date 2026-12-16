//nolint:testpackage // classifyOutcome is unexported.
package logsagent

import (
	"context"
	"errors"
	"testing"
	"time"
)

// stalledContext has passed its deadline without its timer having fired yet.
type stalledContext struct {
	context.Context //nolint:containedctx // Wraps a context to override its deadline.
	deadline        time.Time
}

func (c stalledContext) Deadline() (time.Time, bool) { return c.deadline, true }

func TestClassifyOutcomeAfterSchedulingStall(t *testing.T) {
	retryExhausted := errors.New("no more retries left: 503")
	for _, tc := range []struct {
		name    string
		stalled bool
		err     error
		want    string
	}{
		{"stalled retry exhaustion", true, retryExhausted, outcomeDeadline},
		{"stalled acknowledgement", true, nil, outcomeAcknowledged},
		{"live retry exhaustion", false, retryExhausted, outcomeRetry},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if tc.stalled {
				ctx = stalledContext{Context: context.Background(), deadline: time.Now().Add(-time.Second)}
			}
			if got := classifyOutcome(ctx, tc.err); got != tc.want {
				t.Fatalf("classifyOutcome() = %q, want %q", got, tc.want)
			}
		})
	}
}
