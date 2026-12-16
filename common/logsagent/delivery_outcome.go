package logsagent

import (
	"context"
	"errors"
	"strings"
	"time"

	"go.opentelemetry.io/collector/consumer/consumererror"
)

const (
	outcomeAcknowledged = "acknowledged"
	outcomeDeadline     = "deadline_expired"
	outcomeRetry        = "retry_exhausted"
	outcomePermanent    = "permanent_rejection"
	outcomeTerminal     = "terminal_export_error"
	outcomeCanceled     = "canceled"
)

func classifyOutcome(ctx context.Context, err error) string {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || (err != nil && deadlinePassed(ctx)) {
		return outcomeDeadline
	}
	if err == nil {
		return outcomeAcknowledged
	}
	if consumererror.IsPermanent(err) {
		return outcomePermanent
	}
	// exporterhelper v0.161.0 exposes these terminal reasons only as error prefixes.
	switch {
	case strings.HasPrefix(err.Error(), "request will be cancelled before next retry: "):
		return outcomeDeadline
	case strings.HasPrefix(err.Error(), "no more retries left: "):
		return outcomeRetry
	case errors.Is(ctx.Err(), context.Canceled):
		return outcomeCanceled
	default:
		return outcomeTerminal
	}
}

// deadlinePassed reads the wall clock because after a scheduling stall the context's deadline timer
// can fire after a shorter attempt timeout or retry budget has already ended the call.
func deadlinePassed(ctx context.Context) bool {
	deadline, ok := ctx.Deadline()
	return ok && !time.Now().Before(deadline)
}
