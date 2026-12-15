package catbird

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

const (
	defaultPollFor      = 5 * time.Second
	defaultPollInterval = 200 * time.Millisecond
)

// CancelOpts configures cancellation behavior and metadata.
type CancelOpts struct {
	Reason string
}

// Catch-up policy constants control how the scheduler handles missed ticks after downtime.
const (
	CatchUpSkip = "skip" // Skip all missed ticks, jump to future
	CatchUpOne  = "one"  // Enqueue one catch-up run (oldest), jump to future (default)
	CatchUpAll  = "all"  // Replay every missed tick, one at a time
)

type scheduleOpts struct {
	input   any
	catchUp string
}

// ScheduleOpt configures scheduled task/flow behavior.
type ScheduleOpt func(*scheduleOpts)

// WithInput sets static input body for scheduled task/flow runs.
func WithInput(input any) ScheduleOpt {
	return func(opts *scheduleOpts) {
		opts.input = input
	}
}

// WithSkipCatchUp configures the schedule to skip all missed ticks on recovery.
func WithSkipCatchUp() ScheduleOpt {
	return func(opts *scheduleOpts) {
		opts.catchUp = CatchUpSkip
	}
}

// WithCatchUpAll configures the schedule to replay every missed tick on recovery.
func WithCatchUpAll() ScheduleOpt {
	return func(opts *scheduleOpts) {
		opts.catchUp = CatchUpAll
	}
}

func applyDefaultScheduleOpts(opts ...ScheduleOpt) *scheduleOpts {
	resolved := scheduleOpts{catchUp: CatchUpOne}
	for _, opt := range opts {
		opt(&resolved)
	}
	return &resolved
}

// WaitOpts configures WaitForOutput polling behavior.
// Zero values use defaults.
type WaitOpts struct {
	PollFor      time.Duration
	PollInterval time.Duration
}

func resolvePollDurations(defaultPollFor, defaultPollInterval, pollFor, pollInterval time.Duration) (pollForMs int, pollIntervalMs int) {
	resolvedPollFor := defaultPollFor
	resolvedPollInterval := defaultPollInterval

	if pollFor > 0 {
		resolvedPollFor = pollFor
	}

	if pollInterval > 0 {
		resolvedPollInterval = pollInterval
	}

	if resolvedPollFor < time.Millisecond {
		resolvedPollFor = time.Millisecond
	}

	if resolvedPollInterval < time.Millisecond {
		resolvedPollInterval = time.Millisecond
	}

	if resolvedPollInterval >= resolvedPollFor {
		resolvedPollInterval = resolvedPollFor / 2
		if resolvedPollInterval < time.Millisecond {
			resolvedPollInterval = time.Millisecond
		}
	}

	return int(resolvedPollFor / time.Millisecond), int(resolvedPollInterval / time.Millisecond)
}

func ptrOrNil[T comparable](t T) *T {
	var tt T
	if t == tt {
		return nil
	}
	return &t
}

// backoffWithFullJitter calculates the next backoff duration using full jitter strategy.
// The first retryAttempt should be 0.
// Always returns at least 1 millisecond to ensure database operations succeed.
func backoffWithFullJitter(retryAttempt int, minDelay, maxDelay time.Duration) time.Duration {
	if minDelay <= 0 || maxDelay <= 0 {
		return time.Millisecond
	}
	if retryAttempt < 0 {
		retryAttempt = 0
	}

	// Clamp the exponential in floating point before converting it to a
	// time.Duration. For large retry counts the product no longer fits in
	// an int64, and the float64-to-int64 conversion overflows to a negative
	// duration on amd64 (and saturates on arm64), which then panics in
	// rand.Int63n.
	delay := maxDelay
	if scaled := float64(minDelay) * math.Pow(2, float64(retryAttempt)); scaled < float64(maxDelay) {
		delay = time.Duration(scaled)
	}
	if delay < 1 {
		delay = 1
	}

	jittered := time.Duration(rand.Int63n(int64(delay)))
	if jittered < time.Millisecond {
		return time.Millisecond
	}
	return jittered
}

// execWithRetry wraps conn.Exec with retry logic for transient errors
func execWithRetry(ctx context.Context, conn Conn, sql string, arguments ...any) (pgconn.CommandTag, error) {
	var lastErr error
	maxAttempts := 5

	for attempt := 0; attempt < maxAttempts; attempt++ {
		tag, err := conn.Exec(ctx, sql, arguments...)
		if err == nil {
			return tag, nil
		}

		// Don't retry on context cancellation
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return tag, err
		}

		lastErr = err

		if attempt < maxAttempts-1 {
			delay := backoffWithFullJitter(attempt, 100*time.Millisecond, 10*time.Second)
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return tag, ctx.Err()
			case <-timer.C:
			}
		}
	}
	return pgconn.CommandTag{}, lastErr
}

// queryWithRetry wraps conn.Query with retry logic for transient errors
func queryWithRetry(ctx context.Context, conn Conn, sql string, arguments ...any) (pgx.Rows, error) {
	var lastErr error
	maxAttempts := 5

	for attempt := 0; attempt < maxAttempts; attempt++ {
		rows, err := conn.Query(ctx, sql, arguments...)
		if err == nil {
			return rows, nil
		}

		// Don't retry on context cancellation
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}

		lastErr = err

		if attempt < maxAttempts-1 {
			delay := backoffWithFullJitter(attempt, 100*time.Millisecond, 10*time.Second)
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			case <-timer.C:
			}
		}
	}
	return nil, lastErr
}

// wrapNotDefinedErr checks if err is a PostgreSQL "undefined_table" error (42P01)
// and wraps it as ErrNotDefined with a clear message.
func wrapNotDefinedErr(err error, resourceType, name string) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
		return fmt.Errorf("%s %q: %w", resourceType, name, ErrNotDefined)
	}
	return err
}

func marshalBodies(bodies []any) (pgtype.FlatArray[json.RawMessage], error) {
	encodedBodies := make(pgtype.FlatArray[json.RawMessage], 0, len(bodies))
	for _, body := range bodies {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		encodedBodies = append(encodedBodies, json.RawMessage(b))
	}

	return encodedBodies, nil
}

// marshalOptionalHeaders marshals an optional headers object to JSON.
// Nil input maps to SQL NULL.
func marshalOptionalHeaders(headers map[string]any) (json.RawMessage, error) {
	if headers == nil {
		return nil, nil
	}

	b, err := json.Marshal(headers)
	if err != nil {
		return nil, err
	}

	return json.RawMessage(b), nil
}

// marshalOptionalHeadersArray marshals optional per-message headers to JSON.
// Nil input maps to SQL NULL, and nil entries map to NULL headers for corresponding messages.
func marshalOptionalHeadersArray(headers []map[string]any) (pgtype.FlatArray[json.RawMessage], error) {
	if headers == nil {
		return nil, nil
	}

	encodedHeaders := make(pgtype.FlatArray[json.RawMessage], 0, len(headers))
	for _, header := range headers {
		if header == nil {
			encodedHeaders = append(encodedHeaders, nil)
			continue
		}

		b, err := json.Marshal(header)
		if err != nil {
			return nil, err
		}
		encodedHeaders = append(encodedHeaders, json.RawMessage(b))
	}

	return encodedHeaders, nil
}
