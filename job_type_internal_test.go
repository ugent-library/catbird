package catbird

import (
	"strings"
	"testing"
)

// Every statement that wakes a queue notifies the channel "cb_queue_" + name,
// and Postgres refuses a channel name of 64 bytes or more ("channel name too
// long") while LISTEN silently truncates it. The prefix takes 9 bytes, so 54 is
// the longest name that still notifies. See issue #56.
// wantMaxQueueNameBytes is the limit the code under test must enforce: 63 - 9.
const wantMaxQueueNameBytes = 54

func TestNewQueueRejectsANameLongerThanTheNotifyChannelAllows(t *testing.T) {
	t.Parallel()

	for _, n := range []int{wantMaxQueueNameBytes + 1, 55, 70, 200} {
		name := strings.Repeat("q", n)
		func() {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatalf("NewQueue(%d bytes) did not panic", n)
				}
				msg, ok := r.(string)
				if !ok {
					t.Fatalf("NewQueue(%d bytes) panicked with %T, want a string", n, r)
				}
				if !strings.Contains(msg, "queue") || !strings.Contains(msg, "54") {
					t.Fatalf("NewQueue(%d bytes) panic %q does not name the queue and the 54-byte limit", n, msg)
				}
			}()
			NewQueue(name, QueueOptions{})
		}()
	}
}

func TestNewQueueAcceptsANameOfTheLongestAllowedLength(t *testing.T) {
	t.Parallel()

	name := strings.Repeat("q", wantMaxQueueNameBytes)
	q := NewQueue(name, QueueOptions{})
	if q.Name() != name {
		t.Fatalf("NewQueue kept %q, want %q", q.Name(), name)
	}
	// A multi-byte name counts bytes, not runes: 18 "é" is 36 bytes, which fits.
	short := NewQueue(strings.Repeat("é", 18), QueueOptions{})
	if short.Name() == "" {
		t.Fatal("NewQueue dropped a multi-byte name that fits the limit")
	}
}
