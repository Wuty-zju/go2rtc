package miss

import (
	"testing"
	"time"
)

func TestLensExpansionRewind(t *testing.T) {
	// On 082ac1 the first lens replayed 656 ms after the second VideoStart.
	// A queued forward keyframe can still precede that replay.
	l := lens{guarded: true, last: 3652}
	for _, frame := range []struct {
		ms        uint64
		key, want bool
	}{
		{3702, true, true},
		{2996, true, false},
		{3752, false, false},
		{3702, true, false},
		{4052, true, true},
		{4102, false, true},
	} {
		if got := l.accept(frame.ms, frame.key, time.Time{}); got != frame.want {
			t.Fatalf("timestamp %d: accepted %v, want %v", frame.ms, got, frame.want)
		}
		if frame.want {
			l.last = frame.ms
		}
	}
}
