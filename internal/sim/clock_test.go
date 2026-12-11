package sim

import (
	"context"
	"testing"
	"time"
)

func TestClockSleepStopsAtTheCancelledStep(t *testing.T) {
	c := NewClock(time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	c.OnTick(func(time.Time) {
		if c.Elapsed() == 3*time.Second {
			cancel()
		}
	})
	if err := c.Sleep(ctx, 10*time.Second); err != context.Canceled {
		t.Fatalf("err = %v", err)
	}
	if c.Elapsed() != 3*time.Second {
		t.Fatalf("clock at %v, want it stopped at 3s", c.Elapsed())
	}
	// Advance has no context and keeps going
	c.Advance(2 * time.Second)
	if c.Elapsed() != 5*time.Second {
		t.Fatalf("clock at %v after Advance", c.Elapsed())
	}
}

func TestRealtimeClockWaits(t *testing.T) {
	c := NewClock(10 * time.Millisecond)
	c.Realtime(true)
	start := time.Now()
	if err := c.Sleep(context.Background(), 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took < 50*time.Millisecond {
		t.Errorf("5 steps of 10ms took %v", took)
	}
	if c.Elapsed() != 50*time.Millisecond {
		t.Errorf("clock at %v", c.Elapsed())
	}

	// cancelled in the middle of a step: comes back without ticking
	slow := NewClock(time.Minute)
	slow.Realtime(true)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)
	if err := slow.Sleep(ctx, time.Hour); err != context.Canceled {
		t.Fatalf("err = %v", err)
	}
	if slow.Elapsed() != 0 {
		t.Errorf("clock moved to %v on a cancelled step", slow.Elapsed())
	}
}
