package sim

import (
	"context"
	"time"
)

// Clock is a fake clock. Sleep advances time in fixed steps and runs every
// tick hook at each step, so traffic gets generated while the rollout
// engine "waits".
//
// It is not safe for concurrent use. The engine only touches the clock
// from the goroutine that called Run.
type Clock struct {
	now      time.Time
	start    time.Time
	step     time.Duration
	hooks    []func(now time.Time)
	realtime bool
}

// NewClock starts at a fixed instant and ticks every step.
func NewClock(step time.Duration) *Clock {
	t := time.Date(2026, 10, 15, 14, 0, 0, 0, time.UTC)
	return &Clock{now: t, start: t, step: step}
}

// OnTick registers fn to run after every step.
func (c *Clock) OnTick(fn func(now time.Time)) { c.hooks = append(c.hooks, fn) }

// Now returns the fake time.
func (c *Clock) Now() time.Time { return c.now }

// Elapsed is time since the clock started.
func (c *Clock) Elapsed() time.Duration { return c.now.Sub(c.start) }

// Offset is how far t is from the clock's start.
func (c *Clock) Offset(t time.Time) time.Duration { return t.Sub(c.start) }

// Step is the tick size.
func (c *Clock) Step() time.Duration { return c.step }

// Realtime makes Sleep take as long as it says: every step waits one step
// of wall-clock time before ticking. Advance is not affected.
func (c *Clock) Realtime(on bool) { c.realtime = on }

// Advance moves the clock forward by d, rounded up to whole steps, without
// waiting. Use it to drive the simulation from outside a rollout.
func (c *Clock) Advance(d time.Duration) {
	for ; d > 0; d -= c.step {
		c.tick()
	}
}

// Sleep is Advance that can be interrupted. It checks ctx before every
// step and returns its error as soon as it is done, leaving the clock at
// the last step that ran.
func (c *Clock) Sleep(ctx context.Context, d time.Duration) error {
	for ; d > 0; d -= c.step {
		if err := ctx.Err(); err != nil {
			return err
		}
		if c.realtime {
			if err := wait(ctx, c.step); err != nil {
				return err
			}
		}
		c.tick()
	}
	return nil
}

func (c *Clock) tick() {
	c.now = c.now.Add(c.step)
	for _, h := range c.hooks {
		h(c.now)
	}
}

// wait blocks for d of real time, or until ctx is done.
func wait(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
