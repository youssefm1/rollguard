package rollout_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/youssefm1/rollguard/internal/config"
	"github.com/youssefm1/rollguard/internal/rollout"
	"github.com/youssefm1/rollguard/internal/sim"
)

// hookFleet wraps the sim fleet so a test can fail, block or watch
// individual pushes.
type hookFleet struct {
	*sim.Fleet
	// before runs ahead of the real Apply. A non-nil error is returned
	// instead of applying.
	before func(ctx context.Context, cell string, cfg config.Config) error
	// after sees what the push returned.
	after func(cell string, cfg config.Config, err error)

	inflight atomic.Int32
	mu       sync.Mutex
	peak     int32
	calls    map[string]int
}

func hooked(f *sim.Fleet) *hookFleet {
	return &hookFleet{Fleet: f, calls: map[string]int{}}
}

func (h *hookFleet) Apply(ctx context.Context, cell string, cfg config.Config) error {
	n := h.inflight.Add(1)
	defer h.inflight.Add(-1)
	h.mu.Lock()
	h.calls[cell]++
	if n > h.peak {
		h.peak = n
	}
	h.mu.Unlock()

	var err error
	if h.before != nil {
		err = h.before(ctx, cell, cfg)
	}
	if err == nil {
		err = h.Fleet.Apply(ctx, cell, cfg)
	}
	if h.after != nil {
		h.after(cell, cfg, err)
	}
	return err
}

func (h *hookFleet) callsTo(cell string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.calls[cell]
}

// hang is a push that never answers. It only comes back when the engine
// gives up on it.
func hang(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func indexOf(cells []string) map[string]int {
	m := make(map[string]int, len(cells))
	for i, c := range cells {
		m[c] = i
	}
	return m
}

func TestWaveUsesAllWorkersAndNoMore(t *testing.T) {
	f, c, opts := setup(t, 8, 1)
	opts.Waves = []float64{100}
	opts.MaxParallel = 4
	h := hooked(f)

	// Every push waits until 4 are in flight together. If the engine ran
	// fewer at once this would sit until the apply timeout and fail.
	full := make(chan struct{})
	var once sync.Once
	h.before = func(ctx context.Context, _ string, _ config.Config) error {
		if h.inflight.Load() >= 4 {
			once.Do(func() { close(full) })
		}
		select {
		case <-full:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	next := base.With("log_level", "warn")
	res, err := rollout.New(h, f, c, opts).Run(context.Background(), next)
	if err != nil {
		t.Fatal(err)
	}
	if res.Outcome != rollout.Completed {
		t.Fatalf("outcome %s: %s", res.Outcome, res.Reason)
	}
	if h.peak != 4 {
		t.Errorf("peak pushes in flight = %d, want 4", h.peak)
	}
	if v := versions(t, f); v[next.Version()] != 8 {
		t.Fatalf("versions after rollout: %v", v)
	}
}

// One cell in wave 2 fails while another has already taken the new config
// and a third is still mid-push.
func TestPartialFailureMidWave(t *testing.T) {
	f, c, opts := setup(t, 100, 1)
	opts.MaxParallel = 3
	next := base.With("log_level", "warn")
	plan, _ := rollout.NewPlan(f.Cells(), opts.Waves, next.Version())
	w := plan.Waves[1].Cells
	pos := indexOf(w)
	h := hooked(f)

	firstApplied := make(chan struct{})
	secondStarted := make(chan struct{})
	var mu sync.Mutex
	pushErr := map[string]error{}
	h.before = func(ctx context.Context, cell string, cfg config.Config) error {
		i, inWave := pos[cell]
		if !inWave || cfg.Version() != next.Version() {
			return nil // wave 1 and reverts go straight through
		}
		switch i {
		case 0:
			return nil
		case 1:
			close(secondStarted)
			return hang(ctx)
		case 2:
			<-firstApplied
			<-secondStarted
			return errors.New("cell unreachable")
		}
		return hang(ctx)
	}
	h.after = func(cell string, cfg config.Config, err error) {
		if cfg.Version() != next.Version() {
			return
		}
		mu.Lock()
		pushErr[cell] = err
		mu.Unlock()
		if cell == w[0] {
			close(firstApplied)
		}
	}

	res, err := rollout.New(h, f, c, opts).Run(context.Background(), next)
	if err != nil {
		t.Fatal(err)
	}
	if res.Outcome != rollout.RolledBack || res.FailedWave != 2 {
		t.Fatalf("outcome %s wave %d", res.Outcome, res.FailedWave)
	}
	// the reason is the real failure, not a push that got cancelled by it
	if !strings.Contains(res.Reason, w[2]) || !strings.Contains(res.Reason, "cell unreachable") {
		t.Errorf("reason = %q", res.Reason)
	}
	if pushErr[w[0]] != nil {
		t.Fatalf("first cell should have applied, got %v", pushErr[w[0]])
	}
	if !errors.Is(pushErr[w[1]], context.Canceled) {
		t.Errorf("in-flight push got %v, want it cancelled", pushErr[w[1]])
	}
	if res.ExposedCells != 2 {
		t.Errorf("exposed %d cells, want 2 (wave 1 plus the one that landed)", res.ExposedCells)
	}
	// the cell that landed and the cell that errored both get reverted
	if n := h.callsTo(w[0]); n != 2 {
		t.Errorf("%d applies to the cell that landed, want push + revert", n)
	}
	if n := h.callsTo(w[2]); n != 2 {
		t.Errorf("%d applies to the failed cell, want push + revert", n)
	}
	// and the rest of the wave was never started
	if n := h.callsTo(w[len(w)-1]); n != 0 {
		t.Errorf("last cell in the wave got %d applies, want 0", n)
	}
	if v := versions(t, f); v[base.Version()] != 100 {
		t.Fatalf("not fully rolled back: %v", v)
	}
}

func TestCancelMidWave(t *testing.T) {
	f, c, opts := setup(t, 100, 1)
	opts.MaxParallel = 4
	next := base.With("log_level", "warn")
	plan, _ := rollout.NewPlan(f.Cells(), opts.Waves, next.Version())
	pos := indexOf(plan.Waves[2].Cells)
	h := hooked(f)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var started atomic.Int32
	h.before = func(ctx context.Context, cell string, cfg config.Config) error {
		if _, inWave := pos[cell]; !inWave || cfg.Version() != next.Version() {
			return nil
		}
		if started.Add(1) == 3 {
			cancel()
		}
		return hang(ctx)
	}

	res, err := rollout.New(h, f, c, opts).Run(ctx, next)
	if err != nil {
		t.Fatal(err)
	}
	if res.Outcome != rollout.Aborted || res.FailedWave != 3 {
		t.Fatalf("outcome %s wave %d", res.Outcome, res.FailedWave)
	}
	if n := started.Load(); n > 4 {
		t.Errorf("%d pushes started in wave 3, cancel should have stopped it at 4", n)
	}
	// Run must not return while a push is still out there
	if n := h.inflight.Load(); n != 0 {
		t.Errorf("%d pushes still in flight after Run returned", n)
	}
	if v := versions(t, f); v[base.Version()] != 100 {
		t.Fatalf("not rolled back after cancel: %v", v)
	}
}

func TestHungCellHitsApplyTimeout(t *testing.T) {
	f, c, opts := setup(t, 100, 1)
	opts.ApplyTimeout = 200 * time.Millisecond
	next := base.With("log_level", "warn")
	plan, _ := rollout.NewPlan(f.Cells(), opts.Waves, next.Version())
	stuck := plan.Waves[1].Cells[3]
	h := hooked(f)
	h.before = func(ctx context.Context, cell string, cfg config.Config) error {
		if cell == stuck && cfg.Version() == next.Version() {
			return hang(ctx)
		}
		return nil
	}

	start := time.Now()
	res, err := rollout.New(h, f, c, opts).Run(context.Background(), next)
	if err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("took %v, the hung cell stalled the wave", took)
	}
	if res.Outcome != rollout.RolledBack || res.FailedWave != 2 {
		t.Fatalf("outcome %s wave %d", res.Outcome, res.FailedWave)
	}
	if !strings.Contains(res.Reason, stuck) || !strings.Contains(res.Reason, "timed out") {
		t.Errorf("reason = %q", res.Reason)
	}
	if v := versions(t, f); v[base.Version()] != 100 {
		t.Fatalf("not fully rolled back: %v", v)
	}
}

// The caller gives up right as the rollback starts. It has to finish anyway.
func TestRollbackSurvivesCancel(t *testing.T) {
	f, c, opts := setup(t, 200, 1)
	h := hooked(f)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var revertsCancelled atomic.Int32
	h.before = func(actx context.Context, _ string, cfg config.Config) error {
		if cfg.Version() != base.Version() {
			return nil
		}
		cancel()
		if actx.Err() != nil {
			revertsCancelled.Add(1)
		}
		return nil
	}

	res, err := rollout.New(h, f, c, opts).Run(ctx, base.With("upstream_timeout_ms", 50))
	if err != nil {
		t.Fatal(err)
	}
	if res.Outcome != rollout.RolledBack {
		t.Fatalf("outcome %s", res.Outcome)
	}
	if n := revertsCancelled.Load(); n != 0 {
		t.Errorf("%d reverts ran on a cancelled context", n)
	}
	if !res.Recovered {
		t.Error("not marked recovered")
	}
	if v := versions(t, f); v[base.Version()] != 200 {
		t.Fatalf("not fully rolled back: %v", v)
	}
}

func TestRollbackReportsEveryFailedCell(t *testing.T) {
	f, c, opts := setup(t, 100, 1)
	opts.ApplyTimeout = 200 * time.Millisecond
	next := base.With("log_level", "warn")
	plan, _ := rollout.NewPlan(f.Cells(), opts.Waves, next.Version())
	w2 := plan.Waves[1].Cells
	down, stuck, flaky := w2[0], w2[1], w2[2]
	trigger := plan.Waves[2].Cells[5]
	h := hooked(f)

	var flakyReverts atomic.Int32
	h.before = func(ctx context.Context, cell string, cfg config.Config) error {
		if cfg.Version() == next.Version() {
			if cell == trigger {
				return errors.New("cell unreachable")
			}
			return nil
		}
		switch cell {
		case down:
			return errors.New("still down")
		case stuck:
			return hang(ctx)
		case flaky:
			if flakyReverts.Add(1) == 1 {
				return errors.New("blip")
			}
		}
		return nil
	}

	res, err := rollout.New(h, f, c, opts).Run(context.Background(), next)
	if err == nil {
		t.Fatal("rollback left cells behind but Run returned no error")
	}
	if res.Outcome != rollout.RolledBack || res.FailedWave != 3 {
		t.Fatalf("outcome %s wave %d", res.Outcome, res.FailedWave)
	}
	msg := err.Error()
	if !strings.Contains(msg, down+": still down") {
		t.Errorf("error is missing the down cell: %v", err)
	}
	if !strings.Contains(msg, stuck+": timed out") {
		t.Errorf("error is missing the stuck cell: %v", err)
	}
	if strings.Contains(msg, flaky) {
		t.Errorf("flaky cell should have been fixed by the retry: %v", err)
	}
	// push, revert, retry
	for _, cell := range []string{down, stuck, flaky} {
		if n := h.callsTo(cell); n != 3 {
			t.Errorf("%s got %d applies, want 3", cell, n)
		}
	}
	// the two bad cells didn't stop everyone else from going back
	if v := versions(t, f); v[next.Version()] != 2 || v[base.Version()] != 98 {
		t.Fatalf("versions after failed rollback: %v", v)
	}
}

// Cancel lands two seconds into a five second sample interval. The rollback
// should start right there, not after the interval runs out.
func TestCancelDuringBakeDoesNotWaitOutTheInterval(t *testing.T) {
	f, c, opts := setup(t, 100, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var cancelAt, rollbackAt time.Time
	ticksInWave2 := 0
	inWave2 := false
	c.OnTick(func(now time.Time) {
		if !inWave2 || !cancelAt.IsZero() {
			return
		}
		if ticksInWave2++; ticksInWave2 == 7 { // one full sample, then 2s more
			cancelAt = now
			cancel()
		}
	})
	opts.OnEvent = func(ev rollout.Event) {
		switch {
		case ev.Kind == "push" && ev.Wave == 2:
			inWave2 = true
		case ev.Kind == "rollback":
			rollbackAt = ev.At
		}
	}

	res, err := rollout.New(f, f, c, opts).Run(ctx, base.With("log_level", "warn"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Outcome != rollout.Aborted || res.FailedWave != 2 {
		t.Fatalf("outcome %s wave %d", res.Outcome, res.FailedWave)
	}
	if cancelAt.IsZero() || !rollbackAt.Equal(cancelAt) {
		t.Errorf("cancelled at %v, rollback started at %v", cancelAt, rollbackAt)
	}
	if !res.Recovered {
		t.Error("recovery watch should still run after an abort")
	}
	if v := versions(t, f); v[base.Version()] != 100 {
		t.Fatalf("not rolled back after cancel: %v", v)
	}
}

func TestRealClockSleepStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)
	start := time.Now()
	err := rollout.RealClock{}.Sleep(ctx, time.Minute)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if took := time.Since(start); took > 10*time.Second {
		t.Errorf("took %v to notice the cancel", took)
	}
	if err := (rollout.RealClock{}).Sleep(context.Background(), time.Millisecond); err != nil {
		t.Fatalf("uncancelled sleep returned %v", err)
	}
}
