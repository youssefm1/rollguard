package rollout

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/youssefm1/rollguard/internal/config"
	"github.com/youssefm1/rollguard/internal/slo"
)

// Fleet is where configs get pushed. The engine calls Apply for many cells
// at once, so implementations have to be safe for concurrent use, and Apply
// has to give up when its context is done: that is how a wave gets
// cancelled and how the per-apply timeout is enforced.
type Fleet interface {
	Cells() []string
	Current(cell string) (config.Config, error)
	Apply(ctx context.Context, cell string, cfg config.Config) error
}

// Signals reads SLO metrics for a group of cells over the last window.
type Signals interface {
	Sample(cells []string, window time.Duration) slo.Sample
}

// Clock lets the demo and tests run on fake time. Sleep returns early with
// ctx's error if ctx is done before d has passed.
type Clock interface {
	Now() time.Time
	Sleep(ctx context.Context, d time.Duration) error
}

// RealClock is the wall clock.
type RealClock struct{}

func (RealClock) Now() time.Time { return time.Now() }

func (RealClock) Sleep(ctx context.Context, d time.Duration) error {
	// check first: select picks at random if the timer is also ready
	if err := ctx.Err(); err != nil {
		return err
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Options controls pacing and what counts as a bad wave.
type Options struct {
	Waves           []float64
	Bake            time.Duration // how long to watch each wave
	Interval        time.Duration // time between SLO samples
	Objective       slo.Objective
	GateWindow      int // trip on GateMaxBad bad samples out of GateWindow
	GateMaxBad      int
	RecoveryTimeout time.Duration // how long to wait for rolled-back cells to look healthy
	MaxParallel     int           // most cells being pushed (or reverted) at the same time
	ApplyTimeout    time.Duration // wall-clock limit on a single Apply call
	ChangeID        string        // salts cell selection; defaults to the config version
	OnEvent         func(Event)   // always called from the goroutine that called Run
}

// DefaultOptions is 1/10/50/100 with a 60s bake and 5s samples, pushing to
// at most 16 cells at a time with 10s per push.
func DefaultOptions() Options {
	return Options{
		Waves:           DefaultWaves,
		Bake:            60 * time.Second,
		Interval:        5 * time.Second,
		Objective:       slo.DefaultObjective,
		GateWindow:      4,
		GateMaxBad:      2,
		RecoveryTimeout: 60 * time.Second,
		MaxParallel:     16,
		ApplyTimeout:    10 * time.Second,
	}
}

// Outcome is how a rollout ended.
type Outcome string

const (
	Completed  Outcome = "completed"
	RolledBack Outcome = "rolled_back"
	Aborted    Outcome = "aborted"
)

// Event is one line of the rollout's audit log.
type Event struct {
	At         time.Time     `json:"at"`
	Kind       string        `json:"kind"`
	Wave       int           `json:"wave,omitempty"`
	Percent    float64       `json:"percent,omitempty"`
	Cells      int           `json:"cells,omitempty"`
	CanaryErr  float64       `json:"canary_err,omitempty"`
	ControlErr float64       `json:"control_err,omitempty"`
	CanaryP99  time.Duration `json:"canary_p99_ns,omitempty"`
	ControlP99 time.Duration `json:"control_p99_ns,omitempty"`
	Detail     string        `json:"detail,omitempty"`
}

// Result is what happened.
type Result struct {
	Outcome      Outcome
	Version      string
	Plan         Plan
	FailedWave   int // 0 if none
	Reason       string
	ExposedCells int // most cells that ever ran the new config at once
	FirstPush    time.Time
	DetectedAt   time.Time // zero unless a breach tripped the gate
	RolledBackAt time.Time
	Recovered    bool
	Events       []Event
}

// TimeToDetect is first push to breach.
func (r Result) TimeToDetect() time.Duration {
	if r.DetectedAt.IsZero() {
		return 0
	}
	return r.DetectedAt.Sub(r.FirstPush)
}

// Engine runs rollouts.
type Engine struct {
	fleet   Fleet
	signals Signals
	clock   Clock
	opts    Options
}

// New builds an engine. Zero fields in opts fall back to DefaultOptions.
func New(f Fleet, s Signals, c Clock, opts Options) *Engine {
	d := DefaultOptions()
	if len(opts.Waves) == 0 {
		opts.Waves = d.Waves
	}
	if opts.Bake <= 0 {
		opts.Bake = d.Bake
	}
	if opts.Interval <= 0 {
		opts.Interval = d.Interval
	}
	if opts.Objective == (slo.Objective{}) {
		opts.Objective = d.Objective
	}
	if opts.GateWindow <= 0 {
		opts.GateWindow = d.GateWindow
	}
	if opts.GateMaxBad <= 0 {
		opts.GateMaxBad = d.GateMaxBad
	}
	if opts.RecoveryTimeout <= 0 {
		opts.RecoveryTimeout = d.RecoveryTimeout
	}
	if opts.MaxParallel <= 0 {
		opts.MaxParallel = d.MaxParallel
	}
	if opts.ApplyTimeout <= 0 {
		opts.ApplyTimeout = d.ApplyTimeout
	}
	if c == nil {
		c = RealClock{}
	}
	return &Engine{fleet: f, signals: s, clock: c, opts: opts}
}

// Run rolls cfg out wave by wave. It only returns an error for problems
// that stop it from even starting or from rolling back; a bad wave is a
// normal RolledBack result.
func (e *Engine) Run(ctx context.Context, cfg config.Config) (Result, error) {
	res := Result{Version: cfg.Version()}
	emit := func(ev Event) {
		ev.At = e.clock.Now()
		res.Events = append(res.Events, ev)
		if e.opts.OnEvent != nil {
			e.opts.OnEvent(ev)
		}
	}

	cells := e.fleet.Cells()
	prev := make(map[string]config.Config, len(cells))
	for _, c := range cells {
		cur, err := e.fleet.Current(c)
		if err != nil {
			return res, fmt.Errorf("snapshot %s: %w", c, err)
		}
		prev[c] = cur
	}

	salt := e.opts.ChangeID
	if salt == "" {
		salt = res.Version
	}
	plan, err := NewPlan(cells, e.opts.Waves, salt)
	if err != nil {
		return res, err
	}
	res.Plan = plan
	emit(Event{Kind: "plan", Cells: len(cells), Detail: fmt.Sprintf("version %s, %d waves", res.Version, len(plan.Waves))})

	onNew := map[string]bool{}
	var updated []string // cells confirmed on the new config, in plan order
	var dirty []string   // updated, plus cells from a failed wave that may have changed
	fail := func(wave int, out Outcome, reason string) (Result, error) {
		res.Outcome = out
		res.FailedWave = wave
		res.Reason = reason
		err := e.rollback(ctx, dirty, prev, &res, emit)
		return res, err
	}

	for _, w := range plan.Waves {
		if ctx.Err() != nil {
			return fail(w.Index, Aborted, ctx.Err().Error())
		}
		emit(Event{Kind: "push", Wave: w.Index, Percent: w.Percent, Cells: len(w.Cells), Detail: preview(w.Cells)})
		if res.FirstPush.IsZero() {
			res.FirstPush = e.clock.Now()
		}
		push := e.pushWave(ctx, w.Cells, cfg)
		dirty = append(dirty, push.tried...)
		if push.failed != "" || ctx.Err() != nil {
			res.ExposedCells = len(updated) + push.applied
			if ctx.Err() != nil {
				return fail(w.Index, Aborted, ctx.Err().Error())
			}
			emit(Event{Kind: "apply_error", Wave: w.Index, Detail: fmt.Sprintf("%s: %v", push.failed, push.err)})
			return fail(w.Index, RolledBack, fmt.Sprintf("push to %s failed: %v", push.failed, push.err))
		}
		for _, c := range w.Cells {
			onNew[c] = true
		}
		updated = append(updated, w.Cells...)
		res.ExposedCells = len(updated)
		control := others(cells, onNew)

		gate := slo.NewGate(e.opts.GateWindow, e.opts.GateMaxBad)
		for waited := time.Duration(0); waited < e.opts.Bake; waited += e.opts.Interval {
			// Sleep comes back early on cancel, so an abort doesn't sit
			// out the rest of the interval before rolling back.
			if err := e.clock.Sleep(ctx, e.opts.Interval); err != nil {
				return fail(w.Index, Aborted, err.Error())
			}
			can := e.signals.Sample(updated, e.opts.Interval)
			ctl := e.signals.Sample(control, e.opts.Interval)
			v := e.opts.Objective.Compare(can, ctl)
			emit(Event{
				Kind: "sample", Wave: w.Index, Cells: can.Cells,
				CanaryErr: can.ErrorRate(), ControlErr: ctl.ErrorRate(),
				CanaryP99: can.P99, ControlP99: ctl.P99,
				Detail: v.String(),
			})
			if gate.Observe(v) {
				res.DetectedAt = e.clock.Now()
				reason := strings.Join(v.Reasons, "; ")
				emit(Event{Kind: "breach", Wave: w.Index, Cells: len(updated),
					Detail: fmt.Sprintf("%d/%d bad samples: %s", gate.Bad(), gate.Window, reason)})
				return fail(w.Index, RolledBack, reason)
			}
		}
		emit(Event{Kind: "wave_ok", Wave: w.Index, Percent: w.Percent, Cells: len(updated)})
	}

	res.Outcome = Completed
	emit(Event{Kind: "complete", Cells: len(updated), Detail: "version " + res.Version + " on every cell"})
	return res, nil
}

// pushResult is what happened to one wave's pushes.
type pushResult struct {
	tried   []string // every cell Apply was called for, in wave order
	applied int      // how many of those returned nil
	failed  string   // the cell that broke the wave, "" if none did
	err     error
}

// pushWave applies cfg to a wave's cells, MaxParallel at a time, and waits
// for every push it started before returning.
//
// The first failure cancels the rest of the wave: pushes in flight are
// interrupted through their context and cells not started yet are skipped.
// The same happens if the caller cancels ctx.
//
// tried is the set the caller has to roll back. It includes cells whose
// Apply returned an error, because a push that timed out or was cancelled
// may still have landed. Putting a cell back on the config it already has
// is harmless, missing one that changed is not.
func (e *Engine) pushWave(ctx context.Context, cells []string, cfg config.Config) pushResult {
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// One slot per cell, each written by a single goroutine and read only
	// after fanOut returns, so no lock. Indexing by position also keeps the
	// result in wave order no matter which push finishes first.
	tried := make([]bool, len(cells))
	errs := make([]error, len(cells))
	fanOut(wctx, e.opts.MaxParallel, len(cells), func(i int) {
		tried[i] = true
		if errs[i] = e.apply(wctx, cells[i], cfg); errs[i] != nil {
			cancel()
		}
	})

	var res pushResult
	for i, c := range cells {
		if !tried[i] {
			continue
		}
		res.tried = append(res.tried, c)
		err := errs[i]
		switch {
		case err == nil:
			res.applied++
		case res.err == nil, errors.Is(res.err, context.Canceled) && !errors.Is(err, context.Canceled):
			// Blame the push that actually failed, not the ones that were
			// cancelled because of it.
			res.failed, res.err = c, err
		}
	}
	return res
}

// apply is one Apply call with the per-apply timeout on it.
func (e *Engine) apply(ctx context.Context, cell string, cfg config.Config) error {
	actx, cancel := context.WithTimeout(ctx, e.opts.ApplyTimeout)
	defer cancel()
	err := e.fleet.Apply(actx, cell, cfg)
	if err != nil && ctx.Err() == nil && actx.Err() == context.DeadlineExceeded {
		return fmt.Errorf("timed out after %v: %w", e.opts.ApplyTimeout, err)
	}
	return err
}

// fanOut calls fn(0..n-1) on up to limit goroutines and returns once every
// call it started has returned. It stops starting new calls when ctx is
// done; it is up to fn to notice ctx and return early.
func fanOut(ctx context.Context, limit, n int, fn func(i int)) {
	sem := make(chan struct{}, limit)
	var wg sync.WaitGroup
	defer wg.Wait()
	for i := 0; i < n; i++ {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			return
		}
		// select picks at random when a slot frees up at the same moment
		// ctx is cancelled, so check again before starting.
		if ctx.Err() != nil {
			return
		}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			fn(i)
		}(i)
	}
}

// rollback puts every cell in updated back on the config it had before the
// rollout, all at once (no waves on the way back), then watches until they
// look healthy again.
//
// Reverts run MaxParallel at a time. Unlike a wave, one failure does not
// stop the others: every cell gets its attempt and one retry, each under
// the apply timeout, and every cell that still failed is in the returned
// error.
func (e *Engine) rollback(ctx context.Context, updated []string, prev map[string]config.Config, res *Result, emit func(Event)) error {
	if len(updated) == 0 {
		return nil
	}
	emit(Event{Kind: "rollback", Cells: len(updated), Detail: "reverting " + preview(updated)})
	res.RolledBackAt = e.clock.Now()

	// Rollback has to finish even if the caller's context is gone. That
	// also means fanOut never stops early here.
	rctx := context.WithoutCancel(ctx)
	errs := make([]error, len(updated)) // one slot per cell, same as pushWave
	fanOut(rctx, e.opts.MaxParallel, len(updated), func(i int) {
		c := updated[i]
		err := e.apply(rctx, c, prev[c])
		if err != nil {
			err = e.apply(rctx, c, prev[c]) // one retry
		}
		if err != nil {
			errs[i] = fmt.Errorf("%s: %w", c, err)
		}
	})
	if err := errors.Join(errs...); err != nil {
		emit(Event{Kind: "rollback_error", Detail: err.Error()})
		return fmt.Errorf("rollback incomplete: %w", err)
	}

	reverted := map[string]bool{}
	for _, c := range updated {
		reverted[c] = true
	}
	control := others(e.fleet.Cells(), reverted)
	good := 0
	for waited := time.Duration(0); waited < e.opts.RecoveryTimeout; waited += e.opts.Interval {
		// rctx again: the watch is part of the rollback, and rctx is never
		// done so there is no error to handle.
		_ = e.clock.Sleep(rctx, e.opts.Interval)
		can := e.signals.Sample(updated, e.opts.Interval)
		ctl := e.signals.Sample(control, e.opts.Interval)
		v := e.opts.Objective.Compare(can, ctl)
		emit(Event{Kind: "sample", Cells: can.Cells, CanaryErr: can.ErrorRate(), ControlErr: ctl.ErrorRate(),
			CanaryP99: can.P99, ControlP99: ctl.P99, Detail: "post-rollback " + v.String()})
		if v.Healthy && !v.Skipped {
			good++
		} else {
			good = 0
		}
		if good >= 2 {
			res.Recovered = true
			emit(Event{Kind: "recovered", Cells: len(updated)})
			return nil
		}
	}
	emit(Event{Kind: "not_recovered", Cells: len(updated), Detail: "rolled-back cells still unhealthy, page a human"})
	return nil
}

func others(all []string, exclude map[string]bool) []string {
	out := make([]string, 0, len(all))
	for _, c := range all {
		if !exclude[c] {
			out = append(out, c)
		}
	}
	return out
}

func preview(cells []string) string {
	const max = 4
	if len(cells) <= max {
		return strings.Join(cells, ",")
	}
	return fmt.Sprintf("%s,... (+%d)", strings.Join(cells[:max], ","), len(cells)-max)
}
