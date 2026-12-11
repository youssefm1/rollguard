package sim

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/youssefm1/rollguard/internal/config"
)

var base = config.Config{Values: map[string]any{"upstream_timeout_ms": 1000, "retries": 1, "cache_mb": 2048}}

func TestModel(t *testing.T) {
	m := DefaultModel
	healthy := m.Eval(base)
	if healthy.ErrorRate > 0.002 || healthy.P99Ms > 200 {
		t.Fatalf("baseline not healthy: %+v", healthy)
	}
	if e := m.Eval(base.With("upstream_timeout_ms", 50)); e.ErrorRate < 0.05 {
		t.Errorf("50ms timeout should fail a lot, got %+v", e)
	}
	if e := m.Eval(base.With("upstream_timeout_ms", 50).With("retries", 3)); e.ErrorRate >= m.Eval(base.With("upstream_timeout_ms", 50)).ErrorRate {
		t.Errorf("more retries should lower errors, got %+v", e)
	}
	if e := m.Eval(base.With("cache_mb", 0)); e.P99Ms < 1.5*healthy.P99Ms || e.ErrorRate > 0.002 {
		t.Errorf("no cache should hurt latency only, got %+v", e)
	}
}

func TestFleetSampleAndApply(t *testing.T) {
	f := NewFleet(10, []string{"r1", "r2"}, base, DefaultModel, 7)
	clock := NewClock(time.Second)
	clock.OnTick(func(time.Time) { f.Step(clock.Step()) })
	clock.Advance(5 * time.Second)

	ids := f.Cells()
	s := f.Sample(ids[:2], 5*time.Second)
	if s.Cells != 2 || s.Requests != 2*5*DefaultModel.RPS {
		t.Fatalf("sample = %+v", s)
	}
	if err := f.Apply(context.Background(), ids[0], base.With("upstream_timeout_ms", 50)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(5 * time.Second)
	if bad, good := f.Sample(ids[:1], 5*time.Second), f.Sample(ids[1:], 5*time.Second); bad.ErrorRate() < 10*good.ErrorRate() {
		t.Fatalf("bad cell %.4f vs good %.4f", bad.ErrorRate(), good.ErrorRate())
	}
	if err := f.Apply(context.Background(), "nope", base); err == nil {
		t.Fatal("unknown cell accepted")
	}
}

// Pushes, reads and ticks all at once. Mostly here for the race detector.
func TestFleetConcurrentUse(t *testing.T) {
	f := NewFleet(20, []string{"r1", "r2"}, base, DefaultModel, 7)
	ids := f.Cells()
	bad := base.With("upstream_timeout_ms", 50)

	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Add(1)
		go func(i int, id string) {
			defer wg.Done()
			for n := 0; n < 50; n++ {
				cfg := base
				if (i+n)%2 == 0 {
					cfg = bad
				}
				if err := f.Apply(context.Background(), id, cfg); err != nil {
					t.Error(err)
				}
				if _, err := f.Current(id); err != nil {
					t.Error(err)
				}
				f.Effect(id)
			}
		}(i, id)
	}
	wg.Add(2)
	go func() {
		defer wg.Done()
		for n := 0; n < 50; n++ {
			f.Step(time.Second)
		}
	}()
	go func() {
		defer wg.Done()
		for n := 0; n < 50; n++ {
			f.Sample(f.Cells(), 5*time.Second)
		}
	}()
	wg.Wait()

	// every goroutine's last push was n=49, so odd cells end on bad
	for i, id := range ids {
		got, _ := f.Current(id)
		want := base
		if (i+49)%2 == 0 {
			want = bad
		}
		if got.Version() != want.Version() {
			t.Errorf("%s ended on %s, want %s", id, got.Version(), want.Version())
		}
	}
}

func TestApplyAfterCancelDoesNothing(t *testing.T) {
	f := NewFleet(1, nil, base, DefaultModel, 7)
	id := f.Cells()[0]
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := f.Apply(ctx, id, base.With("retries", 3)); err != context.Canceled {
		t.Fatalf("err = %v", err)
	}
	if got, _ := f.Current(id); got.Version() != base.Version() {
		t.Fatal("cancelled push still changed the cell")
	}
}
