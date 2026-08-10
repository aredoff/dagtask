package dagtask_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aredoff/dagtask"
)

func okTask(key string, deps ...string) dagtask.Task {
	return dagtask.Task{
		Key:       key,
		DependsOn: deps,
		Run: func(ctx context.Context) error {
			return nil
		},
	}
}

func TestValidateDuplicateKey(t *testing.T) {
	t.Parallel()

	d := dagtask.New(
		okTask("a"),
		okTask("a"),
	)
	err := d.Validate()
	if !errors.Is(err, dagtask.ErrDuplicateKey) {
		t.Fatalf("expected ErrDuplicateKey, got %v", err)
	}
}

func TestValidateUnknownDependency(t *testing.T) {
	t.Parallel()

	d := dagtask.New(dagtask.Task{
		Key:       "a",
		DependsOn: []string{"missing"},
		Run:       func(ctx context.Context) error { return nil },
	})
	err := d.Validate()
	if !errors.Is(err, dagtask.ErrUnknownDependency) {
		t.Fatalf("expected ErrUnknownDependency, got %v", err)
	}
}

func TestValidateCycle(t *testing.T) {
	t.Parallel()

	d := dagtask.New(
		dagtask.Task{Key: "a", DependsOn: []string{"b"}, Run: func(ctx context.Context) error { return nil }},
		dagtask.Task{Key: "b", DependsOn: []string{"a"}, Run: func(ctx context.Context) error { return nil }},
	)
	err := d.Validate()
	if !errors.Is(err, dagtask.ErrCycle) {
		t.Fatalf("expected ErrCycle, got %v", err)
	}
}

func TestExecuteParallelOrder(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	order := make([]string, 0, 3)
	record := func(key string) dagtask.Func {
		return func(ctx context.Context) error {
			mu.Lock()
			order = append(order, key)
			mu.Unlock()
			time.Sleep(20 * time.Millisecond)
			return nil
		}
	}

	d := dagtask.New(
		dagtask.Task{Key: "1", DependsOn: []string{"2"}, Run: record("1")},
		dagtask.Task{Key: "2", Run: record("2")},
		dagtask.Task{Key: "3", Run: record("3")},
	)

	if err := d.Execute(context.Background()); err != nil {
		t.Fatalf("Execute: %v", err)
	}

	if len(order) != 3 {
		t.Fatalf("expected 3 tasks, got %v", order)
	}
	if order[2] != "1" {
		t.Fatalf("task 1 must run last, order=%v", order)
	}
	first := map[string]bool{order[0]: true, order[1]: true}
	if !first["2"] || !first["3"] {
		t.Fatalf("tasks 2 and 3 must run before 1, order=%v", order)
	}
}

func TestExecuteFailFast(t *testing.T) {
	t.Parallel()

	wantErr := errors.New("boom")
	var dependentRan atomic.Bool

	d := dagtask.New(
		dagtask.Task{
			Key:       "downstream",
			DependsOn: []string{"upstream"},
			Run: func(ctx context.Context) error {
				dependentRan.Store(true)
				return nil
			},
		},
		dagtask.Task{
			Key: "upstream",
			Run: func(ctx context.Context) error {
				return wantErr
			},
		},
	)

	var events []dagtask.Event
	err := d.Execute(context.Background(), dagtask.WithEventHandler(func(e dagtask.Event) {
		events = append(events, e)
	}))
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected boom, got %v", err)
	}
	if dependentRan.Load() {
		t.Fatal("downstream must not run")
	}

	byKey := map[string][]dagtask.EventType{}
	for _, e := range events {
		byKey[e.Key] = append(byKey[e.Key], e.Type)
	}
	if len(byKey["upstream"]) != 2 || byKey["upstream"][0] != dagtask.TaskStarted || byKey["upstream"][1] != dagtask.TaskFailed {
		t.Fatalf("upstream events: %v", byKey["upstream"])
	}
	if len(byKey["downstream"]) != 1 || byKey["downstream"][0] != dagtask.TaskSkipped {
		t.Fatalf("downstream events: %v", byKey["downstream"])
	}
}

func TestExecutePanicRecovery(t *testing.T) {
	t.Parallel()

	d := dagtask.New(dagtask.Task{
		Key: "panic",
		Run: func(ctx context.Context) error {
			panic("fail")
		},
	})

	var failed dagtask.Event
	err := d.Execute(context.Background(), dagtask.WithEventHandler(func(e dagtask.Event) {
		if e.Type == dagtask.TaskFailed {
			failed = e
		}
	}))
	if err == nil {
		t.Fatal("expected error")
	}
	var pe *dagtask.PanicError
	if !errors.As(err, &pe) {
		t.Fatalf("expected panicError, got %T: %v", err, err)
	}
	if failed.Type != dagtask.TaskFailed {
		t.Fatalf("expected failed event, got %+v", failed)
	}
}

func TestExecuteCancel(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	block := make(chan struct{})

	d := dagtask.New(
		dagtask.Task{
			Key: "blocker",
			Run: func(ctx context.Context) error {
				select {
				case <-block:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			},
		},
		dagtask.Task{
			Key:       "waiter",
			DependsOn: []string{"blocker"},
			Run: func(ctx context.Context) error {
				return nil
			},
		},
	)

	var skipped atomic.Bool
	go func() {
		time.Sleep(30 * time.Millisecond)
		cancel()
	}()

	err := d.Execute(ctx, dagtask.WithEventHandler(func(e dagtask.Event) {
		if e.Key == "waiter" && e.Type == dagtask.TaskSkipped {
			skipped.Store(true)
		}
	}))
	close(block)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if !skipped.Load() {
		t.Fatal("waiter should be skipped")
	}
}

func TestExecuteConcurrencyLimit(t *testing.T) {
	t.Parallel()

	var running atomic.Int32
	var maxRunning atomic.Int32

	d := dagtask.New(
		dagtask.Task{Key: "a", Run: slowCounter(&running, &maxRunning)},
		dagtask.Task{Key: "b", Run: slowCounter(&running, &maxRunning)},
		dagtask.Task{Key: "c", Run: slowCounter(&running, &maxRunning)},
	)

	if err := d.Execute(context.Background(), dagtask.WithConcurrency(1)); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if maxRunning.Load() != 1 {
		t.Fatalf("max concurrent must be 1, got %d", maxRunning.Load())
	}
}

func slowCounter(running, max *atomic.Int32) dagtask.Func {
	return func(ctx context.Context) error {
		cur := running.Add(1)
		for {
			old := max.Load()
			if cur <= old || max.CompareAndSwap(old, cur) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
		running.Add(-1)
		return nil
	}
}

func TestExecuteAlreadyExecuted(t *testing.T) {
	t.Parallel()

	d := dagtask.New(okTask("a"))
	if err := d.Execute(context.Background()); err != nil {
		t.Fatalf("first Execute: %v", err)
	}
	if err := d.Execute(context.Background()); !errors.Is(err, dagtask.ErrAlreadyExecuted) {
		t.Fatalf("expected ErrAlreadyExecuted, got %v", err)
	}
}

func TestExecuteCycleNotRun(t *testing.T) {
	t.Parallel()

	var ran atomic.Bool
	d := dagtask.New(
		dagtask.Task{Key: "a", DependsOn: []string{"b"}, Run: func(ctx context.Context) error {
			ran.Store(true)
			return nil
		}},
		dagtask.Task{Key: "b", DependsOn: []string{"a"}, Run: func(ctx context.Context) error {
			ran.Store(true)
			return nil
		}},
	)

	err := d.Execute(context.Background())
	if !errors.Is(err, dagtask.ErrCycle) {
		t.Fatalf("expected ErrCycle, got %v", err)
	}
	if ran.Load() {
		t.Fatal("tasks must not run on cycle")
	}
}

func TestEventOrderSuccess(t *testing.T) {
	t.Parallel()

	d := dagtask.New(okTask("a"))
	var events []dagtask.EventType
	err := d.Execute(context.Background(), dagtask.WithEventHandler(func(e dagtask.Event) {
		events = append(events, e.Type)
	}))
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if len(events) != 2 || events[0] != dagtask.TaskStarted || events[1] != dagtask.TaskSucceeded {
		t.Fatalf("unexpected events: %v", events)
	}
}

func TestValidateEmptyKey(t *testing.T) {
	t.Parallel()

	d := dagtask.New(okTask(""))
	err := d.Validate()
	if !errors.Is(err, dagtask.ErrEmptyKey) {
		t.Fatalf("expected ErrEmptyKey, got %v", err)
	}
}

func TestValidateNilRun(t *testing.T) {
	t.Parallel()

	d := dagtask.New(dagtask.Task{Key: "a"})
	err := d.Validate()
	if !errors.Is(err, dagtask.ErrNilRun) {
		t.Fatalf("expected ErrNilRun, got %v", err)
	}
}

func TestSelfDependencyCycle(t *testing.T) {
	t.Parallel()

	d := dagtask.New(dagtask.Task{
		Key:       "a",
		DependsOn: []string{"a"},
		Run:       func(ctx context.Context) error { return nil },
	})
	err := d.Validate()
	if !errors.Is(err, dagtask.ErrCycle) {
		t.Fatalf("expected ErrCycle, got %v", err)
	}
}

func ExampleNew() {
	d := dagtask.New(
		dagtask.Task{Key: "save", DependsOn: []string{"fetch"}, Run: func(ctx context.Context) error {
			fmt.Println("save")
			return nil
		}},
		dagtask.Task{Key: "fetch", Run: func(ctx context.Context) error {
			fmt.Println("fetch")
			return nil
		}},
	)
	_ = d.Execute(context.Background())
	// Output:
	// fetch
	// save
}
