package dagtask

import (
	"context"
	"time"

	"golang.org/x/sync/errgroup"
)

type ExecuteOption func(*executeConfig)

type executeConfig struct {
	concurrency int
	handler     EventHandler
}

func WithConcurrency(n int) ExecuteOption {
	return func(c *executeConfig) {
		c.concurrency = n
	}
}

func WithEventHandler(h EventHandler) ExecuteOption {
	return func(c *executeConfig) {
		c.handler = h
	}
}

func (d *DAG) Execute(ctx context.Context, opts ...ExecuteOption) error {
	if d.executed {
		return ErrAlreadyExecuted
	}
	if err := d.Validate(); err != nil {
		return err
	}
	d.executed = true

	cfg := executeConfig{}
	for _, opt := range opts {
		opt(&cfg)
	}

	done := make(map[string]chan struct{}, len(d.tasks))
	for key := range d.tasks {
		done[key] = make(chan struct{})
	}

	eg, ctx := errgroup.WithContext(ctx)

	var sem chan struct{}
	if cfg.concurrency > 0 {
		sem = make(chan struct{}, cfg.concurrency)
	}

	for _, task := range d.tasks {
		eg.Go(func() error {
			return runTask(ctx, task, done, cfg.handler, sem)
		})
	}

	return eg.Wait()
}

func runTask(
	ctx context.Context,
	task Task,
	done map[string]chan struct{},
	handler EventHandler,
	sem chan struct{},
) error {
	key := task.Key
	for _, dep := range task.DependsOn {
		select {
		case <-ctx.Done():
			emit(handler, Event{Type: TaskSkipped, Key: key})
			return ctx.Err()
		case <-done[dep]:
		}
	}

	if ctx.Err() != nil {
		emit(handler, Event{Type: TaskSkipped, Key: key})
		return ctx.Err()
	}

	if sem != nil {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			emit(handler, Event{Type: TaskSkipped, Key: key})
			return ctx.Err()
		}
		defer func() { <-sem }()
	}

	emit(handler, Event{Type: TaskStarted, Key: key})
	start := time.Now()

	err := invokeRun(ctx, task.Key, task.Run)
	duration := time.Since(start)

	if err != nil {
		emit(handler, Event{Type: TaskFailed, Key: key, Err: err, Duration: duration})
		return err
	}

	emit(handler, Event{Type: TaskSucceeded, Key: key, Duration: duration})
	close(done[key])
	return nil
}

func invokeRun(ctx context.Context, key string, run Func) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = &PanicError{Key: key, Val: v}
		}
	}()
	return run(ctx)
}

func emit(handler EventHandler, e Event) {
	if handler == nil {
		return
	}
	handler(e)
}
