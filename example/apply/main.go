package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/aredoff/dagtask"
)

type registry struct {
	mu     sync.Mutex
	loaded map[string]bool
}

func newRegistry() *registry {
	return &registry{loaded: make(map[string]bool)}
}

func (r *registry) load(name string, deps ...string) dagtask.Func {
	return func(ctx context.Context) error {
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, dep := range deps {
			if !r.loaded[dep] {
				return fmt.Errorf("module %q requires %q", name, dep)
			}
		}
		time.Sleep(20 * time.Millisecond)
		r.loaded[name] = true
		fmt.Println("loaded:", name)
		return nil
	}
}

func main() {
	reg := newRegistry()

	d := dagtask.New(
		dagtask.Task{Key: "load:reports", DependsOn: []string{"load:auth"}, Run: reg.load("reports", "auth")},
		dagtask.Task{Key: "load:billing", DependsOn: []string{"load:auth"}, Run: reg.load("billing", "auth")},
		dagtask.Task{Key: "load:auth", DependsOn: []string{"load:core"}, Run: reg.load("auth", "core")},
		dagtask.Task{Key: "load:core", Run: reg.load("core")},
	)

	if err := d.Validate(); err != nil {
		log.Fatal(err)
	}

	if err := d.Execute(context.Background(),
		dagtask.WithConcurrency(2),
		dagtask.WithEventHandler(func(e dagtask.Event) {
			fmt.Printf("event task=%s type=%s duration=%s\n", e.Key, e.Type, e.Duration)
		}),
	); err != nil {
		log.Fatal(err)
	}

	reg.mu.Lock()
	defer reg.mu.Unlock()
	fmt.Printf("final loaded: %v\n", reg.loaded)
}
