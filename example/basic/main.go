package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/aredoff/dagtask"
)

func main() {
	var mu sync.Mutex
	order := make([]string, 0, 3)

	record := func(key string) dagtask.Func {
		return func(ctx context.Context) error {
			mu.Lock()
			order = append(order, key)
			mu.Unlock()
			time.Sleep(50 * time.Millisecond)
			fmt.Printf("task %s done\n", key)
			return nil
		}
	}

	d := dagtask.New(
		dagtask.Task{Key: "1", DependsOn: []string{"2"}, Run: record("1")},
		dagtask.Task{Key: "2", Run: record("2")},
		dagtask.Task{Key: "3", Run: record("3")},
	)

	if err := d.Execute(context.Background(), dagtask.WithEventHandler(func(e dagtask.Event) {
		fmt.Printf("[%s] %s\n", e.Key, e.Type)
	})); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("order: %v\n", order)
}
