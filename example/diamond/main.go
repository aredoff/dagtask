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
	order := make([]string, 0, 4)

	record := func(key string) dagtask.Func {
		return func(ctx context.Context) error {
			time.Sleep(30 * time.Millisecond)
			mu.Lock()
			order = append(order, key)
			mu.Unlock()
			fmt.Printf("task %s done\n", key)
			return nil
		}
	}

	d := dagtask.New(
		dagtask.Task{Key: "D", DependsOn: []string{"B", "C"}, Run: record("D")},
		dagtask.Task{Key: "B", DependsOn: []string{"A"}, Run: record("B")},
		dagtask.Task{Key: "C", DependsOn: []string{"A"}, Run: record("C")},
		dagtask.Task{Key: "A", Run: record("A")},
	)

	if err := d.Execute(context.Background()); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("order: %v (A first, D last)\n", order)
}
