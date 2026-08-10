package main

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/aredoff/dagtask"
)

func main() {
	d := dagtask.New(
		dagtask.Task{Key: "a", DependsOn: []string{"b"}, Run: noop("a")},
		dagtask.Task{Key: "b", DependsOn: []string{"a"}, Run: noop("b")},
	)

	if err := d.Validate(); err != nil {
		if errors.Is(err, dagtask.ErrCycle) {
			fmt.Println("cycle detected:", err)
			return
		}
		log.Fatal(err)
	}

	log.Fatal("expected cycle error")
}

func noop(key string) dagtask.Func {
	return func(ctx context.Context) error {
		fmt.Println("task ran:", key)
		return nil
	}
}
