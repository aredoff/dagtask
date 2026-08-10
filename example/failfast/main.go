package main

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/aredoff/dagtask"
)

func main() {
	wantErr := errors.New("upstream failed")

	d := dagtask.New(
		dagtask.Task{
			Key:       "downstream",
			DependsOn: []string{"upstream"},
			Run: func(ctx context.Context) error {
				fmt.Println("downstream ran (unexpected)")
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

	err := d.Execute(context.Background(), dagtask.WithEventHandler(func(e dagtask.Event) {
		fmt.Printf("[%s] %s", e.Key, e.Type)
		if e.Err != nil {
			fmt.Printf(" err=%v", e.Err)
		}
		fmt.Println()
	}))

	if !errors.Is(err, wantErr) {
		log.Fatalf("expected upstream error, got %v", err)
	}
	fmt.Println("execute stopped on first error")
}
