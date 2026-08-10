package main

import (
	"context"
	"fmt"
	"log"

	"github.com/aredoff/dagtask"
)

func main() {
	d := dagtask.New(
		dagtask.Task{Key: "save", DependsOn: []string{"transform"}, Run: step("save")},
		dagtask.Task{Key: "transform", DependsOn: []string{"fetch"}, Run: step("transform")},
		dagtask.Task{Key: "fetch", Run: step("fetch")},
	)

	if err := d.Execute(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func step(name string) dagtask.Func {
	return func(ctx context.Context) error {
		fmt.Println(name)
		return nil
	}
}
