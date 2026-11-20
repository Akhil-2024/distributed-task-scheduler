package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"task-scheduler/internal/redisclient"
)

func main() {
	ctx := context.Background()

	client, err := redisclient.NewClient(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	fmt.Println("Redis Connected Successfully!")

	key := "task-scheduler:test"

	// Store a value in Redis for 30 seconds.
	err = client.Set(ctx, key, "Hello from Go!", 30*time.Second).Err()
	if err != nil {
		log.Fatal(err)
	}

	// Read the stored value.
	value, err := client.Get(ctx, key).Result()
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println("Redis GET:", value)
}
