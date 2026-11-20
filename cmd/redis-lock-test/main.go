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

	key := fmt.Sprintf("test-job-%d", time.Now().UnixNano())

	lock1, acquired1, err := redisclient.TryLock(
		ctx, client, key, 30*time.Second,
	)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("Worker 1 acquired:", acquired1)

	_, acquired2, err := redisclient.TryLock(
		ctx, client, key, 30*time.Second,
	)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("Worker 2 acquired:", acquired2)

	if err := lock1.Unlock(ctx); err != nil {
		log.Fatal(err)
	}
	fmt.Println("Worker 1 released lock")

	lock3, acquired3, err := redisclient.TryLock(
		ctx, client, key, 30*time.Second,
	)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("Worker 2 retry acquired:", acquired3)

	if acquired3 {
		if err := lock3.Unlock(ctx); err != nil {
			log.Fatal(err)
		}
	}
}
