package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	membershipv1 "github.com/devmehtaa/distributed-computing-runtime/gen/membership/v1"
	"github.com/devmehtaa/distributed-computing-runtime/internal/worker"
)

func main() {
	// Handle shutdown signals.

	hostname := "worker-1"

	if len(os.Args) > 1 {
		hostname = os.Args[1]
	}
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	// Connect to coordinator.
	connectCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	client, err := worker.NewClient(connectCtx, "localhost:50051")
	if err != nil {
		log.Fatalf("failed to create worker client: %v", err)
	}
	defer client.Close()

	// Register worker.
	info := &membershipv1.WorkerInfo{
		Hostname:  hostname,
		IpAddress: "127.0.0.1",
		CpuCores:  4,
		MemoryMb:  4096,
	}

	if err := client.Register(ctx, info); err != nil {
		log.Fatalf("worker registration failed: %v", err)
	}

	log.Printf("Worker registered successfully. ID: %s", client.WorkerID())

	// Start sending heartbeats.
	log.Println("Sending heartbeats every 3 seconds...")

	err = client.Run(ctx, 3*time.Second)
	if err != nil {
		log.Printf("Worker stopped unexpectedly: %v", err)
	}

	// Gracefully deregister.
	deregisterCtx, cancelDeregister := context.WithTimeout(
		context.Background(),
		3*time.Second,
	)
	defer cancelDeregister()

	if err := client.Deregister(deregisterCtx); err != nil {
		log.Printf("Deregistration failed: %v", err)
	}

	log.Println("Worker shutdown complete")
}
