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

	// Heartbeats and task execution run independently. A cancelled process
	// exits both loops and deregisters below; a hard kill is detected by the
	// coordinator timeout and any leased tasks are reassigned.
	workerCtx, stopWorker := context.WithCancel(ctx)
	defer stopWorker()
	heartbeatErrors := make(chan error, 1)
	go func() { heartbeatErrors <- client.Run(workerCtx, 3*time.Second) }()

	log.Println("Worker ready; polling for tasks every 100ms")
	if err := client.RunTaskLoop(workerCtx, 100*time.Millisecond); err != nil && workerCtx.Err() == nil {
		log.Printf("Task loop stopped unexpectedly: %v", err)
		stopWorker()
	}
	if err := <-heartbeatErrors; err != nil && ctx.Err() == nil {
		log.Printf("Heartbeat loop stopped unexpectedly: %v", err)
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
