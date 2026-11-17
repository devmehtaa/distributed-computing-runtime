package main

import (
	"context"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	membershipv1 "github.com/devmehtaa/distributed-computing-runtime/gen/membership/v1"
	"github.com/devmehtaa/distributed-computing-runtime/internal/coordinator"
	"github.com/devmehtaa/distributed-computing-runtime/internal/membership"
	"google.golang.org/grpc"
)

func main() {
	// Initialize worker registry.
	registry := membership.NewRegistry(
		5*time.Second,
		10*time.Second,
	)

	// Initialize coordinator.
	server := coordinator.NewServer(registry)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go server.RunFailureDetector(ctx, 1*time.Second)

	// Create TCP listener.
	listener, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	// Initialize gRPC server.
	grpcServer := grpc.NewServer()

	membershipv1.RegisterMembershipServiceServer(
		grpcServer,
		server,
	)

	// Handle graceful shutdown.
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	// Periodically detect worker failures.
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				registry.DetectFailures()

			case <-ctx.Done():
				return
			}
		}
	}()

	// Start gRPC server.
	go func() {
		log.Println("Coordinator listening on :50051")

		if err := grpcServer.Serve(listener); err != nil {
			log.Printf("gRPC server stopped: %v", err)
			stop()
		}
	}()

	<-ctx.Done()

	log.Println("Shutting down coordinator...")

	grpcServer.GracefulStop()

	log.Println("Coordinator stopped")
}
