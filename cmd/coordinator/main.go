package main

import (
	"context"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	membershipv1 "github.com/devmehtaa/distributed-computing-runtime/gen/membership/v1"
	"github.com/devmehtaa/distributed-computing-runtime/internal/coordinator"
	"github.com/devmehtaa/distributed-computing-runtime/internal/gossip"
	"github.com/devmehtaa/distributed-computing-runtime/internal/ha"
	"github.com/devmehtaa/distributed-computing-runtime/internal/membership"
	"github.com/devmehtaa/distributed-computing-runtime/internal/scheduler"
	"google.golang.org/grpc"
)

func main() {
	if gossipBind := os.Getenv("DCR_GOSSIP_BIND"); gossipBind != "" {
		cluster, err := gossip.New(gossip.Config{
			Name: os.Getenv("DCR_GOSSIP_NAME"), BindAddr: gossipBind,
			Join: strings.Split(os.Getenv("DCR_GOSSIP_JOIN"), ","),
		})
		if err != nil {
			log.Fatalf("failed to start gossip: %v", err)
		}
		defer cluster.Close()
		log.Printf("Gossip started with %d known coordinator peer(s)", len(cluster.Members()))
	}
	// Initialize worker registry.
	registry := membership.NewRegistry(
		5*time.Second,
		10*time.Second,
	)

	// A configured state path checkpoints task/job state after every mutation.
	// This makes a restarted coordinator reclaim interrupted task leases.
	taskScheduler := scheduler.NewScheduler()
	var leader coordinator.Leader
	if raftNodeID := os.Getenv("DCR_RAFT_NODE_ID"); raftNodeID != "" {
		raftStore, err := ha.NewRaftStore(ha.RaftConfig{
			NodeID: raftNodeID, BindAddr: os.Getenv("DCR_RAFT_BIND"), DataDir: os.Getenv("DCR_RAFT_DATA_DIR"), Bootstrap: os.Getenv("DCR_RAFT_BOOTSTRAP") == "true",
		})
		if err != nil {
			log.Fatalf("failed to initialize raft: %v", err)
		}
		defer raftStore.Close()
		leader = raftStore
		var restoreErr error
		taskScheduler, restoreErr = scheduler.NewSchedulerWithStore(raftStore, 15*time.Second, 3, 10_000)
		if restoreErr != nil {
			log.Fatalf("failed to restore raft scheduler state: %v", restoreErr)
		}
	}
	if statePath := os.Getenv("DCR_STATE_PATH"); statePath != "" {
		if leader != nil {
			log.Fatal("DCR_STATE_PATH and DCR_RAFT_NODE_ID cannot be used together")
		}
		var err error
		store := scheduler.Store(scheduler.NewFileStore(statePath))
		if replicaPath := os.Getenv("DCR_REPLICA_STATE_PATH"); replicaPath != "" {
			store = scheduler.NewReplicatedStore(store, scheduler.NewFileStore(replicaPath))
		}
		taskScheduler, err = scheduler.NewSchedulerWithStore(store, 15*time.Second, 3, 10_000)
		if err != nil {
			log.Fatalf("failed to restore scheduler state: %v", err)
		}
	}
	server := coordinator.NewServerWithSchedulerAndLeader(registry, taskScheduler, leader)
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
