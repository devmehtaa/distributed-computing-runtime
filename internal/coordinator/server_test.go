package coordinator

import (
	"context"
	"net"
	"testing"
	"time"

	membershipv1 "github.com/devmehtaa/distributed-computing-runtime/gen/membership/v1"
	"github.com/devmehtaa/distributed-computing-runtime/internal/membership"
	workerclient "github.com/devmehtaa/distributed-computing-runtime/internal/worker"
	"google.golang.org/grpc"
)

func TestDeadWorkerIsVisibleAndItsTaskIsReassigned(t *testing.T) {
	registry := membership.NewRegistry(15*time.Millisecond, 35*time.Millisecond)
	server := NewServer(registry)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go server.RunFailureDetector(ctx, 5*time.Millisecond)

	first, err := server.Register(ctx, &membershipv1.WorkerInfo{Hostname: "worker-one", CpuCores: 1})
	if err != nil {
		t.Fatal(err)
	}
	submitted, err := server.SubmitTask(ctx, &membershipv1.SubmitTaskRequest{Operation: "SUM", Numbers: []int64{4, 5}})
	if err != nil {
		t.Fatal(err)
	}
	assigned, err := server.RequestTask(ctx, &membershipv1.RequestTaskRequest{WorkerId: first.GetWorkerId()})
	if err != nil || !assigned.GetHasTask() {
		t.Fatalf("first assignment = %+v, %v", assigned, err)
	}

	// Simulate a hard kill: the worker sends neither a heartbeat nor a
	// deregistration request. The detector must expose it as DEAD and reclaim
	// its leased task.
	time.Sleep(80 * time.Millisecond)
	workers, err := server.ListWorkers(ctx, &membershipv1.ListWorkersRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(workers.GetWorkers()) != 1 || workers.GetWorkers()[0].GetStatus() != "DEAD" {
		t.Fatalf("expected one dead worker, got %+v", workers.GetWorkers())
	}

	second, err := server.Register(ctx, &membershipv1.WorkerInfo{Hostname: "worker-two", CpuCores: 1})
	if err != nil {
		t.Fatal(err)
	}
	reassigned, err := server.RequestTask(ctx, &membershipv1.RequestTaskRequest{WorkerId: second.GetWorkerId()})
	if err != nil || !reassigned.GetHasTask() || reassigned.GetTask().GetId() != submitted.GetTaskId() {
		t.Fatalf("reassignment = %+v, %v", reassigned, err)
	}
	if _, err = server.CompleteTask(ctx, &membershipv1.CompleteTaskRequest{
		WorkerId: second.GetWorkerId(), TaskId: submitted.GetTaskId(), Result: 9,
	}); err != nil {
		t.Fatal(err)
	}
}

func TestThreeWorkersCompleteOneHundredIndependentTasks(t *testing.T) {
	registry := membership.NewRegistry(time.Second, 2*time.Second)
	server := NewServer(registry)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcServer := grpc.NewServer()
	membershipv1.RegisterMembershipServiceServer(grpcServer, server)
	go grpcServer.Serve(listener)
	defer grpcServer.Stop()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clients := make([]*workerclient.Client, 0, 3)
	for _, hostname := range []string{"worker-one", "worker-two", "worker-three"} {
		client, err := workerclient.NewClient(ctx, listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		if err := client.Register(ctx, &membershipv1.WorkerInfo{Hostname: hostname, CpuCores: 1}); err != nil {
			t.Fatal(err)
		}
		clients = append(clients, client)
		go func(c *workerclient.Client) { _ = c.Run(ctx, 50*time.Millisecond) }(client)
		go func(c *workerclient.Client) { _ = c.RunTaskLoop(ctx, time.Millisecond) }(client)
	}

	ids := make([]string, 0, 100)
	for i := 0; i < 100; i++ {
		response, err := server.SubmitTask(ctx, &membershipv1.SubmitTaskRequest{Operation: "SUM", Numbers: []int64{int64(i), 1}})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, response.GetTaskId())
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		complete := true
		for _, id := range ids {
			task, ok := server.scheduler.Get(id)
			if !ok || task.Status != "COMPLETED" {
				complete = false
				break
			}
		}
		if complete {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("100 tasks did not complete before deadline")
}

func TestMapReduceJobAPI(t *testing.T) {
	registry := membership.NewRegistry(time.Second, 2*time.Second)
	server := NewServer(registry)
	ctx := context.Background()
	worker, err := server.Register(ctx, &membershipv1.WorkerInfo{Hostname: "worker", CpuCores: 2, MemoryMb: 1024})
	if err != nil {
		t.Fatal(err)
	}
	job, err := server.SubmitMapReduce(ctx, &membershipv1.SubmitMapReduceRequest{Numbers: []int64{1, 2, 3, 4}, Partitions: 2, MapOperation: "MAP_SQUARE"})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		task, err := server.RequestTask(ctx, &membershipv1.RequestTaskRequest{WorkerId: worker.GetWorkerId()})
		if err != nil || !task.GetHasTask() {
			t.Fatalf("request mapper: %+v, %v", task, err)
		}
		var result int64
		for _, n := range task.GetTask().GetNumbers() {
			result += n * n
		}
		if _, err := server.CompleteTask(ctx, &membershipv1.CompleteTaskRequest{WorkerId: worker.GetWorkerId(), TaskId: task.GetTask().GetId(), Result: result}); err != nil {
			t.Fatal(err)
		}
	}
	reduce, err := server.RequestTask(ctx, &membershipv1.RequestTaskRequest{WorkerId: worker.GetWorkerId()})
	if err != nil || !reduce.GetHasTask() || reduce.GetTask().GetOperation() != "REDUCE_SUM" {
		t.Fatalf("request reducer: %+v, %v", reduce, err)
	}
	if _, err := server.CompleteTask(ctx, &membershipv1.CompleteTaskRequest{WorkerId: worker.GetWorkerId(), TaskId: reduce.GetTask().GetId(), Result: 30}); err != nil {
		t.Fatal(err)
	}
	status, err := server.GetJob(ctx, &membershipv1.GetJobRequest{JobId: job.GetJobId()})
	if err != nil || status.GetStatus() != "COMPLETED" || status.GetResult() != 30 {
		t.Fatalf("job status: %+v, %v", status, err)
	}
}
