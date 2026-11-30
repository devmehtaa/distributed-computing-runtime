package scheduler

import (
	"testing"
	"time"
)

func TestRequeueFailedWorkerAndRejectStaleCompletion(t *testing.T) {
	s := NewSchedulerWithOptions(time.Second, 3)
	id, err := s.Submit("SUM", []int64{1, 2, 3})
	if err != nil {
		t.Fatal(err)
	}

	first, ok := s.Assign("worker-a")
	if !ok || first.ID != id {
		t.Fatal("expected task to be assigned to worker-a")
	}
	if got := s.RequeueWorker("worker-a"); got != 1 {
		t.Fatalf("expected one requeued task, got %d", got)
	}
	second, ok := s.Assign("worker-b")
	if !ok || second.ID != id {
		t.Fatal("expected task to be reassigned to worker-b")
	}
	if err := s.Complete("worker-a", id, 6, ""); err == nil {
		t.Fatal("stale worker must not complete reassigned task")
	}
	if err := s.Complete("worker-b", id, 6, ""); err != nil {
		t.Fatalf("complete reassigned task: %v", err)
	}
	task, ok := s.Get(id)
	if !ok || task.Status != TaskCompleted || task.Result != 6 {
		t.Fatalf("unexpected final task: %+v", task)
	}
}

func TestExpiredLeaseIsRetried(t *testing.T) {
	s := NewSchedulerWithOptions(10*time.Millisecond, 2)
	id, err := s.Submit("SUM", []int64{1})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := s.Assign("worker-a"); !ok {
		t.Fatal("expected assignment")
	}
	if got := s.ExpireLeases(time.Now().Add(time.Second)); got != 1 {
		t.Fatalf("expected one expired lease, got %d", got)
	}
	if task, ok := s.Assign("worker-b"); !ok || task.ID != id || task.Attempts != 2 {
		t.Fatalf("expected second assignment, got %+v, %v", task, ok)
	}
}

func TestCapacityAndDataAffinity(t *testing.T) {
	s := NewSchedulerWithOptions(time.Second, 3)
	id, err := s.SubmitWithAffinity("SUM", []int64{1}, Resources{CPUCores: 2, MemoryMB: 128}, []string{"local"})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := s.AssignWithResources("small", Resources{CPUCores: 1, MemoryMB: 1024}); ok {
		t.Fatal("insufficient CPU capacity must apply backpressure")
	}
	task, ok := s.AssignWithResources("local", Resources{CPUCores: 2, MemoryMB: 128})
	if !ok || task.ID != id {
		t.Fatalf("expected local worker to receive task, got %+v", task)
	}
}

func TestMapReduceCompletesAfterAllPartitions(t *testing.T) {
	s := NewSchedulerWithOptions(time.Second, 3)
	jobID, err := s.SubmitMapReduce([]int64{1, 2, 3, 4}, 2, "MAP_SQUARE")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		task, ok := s.Assign("mapper")
		if !ok || task.Operation != "MAP_SQUARE" {
			t.Fatalf("expected mapper task, got %+v", task)
		}
		var mapped int64
		for _, n := range task.Numbers {
			mapped += n * n
		}
		if err := s.Complete("mapper", task.ID, mapped, ""); err != nil {
			t.Fatal(err)
		}
	}
	reduce, ok := s.Assign("reducer")
	if !ok || reduce.Operation != "REDUCE_SUM" {
		t.Fatalf("expected released reducer, got %+v", reduce)
	}
	if err := s.Complete("reducer", reduce.ID, reduce.Numbers[0]+reduce.Numbers[1], ""); err != nil {
		t.Fatal(err)
	}
	job, ok := s.GetJob(jobID)
	if !ok || job.Status != JobCompleted || job.Result != 30 {
		t.Fatalf("unexpected job: %+v", job)
	}
}

func TestPersistentSchedulerRecoversLeasedTask(t *testing.T) {
	path := t.TempDir() + "/scheduler.json"
	first, err := NewPersistentScheduler(path, time.Second, 3, 10)
	if err != nil {
		t.Fatal(err)
	}
	id, err := first.Submit("SUM", []int64{7})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := first.Assign("lost-worker"); !ok {
		t.Fatal("expected initial lease")
	}
	recovered, err := NewPersistentScheduler(path, time.Second, 3, 10)
	if err != nil {
		t.Fatal(err)
	}
	task, ok := recovered.Assign("replacement")
	if !ok || task.ID != id {
		t.Fatalf("expected recovered task, got %+v", task)
	}
}
