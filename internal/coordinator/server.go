package coordinator

import (
	"context"
	"errors"
	"time"

	membershipv1 "github.com/devmehtaa/distributed-computing-runtime/gen/membership/v1"
	"github.com/devmehtaa/distributed-computing-runtime/internal/membership"
	"github.com/devmehtaa/distributed-computing-runtime/internal/scheduler"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	membershipv1.UnimplementedMembershipServiceServer

	registry  *membership.Registry
	scheduler *scheduler.Scheduler
	leader    Leader
}

// Leader is implemented by the Raft store. The interface keeps the regular
// single-node coordinator free of an HA dependency.
type Leader interface {
	IsLeader() bool
	LeaderAddress() string
}

func NewServer(registry *membership.Registry) *Server {
	return NewServerWithScheduler(registry, scheduler.NewScheduler())
}

// NewServerWithScheduler lets deployments inject a checkpointed scheduler or
// a scheduler guarded by an elected leader.
func NewServerWithScheduler(registry *membership.Registry, taskScheduler *scheduler.Scheduler) *Server {
	return NewServerWithSchedulerAndLeader(registry, taskScheduler, nil)
}

func NewServerWithSchedulerAndLeader(registry *membership.Registry, taskScheduler *scheduler.Scheduler, leader Leader) *Server {
	if registry == nil {
		panic("registry cannot be nil")
	}
	if taskScheduler == nil {
		panic("scheduler cannot be nil")
	}

	return &Server{
		registry:  registry,
		scheduler: taskScheduler,
		leader:    leader,
	}
}

func (s *Server) requireLeader() error {
	if s.leader == nil || s.leader.IsLeader() {
		return nil
	}
	return status.Errorf(codes.Unavailable, "coordinator is not leader; raft leader is %s", s.leader.LeaderAddress())
}

func (s *Server) Register(
	ctx context.Context,
	req *membershipv1.WorkerInfo,
) (*membershipv1.RegisterResponse, error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if req == nil {
		return nil, errors.New("worker info cannot be nil")
	}

	workerID := s.registry.Register(
		req.GetHostname(),
		req.GetIpAddress(),
		req.GetCpuCores(),
		req.GetMemoryMb(),
	)

	return &membershipv1.RegisterResponse{
		WorkerId: workerID,
		Accepted: true,
	}, nil
}

func (s *Server) Heartbeat(
	ctx context.Context,
	req *membershipv1.HeartbeatRequest,
) (*membershipv1.HeartbeatResponse, error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if req == nil {
		return nil, errors.New("heartbeat request cannot be nil")
	}

	acknowledged := s.registry.Heartbeat(req.GetWorkerId())

	return &membershipv1.HeartbeatResponse{
		Acknowledged: acknowledged,
	}, nil
}

func (s *Server) Deregister(
	ctx context.Context,
	req *membershipv1.DeregisterRequest,
) (*membershipv1.DeregisterResponse, error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if req == nil {
		return nil, errors.New("deregister request cannot be nil")
	}

	successful := s.registry.Deregister(req.GetWorkerId())

	return &membershipv1.DeregisterResponse{
		Successful: successful,
	}, nil
}

func (s *Server) ListWorkers(
	ctx context.Context,
	req *membershipv1.ListWorkersRequest,
) (*membershipv1.ListWorkersResponse, error) {

	workers := s.registry.ListWorkers()

	response := &membershipv1.ListWorkersResponse{
		Workers: make([]*membershipv1.Worker, 0, len(workers)),
	}

	for _, worker := range workers {
		load := s.scheduler.WorkerLoad(worker.ID)
		response.Workers = append(
			response.Workers,
			&membershipv1.Worker{
				Id:                     worker.ID,
				Hostname:               worker.Hostname,
				IpAddress:              worker.IP,
				CpuCores:               worker.CPUCores,
				MemoryMb:               worker.MemoryMB,
				Status:                 string(worker.Status),
				LastHeartbeatUnixMilli: worker.LastHeartbeat.UnixMilli(),
				UsedCpuCores:           load.CPUCores,
				UsedMemoryMb:           load.MemoryMB,
			},
		)
	}

	return response, nil
}

func (s *Server) RunFailureDetector(
	ctx context.Context,
	interval time.Duration,
) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			for _, workerID := range s.registry.DetectFailures() {
				s.scheduler.RequeueWorker(workerID)
			}
			s.scheduler.ExpireLeases(time.Now())

		case <-ctx.Done():
			return
		}
	}
}

func (s *Server) SubmitTask(
	ctx context.Context,
	req *membershipv1.SubmitTaskRequest,
) (*membershipv1.SubmitTaskResponse, error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}

	taskID, err := s.scheduler.SubmitWithAffinity(
		req.GetOperation(),
		req.GetNumbers(),
		scheduler.Resources{CPUCores: req.GetRequiredCpuCores(), MemoryMB: req.GetRequiredMemoryMb()},
		req.GetPreferredWorkerIds(),
	)

	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	return &membershipv1.SubmitTaskResponse{
		TaskId: taskID,
		Status: "PENDING",
	}, nil
}

func (s *Server) RequestTask(
	ctx context.Context,
	req *membershipv1.RequestTaskRequest,
) (*membershipv1.RequestTaskResponse, error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}

	// Only alive workers can receive tasks. The worker's declared capacity is
	// also supplied to the scheduler for load-aware placement/backpressure.
	var capacity scheduler.Resources

	for _, worker := range s.registry.ListWorkers() {
		if worker.ID == req.GetWorkerId() &&
			string(worker.Status) == "ALIVE" {
			capacity = scheduler.Resources{CPUCores: worker.CPUCores, MemoryMB: worker.MemoryMB}
			break
		}
	}

	if capacity.CPUCores == 0 {
		return nil, status.Error(
			codes.FailedPrecondition,
			"worker is not alive or does not exist",
		)
	}

	task, found := s.scheduler.AssignWithResources(req.GetWorkerId(), capacity)

	if !found {
		return &membershipv1.RequestTaskResponse{
			HasTask: false,
		}, nil
	}

	return &membershipv1.RequestTaskResponse{
		HasTask: true,
		Task: &membershipv1.Task{
			Id:               task.ID,
			Operation:        task.Operation,
			Numbers:          task.Numbers,
			RequiredCpuCores: task.Resources.CPUCores,
			RequiredMemoryMb: task.Resources.MemoryMB,
		},
	}, nil
}

func (s *Server) CompleteTask(
	ctx context.Context,
	req *membershipv1.CompleteTaskRequest,
) (*membershipv1.CompleteTaskResponse, error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}

	err := s.scheduler.Complete(
		req.GetWorkerId(),
		req.GetTaskId(),
		req.GetResult(),
		req.GetError(),
	)

	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	taskStatus := "COMPLETED"
	if req.GetError() != "" {
		taskStatus = "FAILED"
	}

	return &membershipv1.CompleteTaskResponse{
		Success: true,
		Status:  taskStatus,
	}, nil
}

func (s *Server) SubmitMapReduce(
	ctx context.Context,
	req *membershipv1.SubmitMapReduceRequest,
) (*membershipv1.SubmitMapReduceResponse, error) {
	if err := s.requireLeader(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "map/reduce request cannot be nil")
	}
	jobID, err := s.scheduler.SubmitMapReduce(req.GetNumbers(), int(req.GetPartitions()), req.GetMapOperation())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return &membershipv1.SubmitMapReduceResponse{JobId: jobID, Status: string(scheduler.JobRunning)}, nil
}

func (s *Server) GetJob(
	ctx context.Context,
	req *membershipv1.GetJobRequest,
) (*membershipv1.GetJobResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req == nil || req.GetJobId() == "" {
		return nil, status.Error(codes.InvalidArgument, "job ID is required")
	}
	job, found := s.scheduler.GetJob(req.GetJobId())
	if !found {
		return nil, status.Error(codes.NotFound, "job not found")
	}
	return &membershipv1.GetJobResponse{
		JobId: job.ID, Status: string(job.Status), Result: job.Result,
		Error: job.Error, TaskIds: job.TaskIDs,
	}, nil
}
