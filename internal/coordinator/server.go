package coordinator

import (
	"context"
	"errors"
	"time"

	membershipv1 "github.com/devmehtaa/distributed-computing-runtime/gen/membership/v1"
	"github.com/devmehtaa/distributed-computing-runtime/internal/membership"
)

type Server struct {
	membershipv1.UnimplementedMembershipServiceServer

	registry *membership.Registry
}

func NewServer(registry *membership.Registry) *Server {
	if registry == nil {
		panic("registry cannot be nil")
	}

	return &Server{
		registry: registry,
	}
}

func (s *Server) Register(
	ctx context.Context,
	req *membershipv1.WorkerInfo,
) (*membershipv1.RegisterResponse, error) {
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
			s.registry.DetectFailures()

		case <-ctx.Done():
			return
		}
	}
}
