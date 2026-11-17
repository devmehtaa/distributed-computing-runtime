package worker

import (
	"context"
	"fmt"
	"time"

	membershipv1 "github.com/devmehtaa/distributed-computing-runtime/gen/membership/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Client struct {
	conn   *grpc.ClientConn
	client membershipv1.MembershipServiceClient

	workerID string
}

func NewClient(ctx context.Context, address string) (*Client, error) {
	conn, err := grpc.DialContext(
		ctx,
		address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to coordinator: %w", err)
	}

	return &Client{
		conn:   conn,
		client: membershipv1.NewMembershipServiceClient(conn),
	}, nil
}

func (c *Client) Register(
	ctx context.Context,
	info *membershipv1.WorkerInfo,
) error {
	response, err := c.client.Register(ctx, info)
	if err != nil {
		return fmt.Errorf("registration failed: %w", err)
	}

	if !response.GetAccepted() {
		return fmt.Errorf("coordinator rejected registration")
	}

	c.workerID = response.GetWorkerId()

	return nil
}

func (c *Client) WorkerID() string {
	return c.workerID
}

func (c *Client) Run(ctx context.Context, interval time.Duration) error {
	if c.workerID == "" {
		return fmt.Errorf("worker must register before sending heartbeats")
	}

	if interval <= 0 {
		return fmt.Errorf("heartbeat interval must be positive")
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil

		case <-ticker.C:
			heartbeatCtx, cancel := context.WithTimeout(ctx, 2*time.Second)

			response, err := c.client.Heartbeat(
				heartbeatCtx,
				&membershipv1.HeartbeatRequest{
					WorkerId: c.workerID,
				},
			)

			cancel()

			if err != nil {
				return fmt.Errorf("heartbeat failed: %w", err)
			}

			if !response.GetAcknowledged() {
				return fmt.Errorf("coordinator no longer recognizes worker %s", c.workerID)
			}
		}
	}
}

func (c *Client) Deregister(ctx context.Context) error {
	if c.workerID == "" {
		return nil
	}

	response, err := c.client.Deregister(
		ctx,
		&membershipv1.DeregisterRequest{
			WorkerId: c.workerID,
		},
	)
	if err != nil {
		return fmt.Errorf("deregistration failed: %w", err)
	}

	if !response.GetSuccessful() {
		return fmt.Errorf("coordinator failed to deregister worker %s", c.workerID)
	}

	c.workerID = ""

	return nil
}

func (c *Client) Close() error {
	return c.conn.Close()
}
