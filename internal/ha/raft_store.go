// Package ha provides a real Raft-backed scheduler Store. Every accepted
// scheduler snapshot is committed through a quorum before the coordinator RPC
// returns, allowing another coordinator to restore the same job state.
package ha

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/devmehtaa/distributed-computing-runtime/internal/scheduler"
	"github.com/hashicorp/raft"
	boltdb "github.com/hashicorp/raft-boltdb/v2"
)

type RaftConfig struct {
	NodeID    string
	BindAddr  string
	DataDir   string
	Bootstrap bool
}

type RaftStore struct {
	raft *raft.Raft
	fsm  *snapshotFSM
	bolt *boltdb.BoltStore
}

func NewRaftStore(cfg RaftConfig) (*RaftStore, error) {
	if cfg.NodeID == "" || cfg.BindAddr == "" || cfg.DataDir == "" {
		return nil, errors.New("raft node ID, bind address, and data directory are required")
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create raft data directory: %w", err)
	}
	store, err := boltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft.db"))
	if err != nil {
		return nil, err
	}
	snapshots, err := raft.NewFileSnapshotStore(cfg.DataDir, 2, os.Stderr)
	if err != nil {
		return nil, err
	}
	address, err := net.ResolveTCPAddr("tcp", cfg.BindAddr)
	if err != nil {
		return nil, err
	}
	transport, err := raft.NewTCPTransport(cfg.BindAddr, address, 3, 10*time.Second, os.Stderr)
	if err != nil {
		return nil, err
	}
	raftCfg := raft.DefaultConfig()
	raftCfg.LocalID = raft.ServerID(cfg.NodeID)
	fsm := &snapshotFSM{}
	node, err := raft.NewRaft(raftCfg, fsm, store, store, snapshots, transport)
	if err != nil {
		return nil, err
	}
	if cfg.Bootstrap {
		exists, err := raft.HasExistingState(store, store, snapshots)
		if err != nil {
			return nil, err
		}
		if !exists {
			future := node.BootstrapCluster(raft.Configuration{Servers: []raft.Server{{ID: raft.ServerID(cfg.NodeID), Address: transport.LocalAddr()}}})
			if err := future.Error(); err != nil && !errors.Is(err, raft.ErrCantBootstrap) {
				return nil, err
			}
		}
	}
	return &RaftStore{raft: node, fsm: fsm, bolt: store}, nil
}

func (s *RaftStore) Save(snapshot scheduler.Snapshot) error {
	data, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}
	future := s.raft.Apply(data, 10*time.Second)
	return future.Error()
}

func (s *RaftStore) Load() (scheduler.Snapshot, error) { return s.fsm.load() }
func (s *RaftStore) IsLeader() bool                    { return s.raft.State() == raft.Leader }
func (s *RaftStore) LeaderAddress() string             { return string(s.raft.Leader()) }
func (s *RaftStore) AddVoter(id, address string) error {
	return s.raft.AddVoter(raft.ServerID(id), raft.ServerAddress(address), 0, 10*time.Second).Error()
}
func (s *RaftStore) Close() error {
	if err := s.raft.Shutdown().Error(); err != nil {
		return err
	}
	return s.bolt.Close()
}

type snapshotFSM struct {
	mu          sync.RWMutex
	snapshot    scheduler.Snapshot
	initialized bool
}

func (f *snapshotFSM) Apply(log *raft.Log) interface{} {
	var snapshot scheduler.Snapshot
	if err := json.Unmarshal(log.Data, &snapshot); err != nil {
		return err
	}
	f.mu.Lock()
	f.snapshot = snapshot
	f.initialized = true
	f.mu.Unlock()
	return nil
}
func (f *snapshotFSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	data, err := json.Marshal(f.snapshot)
	return fsmSnapshot{data: data}, err
}
func (f *snapshotFSM) Restore(reader io.ReadCloser) error {
	defer reader.Close()
	data, err := io.ReadAll(reader)
	if err != nil {
		return err
	}
	var snapshot scheduler.Snapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return err
	}
	f.mu.Lock()
	f.snapshot = snapshot
	f.initialized = true
	f.mu.Unlock()
	return nil
}
func (f *snapshotFSM) load() (scheduler.Snapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if !f.initialized {
		return scheduler.Snapshot{}, scheduler.ErrNoSnapshot
	}
	data, _ := json.Marshal(f.snapshot)
	var copy scheduler.Snapshot
	_ = json.Unmarshal(data, &copy)
	return copy, nil
}

type fsmSnapshot struct{ data []byte }

func (s fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s.data); err != nil {
		sink.Cancel()
		return err
	}
	return sink.Close()
}
func (s fsmSnapshot) Release() {}

var _ scheduler.Store = (*RaftStore)(nil)
