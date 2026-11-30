package scheduler

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

var ErrNoSnapshot = errors.New("scheduler snapshot does not exist")

// Store allows the scheduler to be checkpointed without coupling it to a
// particular database. FileStore is useful locally; production deployments can
// replace it with a replicated implementation.
type Store interface {
	Load() (Snapshot, error)
	Save(Snapshot) error
}

type Snapshot struct {
	Tasks   []Task   `json:"tasks"`
	Jobs    []Job    `json:"jobs"`
	Pending []string `json:"pending"`
}

type FileStore struct{ path string }

func NewFileStore(path string) *FileStore { return &FileStore{path: path} }

// ReplicatedStore synchronously mirrors each checkpoint to two independent
// stores. It is a small, explicit durability primitive rather than a quorum
// protocol: pair it with a leader lease so only one coordinator writes.
type ReplicatedStore struct {
	primary Store
	replica Store
}

func NewReplicatedStore(primary, replica Store) *ReplicatedStore {
	return &ReplicatedStore{primary: primary, replica: replica}
}

func (s *ReplicatedStore) Load() (Snapshot, error) {
	snapshot, err := s.primary.Load()
	if err == nil || !errors.Is(err, ErrNoSnapshot) {
		return snapshot, err
	}
	return s.replica.Load()
}

func (s *ReplicatedStore) Save(snapshot Snapshot) error {
	if err := s.primary.Save(snapshot); err != nil {
		return err
	}
	return s.replica.Save(snapshot)
}

func (s *FileStore) Load() (Snapshot, error) {
	data, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return Snapshot{}, ErrNoSnapshot
	}
	if err != nil {
		return Snapshot{}, fmt.Errorf("read scheduler checkpoint: %w", err)
	}
	var snapshot Snapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return Snapshot{}, fmt.Errorf("decode scheduler checkpoint: %w", err)
	}
	return snapshot, nil
}

func (s *FileStore) Save(snapshot Snapshot) error {
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return fmt.Errorf("create checkpoint directory: %w", err)
	}
	data, err := json.Marshal(snapshot)
	if err != nil {
		return fmt.Errorf("encode scheduler checkpoint: %w", err)
	}
	temp, err := os.CreateTemp(filepath.Dir(s.path), ".scheduler-*.tmp")
	if err != nil {
		return fmt.Errorf("create checkpoint temp file: %w", err)
	}
	tempName := temp.Name()
	defer os.Remove(tempName)
	if _, err := temp.Write(data); err != nil {
		temp.Close()
		return fmt.Errorf("write scheduler checkpoint: %w", err)
	}
	if err := temp.Close(); err != nil {
		return fmt.Errorf("close scheduler checkpoint: %w", err)
	}
	if err := os.Rename(tempName, s.path); err != nil {
		return fmt.Errorf("replace scheduler checkpoint: %w", err)
	}
	return nil
}

func (s *Scheduler) snapshotLocked() Snapshot {
	snapshot := Snapshot{Pending: append([]string(nil), s.pending...)}
	for _, task := range s.tasks {
		snapshot.Tasks = append(snapshot.Tasks, *cloneTask(task))
	}
	for _, job := range s.jobs {
		copy := *job
		copy.TaskIDs = append([]string(nil), job.TaskIDs...)
		snapshot.Jobs = append(snapshot.Jobs, copy)
	}
	return snapshot
}

func (s *Scheduler) persistLocked() error {
	if s.store == nil {
		return nil
	}
	return s.store.Save(s.snapshotLocked())
}

func (s *Scheduler) restoreLocked(snapshot Snapshot) {
	for _, task := range snapshot.Tasks {
		copy := task
		if copy.Status == TaskRunning {
			copy.Status = TaskPending
			copy.AssignedWorker = ""
			copy.LeaseExpiresAt = time.Time{}
		}
		s.tasks[copy.ID] = cloneTask(&copy)
	}
	for _, job := range snapshot.Jobs {
		copy := job
		copy.TaskIDs = append([]string(nil), job.TaskIDs...)
		s.jobs[copy.ID] = &copy
	}
	for _, id := range snapshot.Pending {
		if task := s.tasks[id]; task != nil && task.Status == TaskPending {
			s.pending = append(s.pending, id)
		}
	}
	// A crashed coordinator can have running tasks absent from the old pending
	// list, so restore them explicitly.
	for id, task := range s.tasks {
		if task.Status == TaskPending && !contains(s.pending, id) {
			s.pending = append(s.pending, id)
		}
	}
}
