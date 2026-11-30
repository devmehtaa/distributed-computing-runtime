// Package scheduler owns task, job, lease, capacity, and dependency state.
package scheduler

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sync"
	"time"
)

type TaskStatus string

const (
	TaskBlocked   TaskStatus = "BLOCKED"
	TaskPending   TaskStatus = "PENDING"
	TaskRunning   TaskStatus = "RUNNING"
	TaskCompleted TaskStatus = "COMPLETED"
	TaskFailed    TaskStatus = "FAILED"
)

type JobStatus string

const (
	JobRunning   JobStatus = "RUNNING"
	JobCompleted JobStatus = "COMPLETED"
	JobFailed    JobStatus = "FAILED"
)

// Resources are coarse grained: every task reserves CPU and memory until it
// completes or its lease expires.
type Resources struct {
	CPUCores int32 `json:"cpu_cores"`
	MemoryMB int64 `json:"memory_mb"`
}

func (r Resources) normalized() Resources {
	if r.CPUCores < 1 {
		r.CPUCores = 1
	}
	if r.MemoryMB < 1 {
		r.MemoryMB = 64
	}
	return r
}

type Task struct {
	ID               string     `json:"id"`
	JobID            string     `json:"job_id,omitempty"`
	Operation        string     `json:"operation"`
	Numbers          []int64    `json:"numbers"`
	Status           TaskStatus `json:"status"`
	Result           int64      `json:"result"`
	Error            string     `json:"error,omitempty"`
	AssignedWorker   string     `json:"assigned_worker,omitempty"`
	LeaseExpiresAt   time.Time  `json:"lease_expires_at,omitempty"`
	Attempts         int        `json:"attempts"`
	Resources        Resources  `json:"resources"`
	Dependencies     []string   `json:"dependencies,omitempty"`
	PreferredWorkers []string   `json:"preferred_workers,omitempty"`
}

type Job struct {
	ID        string    `json:"id"`
	TaskIDs   []string  `json:"task_ids"`
	FinalTask string    `json:"final_task"`
	Status    JobStatus `json:"status"`
	Result    int64     `json:"result"`
	Error     string    `json:"error,omitempty"`
}
type workerLoad struct {
	CPUUsed int32
	MemUsed int64
}

type Scheduler struct {
	mu            sync.Mutex
	tasks         map[string]*Task
	jobs          map[string]*Job
	pending       []string
	loads         map[string]workerLoad
	leaseDuration time.Duration
	maxAttempts   int
	maxPending    int
	store         Store
}

func NewScheduler() *Scheduler { return NewSchedulerWithOptions(15*time.Second, 3) }
func NewSchedulerWithOptions(leaseDuration time.Duration, maxAttempts int) *Scheduler {
	return newScheduler(leaseDuration, maxAttempts, 10_000, nil)
}
func newScheduler(leaseDuration time.Duration, maxAttempts, maxPending int, store Store) *Scheduler {
	if leaseDuration <= 0 || maxAttempts <= 0 || maxPending <= 0 {
		panic("invalid scheduler options")
	}
	return &Scheduler{tasks: make(map[string]*Task), jobs: make(map[string]*Job), loads: make(map[string]workerLoad), leaseDuration: leaseDuration, maxAttempts: maxAttempts, maxPending: maxPending, store: store}
}

// NewPersistentScheduler reloads a checkpoint. Any task that was running when
// the old coordinator exited is made pending again for safe reassignment.
func NewPersistentScheduler(path string, leaseDuration time.Duration, maxAttempts, maxPending int) (*Scheduler, error) {
	return NewSchedulerWithStore(NewFileStore(path), leaseDuration, maxAttempts, maxPending)
}

func NewSchedulerWithStore(store Store, leaseDuration time.Duration, maxAttempts, maxPending int) (*Scheduler, error) {
	if store == nil {
		return nil, errors.New("scheduler store cannot be nil")
	}
	s := newScheduler(leaseDuration, maxAttempts, maxPending, store)
	snapshot, err := store.Load()
	if errors.Is(err, ErrNoSnapshot) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	s.restoreLocked(snapshot)
	return s, nil
}

func generateID() (string, error) {
	bytes := make([]byte, 16)
	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}
	return hex.EncodeToString(bytes), nil
}
func validOperation(op string) bool {
	return op == "SUM" || op == "MAP_IDENTITY" || op == "MAP_SQUARE" || op == "REDUCE_SUM"
}

// Submit adds one independent task and applies bounded-queue backpressure.
func (s *Scheduler) Submit(operation string, numbers []int64) (string, error) {
	return s.submit(operation, numbers, Resources{}, nil, nil, "")
}
func (s *Scheduler) SubmitWithAffinity(operation string, numbers []int64, resources Resources, preferredWorkers []string) (string, error) {
	return s.submit(operation, numbers, resources, preferredWorkers, nil, "")
}
func (s *Scheduler) submit(operation string, numbers []int64, resources Resources, preferred, dependencies []string, jobID string) (string, error) {
	if !validOperation(operation) {
		return "", errors.New("unsupported operation")
	}
	if len(numbers) == 0 && len(dependencies) == 0 {
		return "", errors.New("task requires numbers or dependencies")
	}
	id, err := generateID()
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending) >= s.maxPending {
		return "", errors.New("scheduler backpressure: pending queue is full")
	}
	state := TaskPending
	if len(dependencies) > 0 {
		state = TaskBlocked
	}
	task := &Task{ID: id, JobID: jobID, Operation: operation, Numbers: append([]int64(nil), numbers...), Status: state, Resources: resources.normalized(), Dependencies: append([]string(nil), dependencies...), PreferredWorkers: append([]string(nil), preferred...)}
	s.tasks[id] = task
	if state == TaskPending {
		s.pending = append(s.pending, id)
	}
	if err := s.persistLocked(); err != nil {
		delete(s.tasks, id)
		return "", err
	}
	return id, nil
}

// SubmitMapReduce partitions numeric input, stores mapper results as
// coordinator-managed intermediate data, and releases a reducer only once all
// mappers complete.
func (s *Scheduler) SubmitMapReduce(numbers []int64, partitions int, mapOperation string) (string, error) {
	if len(numbers) == 0 || partitions < 1 {
		return "", errors.New("map/reduce requires input and at least one partition")
	}
	if mapOperation != "MAP_IDENTITY" && mapOperation != "MAP_SQUARE" {
		return "", errors.New("unsupported map operation")
	}
	if partitions > len(numbers) {
		partitions = len(numbers)
	}
	jobID, err := generateID()
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending)+partitions > s.maxPending {
		return "", errors.New("scheduler backpressure: pending queue is full")
	}
	job := &Job{ID: jobID, Status: JobRunning}
	dependencies := make([]string, 0, partitions)
	chunkSize := (len(numbers) + partitions - 1) / partitions
	for start := 0; start < len(numbers); start += chunkSize {
		end := start + chunkSize
		if end > len(numbers) {
			end = len(numbers)
		}
		id, err := generateID()
		if err != nil {
			return "", err
		}
		s.tasks[id] = &Task{ID: id, JobID: jobID, Operation: mapOperation, Numbers: append([]int64(nil), numbers[start:end]...), Status: TaskPending, Resources: Resources{}.normalized()}
		s.pending = append(s.pending, id)
		job.TaskIDs = append(job.TaskIDs, id)
		dependencies = append(dependencies, id)
	}
	reduceID, err := generateID()
	if err != nil {
		return "", err
	}
	s.tasks[reduceID] = &Task{ID: reduceID, JobID: jobID, Operation: "REDUCE_SUM", Status: TaskBlocked, Resources: Resources{}.normalized(), Dependencies: dependencies}
	job.TaskIDs = append(job.TaskIDs, reduceID)
	job.FinalTask = reduceID
	s.jobs[jobID] = job
	if err := s.persistLocked(); err != nil {
		return "", err
	}
	return jobID, nil
}

// AssignWithResources performs capacity-aware pull scheduling. An idle worker
// naturally steals eligible work; locality preferences are chosen first.
func (s *Scheduler) AssignWithResources(workerID string, capacity Resources) (*Task, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	capacity = capacity.normalized()
	load := s.loads[workerID]
	index := s.findAssignableLocked(workerID, capacity, load, true)
	if index < 0 {
		index = s.findAssignableLocked(workerID, capacity, load, false)
	}
	if index < 0 {
		return nil, false
	}
	id := s.pending[index]
	s.pending = append(s.pending[:index], s.pending[index+1:]...)
	task := s.tasks[id]
	task.Status = TaskRunning
	task.AssignedWorker = workerID
	task.LeaseExpiresAt = time.Now().Add(s.leaseDuration)
	task.Attempts++
	load.CPUUsed += task.Resources.CPUCores
	load.MemUsed += task.Resources.MemoryMB
	s.loads[workerID] = load
	if err := s.persistLocked(); err != nil {
		s.requeueLocked(task)
		return nil, false
	}
	return cloneTask(task), true
}
func (s *Scheduler) Assign(workerID string) (*Task, bool) {
	return s.AssignWithResources(workerID, Resources{CPUCores: 1, MemoryMB: 64})
}
func (s *Scheduler) findAssignableLocked(workerID string, cap Resources, load workerLoad, localityOnly bool) int {
	for i, id := range s.pending {
		task := s.tasks[id]
		if localityOnly && !prefers(task.PreferredWorkers, workerID) {
			continue
		}
		if load.CPUUsed+task.Resources.CPUCores <= cap.CPUCores && load.MemUsed+task.Resources.MemoryMB <= cap.MemoryMB {
			return i
		}
	}
	return -1
}
func prefers(workers []string, workerID string) bool {
	for _, id := range workers {
		if id == workerID {
			return true
		}
	}
	return false
}

func (s *Scheduler) Complete(workerID, taskID string, result int64, taskError string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	task, ok := s.tasks[taskID]
	if !ok {
		return errors.New("task not found")
	}
	if task.Status != TaskRunning {
		if task.Status == TaskCompleted && task.AssignedWorker == workerID {
			return nil
		}
		return errors.New("task is not running")
	}
	if task.AssignedWorker != workerID {
		return errors.New("task assigned to another worker")
	}
	s.releaseLoadLocked(task)
	if taskError != "" {
		task.Status = TaskFailed
		task.Error = taskError
		task.LeaseExpiresAt = time.Time{}
		s.updateJobLocked(task.JobID)
		return s.persistLocked()
	}
	task.Result = result
	task.Status = TaskCompleted
	task.LeaseExpiresAt = time.Time{}
	s.releaseDependentsLocked(task.ID)
	s.updateJobLocked(task.JobID)
	return s.persistLocked()
}
func (s *Scheduler) releaseDependentsLocked(completedID string) {
	for _, task := range s.tasks {
		if task.Status != TaskBlocked || !contains(task.Dependencies, completedID) {
			continue
		}
		done := true
		values := make([]int64, 0, len(task.Dependencies))
		for _, dependency := range task.Dependencies {
			dep := s.tasks[dependency]
			if dep == nil || dep.Status != TaskCompleted {
				done = false
				break
			}
			values = append(values, dep.Result)
		}
		if done {
			task.Numbers = values
			task.Status = TaskPending
			s.pending = append(s.pending, task.ID)
		}
	}
}
func contains(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}
func (s *Scheduler) releaseLoadLocked(task *Task) {
	load := s.loads[task.AssignedWorker]
	load.CPUUsed -= task.Resources.CPUCores
	load.MemUsed -= task.Resources.MemoryMB
	if load.CPUUsed < 0 {
		load.CPUUsed = 0
	}
	if load.MemUsed < 0 {
		load.MemUsed = 0
	}
	s.loads[task.AssignedWorker] = load
}
func (s *Scheduler) RequeueWorker(workerID string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	for _, task := range s.tasks {
		if task.Status == TaskRunning && task.AssignedWorker == workerID {
			s.requeueLocked(task)
			count++
		}
	}
	_ = s.persistLocked()
	return count
}
func (s *Scheduler) ExpireLeases(now time.Time) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	for _, task := range s.tasks {
		if task.Status == TaskRunning && !task.LeaseExpiresAt.After(now) {
			s.requeueLocked(task)
			count++
		}
	}
	_ = s.persistLocked()
	return count
}
func (s *Scheduler) requeueLocked(task *Task) {
	s.releaseLoadLocked(task)
	task.AssignedWorker = ""
	task.LeaseExpiresAt = time.Time{}
	if task.Attempts >= s.maxAttempts {
		task.Status = TaskFailed
		task.Error = "retry limit exceeded"
		s.updateJobLocked(task.JobID)
		return
	}
	task.Status = TaskPending
	s.pending = append(s.pending, task.ID)
}
func (s *Scheduler) updateJobLocked(jobID string) {
	if jobID == "" {
		return
	}
	job := s.jobs[jobID]
	if job == nil {
		return
	}
	for _, id := range job.TaskIDs {
		task := s.tasks[id]
		if task.Status == TaskFailed {
			job.Status = JobFailed
			job.Error = task.Error
			return
		}
		if task.Status != TaskCompleted {
			return
		}
	}
	job.Status = JobCompleted
	job.Result = s.tasks[job.FinalTask].Result
}
func (s *Scheduler) Get(taskID string) (Task, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	task, ok := s.tasks[taskID]
	if !ok {
		return Task{}, false
	}
	return *cloneTask(task), true
}
func (s *Scheduler) GetJob(jobID string) (Job, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.jobs[jobID]
	if !ok {
		return Job{}, false
	}
	copy := *job
	copy.TaskIDs = append([]string(nil), job.TaskIDs...)
	return copy, true
}

// WorkerLoad exposes coordinator-observed reservations for operational
// inspection. It is not worker self-reporting, so it remains correct when a
// worker is busy or unresponsive.
func (s *Scheduler) WorkerLoad(workerID string) Resources {
	s.mu.Lock()
	defer s.mu.Unlock()
	load := s.loads[workerID]
	return Resources{CPUCores: load.CPUUsed, MemoryMB: load.MemUsed}
}
func cloneTask(task *Task) *Task {
	copy := *task
	copy.Numbers = append([]int64(nil), task.Numbers...)
	copy.Dependencies = append([]string(nil), task.Dependencies...)
	copy.PreferredWorkers = append([]string(nil), task.PreferredWorkers...)
	return &copy
}
