package task

import (
	"crypto/rand"
	"encoding/hex"
	"time"
)

type Status string

const (
	StatusPending    Status = "pending"
	StatusDispatched Status = "dispatched"
	StatusRunning    Status = "running"
	StatusCompleted  Status = "completed"
	StatusFailed     Status = "failed"
	StatusExhausted  Status = "exhausted"
)

type Task struct {
	ID              string    `json:"id"`
	Type            string    `json:"type"`
	Priority        int       `json:"priority"`
	Payload         string    `json:"payload"`
	Timeout         int       `json:"timeout"`
	MaxRetries      int       `json:"max_retries"`
	Status          Status    `json:"status"`
	CreatedAt       time.Time `json:"created_at"`
	DispatchedAt    time.Time `json:"dispatched_at,omitempty"`
	CompletedAt     time.Time `json:"completed_at,omitempty"`
	Retries         int       `json:"retries"`
	WorkerID        string    `json:"worker_id,omitempty"`
	NextRetryAt     time.Time `json:"next_retry_at,omitempty"`
	Dependencies    []string  `json:"dependencies,omitempty"`
	PendingDeps     int       `json:"pending_deps"`
	Error           string    `json:"error,omitempty"`
	LastHeartbeatAt time.Time `json:"last_heartbeat_at,omitempty"`
}

func NewID() string {
	b := make([]byte, 16)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func New(taskType string, priority int, payload string, timeout int, maxRetries int, dependencies []string) *Task {
	if dependencies == nil {
		dependencies = []string{}
	}
	return &Task{
		ID:           NewID(),
		Type:         taskType,
		Priority:     priority,
		Payload:      payload,
		Timeout:      timeout,
		MaxRetries:   maxRetries,
		Status:       StatusPending,
		CreatedAt:    time.Now(),
		Retries:      0,
		Dependencies: dependencies,
		PendingDeps:  len(dependencies),
	}
}

func (t *Task) CanSchedule() bool {
	if t.Status != StatusPending && t.Status != StatusFailed {
		return false
	}
	if t.Status == StatusFailed && time.Now().Before(t.NextRetryAt) {
		return false
	}
	if t.PendingDeps > 0 {
		return false
	}
	return true
}

func (t *Task) MarkDispatched(workerID string) {
	t.Status = StatusDispatched
	t.WorkerID = workerID
	t.DispatchedAt = time.Now()
	t.LastHeartbeatAt = time.Now()
}

func (t *Task) MarkRunning() {
	t.Status = StatusRunning
	t.LastHeartbeatAt = time.Now()
}

func (t *Task) MarkCompleted() {
	t.Status = StatusCompleted
	t.CompletedAt = time.Now()
}

func (t *Task) MarkFailed(err string) bool {
	t.Retries++
	t.Error = err
	if t.Retries >= t.MaxRetries {
		t.Status = StatusExhausted
		t.CompletedAt = time.Now()
		return false
	}
	t.Status = StatusFailed
	backoff := time.Duration(1<<uint(t.Retries-1)) * time.Second
	t.NextRetryAt = time.Now().Add(backoff)
	return true
}

func (t *Task) IsTimedOut() bool {
	if t.Status != StatusDispatched && t.Status != StatusRunning {
		return false
	}
	return time.Since(t.DispatchedAt) > time.Duration(t.Timeout)*time.Second
}

func (t *Task) Heartbeat() {
	t.LastHeartbeatAt = time.Now()
}
