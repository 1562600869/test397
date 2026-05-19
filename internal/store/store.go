package store

import (
	"sort"
	"sync"
	"time"

	"distributed-scheduler/internal/task"
	"distributed-scheduler/internal/worker"
)

type Store struct {
	mu         sync.RWMutex
	workers    map[string]*worker.Worker
	tasks      map[string]*task.Task
	dependents map[string][]string
}

func New() *Store {
	return &Store{
		workers:    make(map[string]*worker.Worker),
		tasks:      make(map[string]*task.Task),
		dependents: make(map[string][]string),
	}
}

func (s *Store) RegisterWorker(w *worker.Worker) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.workers[w.ID] = w
}

func (s *Store) GetWorker(id string) (*worker.Worker, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	w, ok := s.workers[id]
	return w, ok
}

func (s *Store) ListWorkers() []*worker.Worker {
	s.mu.RLock()
	defer s.mu.RUnlock()
	workers := make([]*worker.Worker, 0, len(s.workers))
	for _, w := range s.workers {
		workers = append(workers, w)
	}
	return workers
}

func (s *Store) WorkerHeartbeat(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	w, ok := s.workers[id]
	if !ok {
		return false
	}
	w.Heartbeat()
	return true
}

func (s *Store) RemoveStaleWorkers(timeout time.Duration) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	removed := 0
	cutoff := time.Now().Add(-timeout)
	for id, w := range s.workers {
		if w.LastHeartbeat.Before(cutoff) {
			delete(s.workers, id)
			removed++
		}
	}
	return removed
}

func (s *Store) AddTask(t *task.Task) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tasks[t.ID] = t
	for _, depID := range t.Dependencies {
		s.dependents[depID] = append(s.dependents[depID], t.ID)
	}
}

func (s *Store) GetTask(id string) (*task.Task, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.tasks[id]
	return t, ok
}

func (s *Store) ListTasks() []*task.Task {
	s.mu.RLock()
	defer s.mu.RUnlock()
	tasks := make([]*task.Task, 0, len(s.tasks))
	for _, t := range s.tasks {
		tasks = append(tasks, t)
	}
	return tasks
}

func (s *Store) GetPendingAndFailedTasks() []*task.Task {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var tasks []*task.Task
	for _, t := range s.tasks {
		if t.Status == task.StatusPending || t.Status == task.StatusFailed {
			tasks = append(tasks, t)
		}
	}
	return tasks
}

func (s *Store) GetDispatchedAndRunningTasks() []*task.Task {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var tasks []*task.Task
	for _, t := range s.tasks {
		if t.Status == task.StatusDispatched || t.Status == task.StatusRunning {
			tasks = append(tasks, t)
		}
	}
	return tasks
}

func (s *Store) MarkTaskRunning(taskID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tasks[taskID]
	if !ok {
		return false
	}
	t.MarkRunning()
	return true
}

func (s *Store) ReleaseWorkerLoad(taskID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tasks[taskID]
	if !ok {
		return
	}
	w, ok := s.workers[t.WorkerID]
	if !ok {
		return
	}
	if w.CurrentLoad > 0 {
		w.CurrentLoad--
	}
}

func (s *Store) CountTasksByStatus() map[task.Status]int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	counts := make(map[task.Status]int)
	for _, t := range s.tasks {
		counts[t.Status]++
	}
	return counts
}

func (s *Store) TaskHeartbeat(taskID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tasks[taskID]
	if !ok {
		return false
	}
	t.Heartbeat()
	return true
}

func (s *Store) TryDispatchTask(taskID string) (*worker.Worker, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[taskID]
	if !ok {
		return nil, false
	}
	if !t.CanSchedule() {
		return nil, false
	}

	var eligible []*worker.Worker
	for _, w := range s.workers {
		if !w.CanAccept() {
			continue
		}
		if !w.MatchesTaskType(t.Type) {
			continue
		}
		eligible = append(eligible, w)
	}
	if len(eligible) == 0 {
		return nil, false
	}

	sort.Slice(eligible, func(i, j int) bool {
		return eligible[i].LoadRatio() < eligible[j].LoadRatio()
	})

	selected := eligible[0]
	t.MarkDispatched(selected.ID)
	selected.CurrentLoad++

	return selected, true
}

func (s *Store) TryMarkTimedOut(taskID string, timeout int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[taskID]
	if !ok {
		return false
	}

	if t.Status != task.StatusDispatched && t.Status != task.StatusRunning {
		return false
	}

	if time.Since(t.DispatchedAt) <= time.Duration(timeout)*time.Second {
		return false
	}

	w, ok := s.workers[t.WorkerID]
	if ok && w.CurrentLoad > 0 {
		w.CurrentLoad--
	}

	t.MarkFailed("timed out")
	return true
}

func (s *Store) MarkTaskCompleted(taskID string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[taskID]
	if !ok {
		return nil
	}

	if t.Status == task.StatusCompleted || t.Status == task.StatusExhausted {
		return nil
	}

	w, ok := s.workers[t.WorkerID]
	if ok && w.CurrentLoad > 0 {
		w.CurrentLoad--
	}

	t.MarkCompleted()

	dependentIDs := s.dependents[taskID]
	var triggered []string
	for _, depID := range dependentIDs {
		depTask, ok := s.tasks[depID]
		if !ok {
			continue
		}
		if depTask.PendingDeps > 0 {
			depTask.PendingDeps--
			if depTask.PendingDeps == 0 {
				triggered = append(triggered, depID)
			}
		}
	}

	return triggered
}

func (s *Store) MarkTaskFailed(taskID string, err string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[taskID]
	if !ok {
		return false
	}

	if t.Status == task.StatusCompleted || t.Status == task.StatusExhausted {
		return false
	}

	w, ok := s.workers[t.WorkerID]
	if ok && w.CurrentLoad > 0 {
		w.CurrentLoad--
	}

	return t.MarkFailed(err)
}

func (s *Store) HandleDispatchFailure(taskID string, errMsg string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[taskID]
	if !ok {
		return
	}

	w, ok := s.workers[t.WorkerID]
	if ok && w.CurrentLoad > 0 {
		w.CurrentLoad--
	}

	if t.Status == task.StatusDispatched {
		t.MarkFailed("dispatch failed: " + errMsg)
	}
}
