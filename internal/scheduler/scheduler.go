package scheduler

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sort"
	"time"

	"distributed-scheduler/internal/store"
	"distributed-scheduler/internal/task"
	"distributed-scheduler/internal/worker"
)

type Scheduler struct {
	store        *store.Store
	httpClient   *http.Client
	stopCh       chan struct{}
	scheduleTick time.Duration
	timeoutTick  time.Duration
}

func New(s *store.Store) *Scheduler {
	return &Scheduler{
		store:        s,
		httpClient:   &http.Client{Timeout: 10 * time.Second},
		stopCh:       make(chan struct{}),
		scheduleTick: 1 * time.Second,
		timeoutTick:  2 * time.Second,
	}
}

func (s *Scheduler) Start() {
	go s.scheduleLoop()
	go s.timeoutLoop()
	log.Println("Scheduler started")
}

func (s *Scheduler) Stop() {
	close(s.stopCh)
	log.Println("Scheduler stopped")
}

func (s *Scheduler) scheduleLoop() {
	ticker := time.NewTicker(s.scheduleTick)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			s.processPendingTasks()
		case <-s.stopCh:
			return
		}
	}
}

func (s *Scheduler) timeoutLoop() {
	ticker := time.NewTicker(s.timeoutTick)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			s.processTimeouts()
			s.cleanupStaleWorkers()
		case <-s.stopCh:
			return
		}
	}
}

func (s *Scheduler) processPendingTasks() {
	tasks := s.store.GetPendingAndFailedTasks()

	sort.Slice(tasks, func(i, j int) bool {
		if tasks[i].Priority != tasks[j].Priority {
			return tasks[i].Priority > tasks[j].Priority
		}
		return tasks[i].CreatedAt.Before(tasks[j].CreatedAt)
	})

	for _, t := range tasks {
		selectedWorker, ok := s.store.TryDispatchTask(t.ID)
		if !ok {
			continue
		}
		log.Printf("Dispatched task %s to worker %s", t.ID, selectedWorker.ID)
		go s.sendDispatchRequest(t, selectedWorker)
	}
}

func (s *Scheduler) sendDispatchRequest(t *task.Task, w *worker.Worker) {
	payload := map[string]interface{}{
		"id":       t.ID,
		"type":     t.Type,
		"payload":  t.Payload,
		"priority": t.Priority,
		"timeout":  t.Timeout,
	}
	body, _ := json.Marshal(payload)

	req, err := http.NewRequest("POST", w.CallbackURL, bytes.NewReader(body))
	if err != nil {
		log.Printf("Failed to create dispatch request for task %s: %v", t.ID, err)
		s.store.HandleDispatchFailure(t.ID, err.Error())
		return
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.httpClient.Do(req)
	if err != nil {
		log.Printf("Dispatch request failed for task %s: %v", t.ID, err)
		s.store.HandleDispatchFailure(t.ID, err.Error())
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		log.Printf("Dispatch request returned status %d for task %s", resp.StatusCode, t.ID)
		s.store.HandleDispatchFailure(t.ID, fmt.Sprintf("worker returned status %d", resp.StatusCode))
		return
	}
}

func (s *Scheduler) processTimeouts() {
	tasks := s.store.GetDispatchedAndRunningTasks()
	for _, t := range tasks {
		if s.store.TryMarkTimedOut(t.ID, t.Timeout) {
			log.Printf("Task %s timed out after %d seconds, re-scheduled", t.ID, t.Timeout)
		}
	}
}

func (s *Scheduler) cleanupStaleWorkers() {
	removed := s.store.RemoveStaleWorkers(60 * time.Second)
	if removed > 0 {
		log.Printf("Removed %d stale workers", removed)
	}
}
