package server

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"strings"

	"distributed-scheduler/internal/scheduler"
	"distributed-scheduler/internal/store"
	"distributed-scheduler/internal/task"
	"distributed-scheduler/internal/worker"
)

type Server struct {
	store     *store.Store
	scheduler *scheduler.Scheduler
	mux       *http.ServeMux
}

func New(s *store.Store, sch *scheduler.Scheduler) *Server {
	srv := &Server{
		store:     s,
		scheduler: sch,
		mux:       http.NewServeMux(),
	}
	srv.routes()
	return srv
}

func (s *Server) routes() {
	s.mux.HandleFunc("/workers/register", s.handleRegisterWorker())
	s.mux.HandleFunc("/workers/", s.handleWorkerHeartbeat())
	s.mux.HandleFunc("/tasks", s.handleTasks())
	s.mux.HandleFunc("/tasks/", s.handleTask())
	s.mux.HandleFunc("/admin/stats", s.handleStats())
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) handleRegisterWorker() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			ID          string   `json:"id"`
			Capacity    int      `json:"capacity"`
			Tags        []string `json:"tags"`
			CallbackURL string   `json:"callback_url"`
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := json.Unmarshal(body, &req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if req.ID == "" || req.Capacity <= 0 || req.CallbackURL == "" {
			http.Error(w, "id, capacity and callback_url are required", http.StatusBadRequest)
			return
		}
		wk := worker.New(req.ID, req.Capacity, req.Tags, req.CallbackURL)
		s.store.RegisterWorker(wk)
		log.Printf("Worker registered: %s", req.ID)
		writeJSON(w, http.StatusCreated, wk)
	}
}

func (s *Server) handleWorkerHeartbeat() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Split(r.URL.Path, "/")
		if len(parts) < 4 || parts[3] != "heartbeat" {
			http.NotFound(w, r)
			return
		}
		id := parts[2]
		if r.Method != http.MethodPut {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if ok := s.store.WorkerHeartbeat(id); !ok {
			http.Error(w, "worker not found", http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

func (s *Server) handleTasks() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Type         string   `json:"type"`
			Priority     int      `json:"priority"`
			Payload      string   `json:"payload"`
			Timeout      int      `json:"timeout"`
			MaxRetries   int      `json:"max_retries"`
			Dependencies []string `json:"dependencies"`
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := json.Unmarshal(body, &req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if req.Type == "" {
			http.Error(w, "type is required", http.StatusBadRequest)
			return
		}
		if req.Timeout <= 0 {
			req.Timeout = 60
		}
		t := task.New(req.Type, req.Priority, req.Payload, req.Timeout, req.MaxRetries, req.Dependencies)
		s.store.AddTask(t)
		log.Printf("Task created: %s (type: %s)", t.ID, t.Type)
		writeJSON(w, http.StatusCreated, t)
	}
}

func (s *Server) handleTask() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Split(r.URL.Path, "/")
		if len(parts) < 3 {
			http.NotFound(w, r)
			return
		}
		id := parts[2]
		if len(parts) == 4 {
			switch parts[3] {
			case "complete":
				s.handleTaskComplete(w, r, id)
				return
			case "fail":
				s.handleTaskFail(w, r, id)
				return
			case "heartbeat":
				s.handleTaskHeartbeat(w, r, id)
				return
			case "running":
				s.handleTaskRunning(w, r, id)
				return
			}
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		t, ok := s.store.GetTask(id)
		if !ok {
			http.Error(w, "task not found", http.StatusNotFound)
			return
		}
		writeJSON(w, http.StatusOK, t)
	}
}

func (s *Server) handleTaskComplete(w http.ResponseWriter, r *http.Request, id string) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	t, ok := s.store.GetTask(id)
	if !ok {
		http.Error(w, "task not found", http.StatusNotFound)
		return
	}
	triggered := s.store.MarkTaskCompleted(id)
	log.Printf("Task completed: %s", id)
	if len(triggered) > 0 {
		log.Printf("Triggered %d dependent tasks: %v", len(triggered), triggered)
	}
	writeJSON(w, http.StatusOK, t)
}

func (s *Server) handleTaskFail(w http.ResponseWriter, r *http.Request, id string) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		Error string `json:"error"`
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if len(body) > 0 {
		json.Unmarshal(body, &req)
	}
	_, ok := s.store.GetTask(id)
	if !ok {
		http.Error(w, "task not found", http.StatusNotFound)
		return
	}
	canRetry := s.store.MarkTaskFailed(id, req.Error)
	log.Printf("Task failed: %s, error: %s, can_retry: %v", id, req.Error, canRetry)
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleTaskHeartbeat(w http.ResponseWriter, r *http.Request, id string) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if ok := s.store.TaskHeartbeat(id); !ok {
		http.Error(w, "task not found", http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleTaskRunning(w http.ResponseWriter, r *http.Request, id string) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if ok := s.store.MarkTaskRunning(id); !ok {
		http.Error(w, "task not found", http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleStats() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		workers := s.store.ListWorkers()
		taskCounts := s.store.CountTasksByStatus()
		stats := map[string]interface{}{
			"workers":      workers,
			"task_counts": taskCounts,
			"worker_count": len(workers),
		}
		writeJSON(w, http.StatusOK, stats)
	}
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}
