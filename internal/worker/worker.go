package worker

import (
	"time"
)

type Worker struct {
	ID         string    `json:"id"`
	Capacity   int       `json:"capacity"`
	Tags       []string  `json:"tags"`
	CallbackURL string   `json:"callback_url"`
	CurrentLoad int      `json:"current_load"`
	RegisteredAt time.Time `json:"registered_at"`
	LastHeartbeat time.Time `json:"last_heartbeat"`
}

func New(id string, capacity int, tags []string, callbackURL string) *Worker {
	if tags == nil {
		tags = []string{}
	}
	return &Worker{
		ID:           id,
		Capacity:     capacity,
		Tags:         tags,
		CallbackURL:  callbackURL,
		CurrentLoad:  0,
		RegisteredAt: time.Now(),
		LastHeartbeat: time.Now(),
	}
}

func (w *Worker) Heartbeat() {
	w.LastHeartbeat = time.Now()
}

func (w *Worker) CanAccept() bool {
	return w.CurrentLoad < w.Capacity
}

func (w *Worker) LoadRatio() float64 {
	if w.Capacity == 0 {
		return 1.0
	}
	return float64(w.CurrentLoad) / float64(w.Capacity)
}

func (w *Worker) HasTag(tag string) bool {
	for _, t := range w.Tags {
		if t == tag {
			return true
		}
	}
	return false
}

func (w *Worker) MatchesTaskType(taskType string) bool {
	for _, t := range w.Tags {
		if t == taskType {
			return true
		}
	}
	return false
}
