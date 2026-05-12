package worker

import (
	"fmt"
	"math/rand"
	"sync"
	"time"

	"self-healing-service/internal/queue"
)

// Status represents the current state of a worker
type Status string

const (
	StatusIdle      Status = "idle"
	StatusWorking   Status = "working"
	StatusCrashed   Status = "crashed"
	StatusRestarted Status = "restarted"
)

// Event represents a worker lifecycle event
type Event struct {
	WorkerID  int       `json:"worker_id"`
	Type      string    `json:"type"` // "processing", "completed", "crashed", "restarted", "idle"
	JobID     int       `json:"job_id,omitempty"`
	Message   string    `json:"message"`
	Timestamp time.Time `json:"timestamp"`
}

// WorkerInfo holds the state of a single worker
type WorkerInfo struct {
	ID            int       `json:"id"`
	Status        Status    `json:"status"`
	CurrentJob    int       `json:"current_job"`
	JobsCompleted int       `json:"jobs_completed"`
	CrashCount    int       `json:"crash_count"`
	RestartCount  int       `json:"restart_count"`
	LastHeartbeat time.Time `json:"last_heartbeat"`
	Uptime        string    `json:"uptime"`
	startedAt     time.Time
}

// Pool manages a collection of workers
type Pool struct {
	mu       sync.RWMutex
	workers  map[int]*WorkerInfo
	eventCh  chan Event
	jobQueue *queue.JobQueue
	failRate int // percentage chance of failure (0-100)
}

// NewPool creates a new worker pool
func NewPool(jq *queue.JobQueue, failRate int) *Pool {
	return &Pool{
		workers:  make(map[int]*WorkerInfo),
		eventCh:  make(chan Event, 1000),
		jobQueue: jq,
		failRate: failRate,
	}
}

// Events returns the event channel
func (p *Pool) Events() <-chan Event {
	return p.eventCh
}

// GetWorkers returns a snapshot of all worker states
func (p *Pool) GetWorkers() []WorkerInfo {
	p.mu.RLock()
	defer p.mu.RUnlock()

	workers := make([]WorkerInfo, 0, len(p.workers))
	for _, w := range p.workers {
		info := *w
		if !w.startedAt.IsZero() {
			info.Uptime = time.Since(w.startedAt).Round(time.Second).String()
		}
		workers = append(workers, info)
	}
	return workers
}

// GetTotalStats returns aggregated statistics
func (p *Pool) GetTotalStats() (totalCompleted, totalCrashes, totalRestarts int) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	for _, w := range p.workers {
		totalCompleted += w.JobsCompleted
		totalCrashes += w.CrashCount
		totalRestarts += w.RestartCount
	}
	return
}

// StartWorkers launches n supervised workers
func (p *Pool) StartWorkers(n int) {
	for i := 1; i <= n; i++ {
		p.mu.Lock()
		p.workers[i] = &WorkerInfo{
			ID:            i,
			Status:        StatusIdle,
			LastHeartbeat: time.Now(),
			startedAt:     time.Now(),
		}
		p.mu.Unlock()
		go p.supervise(i)
	}
}

// supervise wraps a worker in a recovery loop (self-healing core)
func (p *Pool) supervise(id int) {
	for {
		func() {
			defer func() {
				if r := recover(); r != nil {
					p.mu.Lock()
					w := p.workers[id]
					w.CrashCount++
					w.RestartCount++
					w.Status = StatusCrashed
					p.mu.Unlock()

					p.emitEvent(Event{
						WorkerID:  id,
						Type:      "crashed",
						Message:   fmt.Sprintf("Worker %d crashed: %v", id, r),
						Timestamp: time.Now(),
					})

					// Brief pause before restart
					time.Sleep(500 * time.Millisecond)

					p.mu.Lock()
					w.Status = StatusRestarted
					w.startedAt = time.Now()
					w.LastHeartbeat = time.Now()
					p.mu.Unlock()

					p.emitEvent(Event{
						WorkerID:  id,
						Type:      "restarted",
						Message:   fmt.Sprintf("Worker %d self-healed and restarted", id),
						Timestamp: time.Now(),
					})
				}
			}()
			p.work(id)
		}()
	}
}

// work processes jobs from the queue
func (p *Pool) work(id int) {
	for job := range p.jobQueue.Jobs {
		// Update status to working
		p.mu.Lock()
		w := p.workers[id]
		w.Status = StatusWorking
		w.CurrentJob = job.ID
		w.LastHeartbeat = time.Now()
		p.mu.Unlock()

		p.emitEvent(Event{
			WorkerID:  id,
			Type:      "processing",
			JobID:     job.ID,
			Message:   fmt.Sprintf("Worker %d processing job %d", id, job.ID),
			Timestamp: time.Now(),
		})

		// Simulate random failure
		if rand.Intn(100) < p.failRate {
			panic(fmt.Sprintf("Worker %d crashed on job %d!", id, job.ID))
		}

		// Simulate work
		time.Sleep(time.Duration(300+rand.Intn(700)) * time.Millisecond)

		// Update heartbeat & stats
		p.mu.Lock()
		w.JobsCompleted++
		w.Status = StatusIdle
		w.CurrentJob = 0
		w.LastHeartbeat = time.Now()
		p.mu.Unlock()

		p.emitEvent(Event{
			WorkerID:  id,
			Type:      "completed",
			JobID:     job.ID,
			Message:   fmt.Sprintf("Worker %d completed job %d", id, job.ID),
			Timestamp: time.Now(),
		})
	}
}

func (p *Pool) emitEvent(e Event) {
	select {
	case p.eventCh <- e:
	default:
		// drop event if channel is full (non-blocking)
	}
}
