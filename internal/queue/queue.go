package queue

import (
	"sync"
	"time"
)

// Job represents a unit of work
type Job struct {
	ID        int       `json:"id"`
	Payload   string    `json:"payload"`
	CreatedAt time.Time `json:"created_at"`
	Retries   int       `json:"retries"`
	MaxRetry  int       `json:"max_retry"`
}

// JobQueue manages the job channel and tracks statistics
type JobQueue struct {
	Jobs       chan Job
	mu         sync.RWMutex
	totalAdded int
	capacity   int
}

// NewJobQueue creates a new buffered job queue
func NewJobQueue(capacity int) *JobQueue {
	return &JobQueue{
		Jobs:     make(chan Job, capacity),
		capacity: capacity,
	}
}

// Enqueue adds a job to the queue
func (q *JobQueue) Enqueue(job Job) {
	q.mu.Lock()
	q.totalAdded++
	q.mu.Unlock()
	q.Jobs <- job
}

// Stats returns queue statistics
func (q *JobQueue) Stats() (pending int, totalAdded int, capacity int) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return len(q.Jobs), q.totalAdded, q.capacity
}
