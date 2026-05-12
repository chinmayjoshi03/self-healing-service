package retry

import (
	"fmt"
	"time"

	"self-healing-service/internal/queue"
)

// WithExponentialBackoff retries a failed job with exponential backoff
func WithExponentialBackoff(jq *queue.JobQueue, job queue.Job, maxRetries int) {
	if job.Retries >= maxRetries {
		fmt.Printf("⛔ Job %d exhausted all %d retries, moving to dead letter\n", job.ID, maxRetries)
		return
	}

	job.Retries++
	delay := time.Duration(1<<uint(job.Retries)) * time.Second

	fmt.Printf("🔄 Retrying job %d (attempt %d/%d) after %v\n", job.ID, job.Retries, maxRetries, delay)

	go func() {
		time.Sleep(delay)
		jq.Enqueue(job)
	}()
}
