package healthcheck

import (
	"sync"
	"time"

	"self-healing-service/internal/worker"
)

// HealthStatus represents the overall system health
type HealthStatus struct {
	SystemStatus   string              `json:"system_status"`
	Uptime         string              `json:"uptime"`
	WorkerCount    int                 `json:"worker_count"`
	HealthyWorkers int                 `json:"healthy_workers"`
	StalledWorkers int                 `json:"stalled_workers"`
	TotalCompleted int                 `json:"total_completed"`
	TotalCrashes   int                 `json:"total_crashes"`
	TotalRestarts  int                 `json:"total_restarts"`
	QueuePending   int                 `json:"queue_pending"`
	QueueCapacity  int                 `json:"queue_capacity"`
	TotalEnqueued  int                 `json:"total_enqueued"`
	Workers        []worker.WorkerInfo `json:"workers"`
	CheckedAt      time.Time           `json:"checked_at"`
}

// Monitor watches the health of the worker pool
type Monitor struct {
	pool         *worker.Pool
	mu           sync.RWMutex
	startedAt    time.Time
	stallTimeout time.Duration
}

// NewMonitor creates a new health monitor
func NewMonitor(pool *worker.Pool, stallTimeout time.Duration) *Monitor {
	return &Monitor{
		pool:         pool,
		startedAt:    time.Now(),
		stallTimeout: stallTimeout,
	}
}

// Check performs a health check
func (m *Monitor) Check(queuePending, totalEnqueued, queueCapacity int) HealthStatus {
	workers := m.pool.GetWorkers()
	totalCompleted, totalCrashes, totalRestarts := m.pool.GetTotalStats()

	healthy := 0
	stalled := 0
	now := time.Now()

	for _, w := range workers {
		if now.Sub(w.LastHeartbeat) > m.stallTimeout && w.Status == worker.StatusWorking {
			stalled++
		} else {
			healthy++
		}
	}

	status := "healthy"
	if stalled > 0 {
		status = "degraded"
	}
	if healthy == 0 {
		status = "critical"
	}

	return HealthStatus{
		SystemStatus:   status,
		Uptime:         time.Since(m.startedAt).Round(time.Second).String(),
		WorkerCount:    len(workers),
		HealthyWorkers: healthy,
		StalledWorkers: stalled,
		TotalCompleted: totalCompleted,
		TotalCrashes:   totalCrashes,
		TotalRestarts:  totalRestarts,
		QueuePending:   queuePending,
		QueueCapacity:  queueCapacity,
		TotalEnqueued:  totalEnqueued,
		Workers:        workers,
		CheckedAt:      now,
	}
}
