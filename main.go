package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"strconv"
	"sync"
	"time"

	"self-healing-service/internal/healthcheck"
	"self-healing-service/internal/queue"
	"self-healing-service/internal/worker"
	
)

const (
	workerCount  = 5
	queueSize    = 500
	failRate     = 20 // 20% chance of crash
	serverPort   = ":8080"
	stallTimeout = 30 * time.Second
)

// WebSocket-like SSE for real-time dashboard updates
type SSEClient struct {
	events chan []byte
	done   chan struct{}
}

var (
	sseClients   = make(map[*SSEClient]bool)
	sseClientsMu sync.Mutex
)

func main() {
	rand.Seed(time.Now().UnixNano())

	// Initialize components
	jq := queue.NewJobQueue(queueSize)
	pool := worker.NewPool(jq, failRate)
	monitor := healthcheck.NewMonitor(pool, stallTimeout)

	// Start worker pool
	pool.StartWorkers(workerCount)
	fmt.Printf("🚀 Started %d self-healing workers\n", workerCount)

	// Broadcast worker events to SSE clients
	go func() {
		for event := range pool.Events() {
			data, _ := json.Marshal(event)
			broadcastSSE(data)
		}
	}()

	// Periodic health broadcast
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			pending, total, cap := jq.Stats()
			health := monitor.Check(pending, total, cap)
			data, _ := json.Marshal(map[string]interface{}{
				"type":   "health",
				"health": health,
			})
			broadcastSSE(data)
		}
	}()

	// Routes
	http.HandleFunc("/", serveDashboard)
	http.HandleFunc("/api/health", func(w http.ResponseWriter, r *http.Request) {
		pending, total, cap := jq.Stats()
		health := monitor.Check(pending, total, cap)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(health)
	})

	http.HandleFunc("/api/submit", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}

		countStr := r.URL.Query().Get("count")
		count := 1
		if countStr != "" {
			if c, err := strconv.Atoi(countStr); err == nil && c > 0 {
				count = c
			}
		}

		for i := 0; i < count; i++ {
			_, total, _ := jq.Stats()
			job := queue.Job{
				ID:        total + 1,
				Payload:   fmt.Sprintf("task-%d", total+1),
				CreatedAt: time.Now(),
				MaxRetry:  3,
			}
			jq.Enqueue(job)
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"message": fmt.Sprintf("Enqueued %d jobs", count),
			"status":  "ok",
		})
	})

	http.HandleFunc("/api/burst", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		// Burst mode: submit 50 jobs rapidly
		go func() {
			for i := 0; i < 50; i++ {
				_, total, _ := jq.Stats()
				job := queue.Job{
					ID:        total + 1,
					Payload:   fmt.Sprintf("burst-task-%d", total+1),
					CreatedAt: time.Now(),
					MaxRetry:  3,
				}
				jq.Enqueue(job)
				time.Sleep(50 * time.Millisecond)
			}
		}()

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"message": "Burst mode: 50 jobs being enqueued",
			"status":  "ok",
		})
	})

	http.HandleFunc("/api/events", handleSSE)

	fmt.Printf("\n✨ Self-Healing Service Dashboard: http://localhost%s\n", serverPort)
	fmt.Printf("📡 API: http://localhost%s/api/health\n", serverPort)
	fmt.Printf("📨 Submit: POST http://localhost%s/api/submit?count=10\n", serverPort)
	fmt.Printf("💥 Burst:  POST http://localhost%s/api/burst\n\n", serverPort)

	log.Fatal(http.ListenAndServe(serverPort, nil))
}

func handleSSE(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming not supported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	client := &SSEClient{
		events: make(chan []byte, 256),
		done:   make(chan struct{}),
	}

	sseClientsMu.Lock()
	sseClients[client] = true
	sseClientsMu.Unlock()

	defer func() {
		sseClientsMu.Lock()
		delete(sseClients, client)
		sseClientsMu.Unlock()
		close(client.done)
	}()

	ctx := r.Context()

	for {
		select {
		case <-ctx.Done():
			return
		case data := <-client.events:
			fmt.Fprintf(w, "data: %s\n\n", data)
			flusher.Flush()
		}
	}
}

func broadcastSSE(data []byte) {
	sseClientsMu.Lock()
	defer sseClientsMu.Unlock()
	for client := range sseClients {
		select {
		case client.events <- data:
		default:
		}
	}
}

func serveDashboard(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html")
	fmt.Fprint(w, dashboardHTML)
}

const dashboardHTML = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Self-Healing Service — Live Dashboard</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700;800;900&family=JetBrains+Mono:wght@400;500;600&display=swap" rel="stylesheet">
<style>
  :root {
    --bg-primary: #0a0a0f;
    --bg-secondary: #111118;
    --bg-card: #16161f;
    --bg-card-hover: #1c1c28;
    --border: #2a2a3a;
    --text-primary: #e8e8f0;
    --text-secondary: #8888a0;
    --text-dim: #555570;
    --accent-green: #00e676;
    --accent-green-dim: rgba(0, 230, 118, 0.15);
    --accent-red: #ff5252;
    --accent-red-dim: rgba(255, 82, 82, 0.15);
    --accent-blue: #448aff;
    --accent-blue-dim: rgba(68, 138, 255, 0.15);
    --accent-orange: #ffab40;
    --accent-orange-dim: rgba(255, 171, 64, 0.15);
    --accent-purple: #7c4dff;
    --accent-purple-dim: rgba(124, 77, 255, 0.15);
    --accent-cyan: #18ffff;
    --accent-cyan-dim: rgba(24, 255, 255, 0.1);
    --gradient-hero: linear-gradient(135deg, #7c4dff 0%, #448aff 50%, #18ffff 100%);
    --gradient-green: linear-gradient(135deg, #00e676, #69f0ae);
    --gradient-red: linear-gradient(135deg, #ff5252, #ff8a80);
    --gradient-blue: linear-gradient(135deg, #448aff, #82b1ff);
    --shadow-glow: 0 0 30px rgba(124, 77, 255, 0.1);
    --radius: 16px;
    --radius-sm: 10px;
    --transition: all 0.3s cubic-bezier(0.4, 0, 0.2, 1);
  }

  * { margin: 0; padding: 0; box-sizing: border-box; }

  body {
    font-family: 'Inter', -apple-system, sans-serif;
    background: var(--bg-primary);
    color: var(--text-primary);
    min-height: 100vh;
    overflow-x: hidden;
  }

  /* Animated background */
  body::before {
    content: '';
    position: fixed;
    top: 0; left: 0; right: 0; bottom: 0;
    background: 
      radial-gradient(ellipse at 20% 50%, rgba(124, 77, 255, 0.06) 0%, transparent 50%),
      radial-gradient(ellipse at 80% 20%, rgba(68, 138, 255, 0.05) 0%, transparent 50%),
      radial-gradient(ellipse at 50% 80%, rgba(0, 230, 118, 0.04) 0%, transparent 50%);
    pointer-events: none;
    z-index: 0;
  }

  .container {
    max-width: 1400px;
    margin: 0 auto;
    padding: 24px;
    position: relative;
    z-index: 1;
  }

  /* Header */
  .header {
    display: flex;
    justify-content: space-between;
    align-items: center;
    margin-bottom: 32px;
    padding: 24px 32px;
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    backdrop-filter: blur(20px);
  }

  .header-left { display: flex; align-items: center; gap: 16px; }

  .logo-icon {
    width: 48px; height: 48px;
    background: var(--gradient-hero);
    border-radius: 14px;
    display: flex; align-items: center; justify-content: center;
    font-size: 24px;
    box-shadow: 0 4px 20px rgba(124, 77, 255, 0.3);
    animation: pulse-glow 3s ease-in-out infinite;
  }

  @keyframes pulse-glow {
    0%, 100% { box-shadow: 0 4px 20px rgba(124, 77, 255, 0.3); }
    50% { box-shadow: 0 4px 30px rgba(124, 77, 255, 0.5); }
  }

  .header-title {
    font-size: 22px;
    font-weight: 800;
    background: var(--gradient-hero);
    -webkit-background-clip: text;
    -webkit-text-fill-color: transparent;
    letter-spacing: -0.5px;
  }

  .header-subtitle {
    font-size: 13px;
    color: var(--text-secondary);
    font-weight: 400;
    margin-top: 2px;
  }

  .status-badge {
    display: flex; align-items: center; gap: 8px;
    padding: 8px 18px;
    border-radius: 100px;
    font-size: 13px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.5px;
  }

  .status-badge.healthy {
    background: var(--accent-green-dim);
    color: var(--accent-green);
    border: 1px solid rgba(0, 230, 118, 0.2);
  }

  .status-badge.degraded {
    background: var(--accent-orange-dim);
    color: var(--accent-orange);
    border: 1px solid rgba(255, 171, 64, 0.2);
  }

  .status-badge.critical {
    background: var(--accent-red-dim);
    color: var(--accent-red);
    border: 1px solid rgba(255, 82, 82, 0.2);
  }

  .status-dot {
    width: 8px; height: 8px;
    border-radius: 50%;
    background: currentColor;
    animation: blink 1.5s ease-in-out infinite;
  }

  @keyframes blink {
    0%, 100% { opacity: 1; }
    50% { opacity: 0.3; }
  }

  /* Stats Grid */
  .stats-grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
    gap: 16px;
    margin-bottom: 24px;
  }

  .stat-card {
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 20px 24px;
    transition: var(--transition);
    position: relative;
    overflow: hidden;
  }

  .stat-card::before {
    content: '';
    position: absolute;
    top: 0; left: 0; right: 0;
    height: 3px;
    border-radius: var(--radius) var(--radius) 0 0;
  }

  .stat-card:nth-child(1)::before { background: var(--gradient-blue); }
  .stat-card:nth-child(2)::before { background: var(--gradient-green); }
  .stat-card:nth-child(3)::before { background: var(--gradient-red); }
  .stat-card:nth-child(4)::before { background: linear-gradient(135deg, #7c4dff, #b388ff); }
  .stat-card:nth-child(5)::before { background: linear-gradient(135deg, #ffab40, #ffd180); }
  .stat-card:nth-child(6)::before { background: linear-gradient(135deg, #18ffff, #84ffff); }

  .stat-card:hover {
    border-color: rgba(124, 77, 255, 0.3);
    transform: translateY(-2px);
    box-shadow: var(--shadow-glow);
  }

  .stat-label {
    font-size: 11px;
    color: var(--text-secondary);
    text-transform: uppercase;
    letter-spacing: 1px;
    font-weight: 600;
    margin-bottom: 8px;
  }

  .stat-value {
    font-size: 32px;
    font-weight: 800;
    font-family: 'JetBrains Mono', monospace;
    letter-spacing: -1px;
  }

  .stat-value.green { color: var(--accent-green); }
  .stat-value.red { color: var(--accent-red); }
  .stat-value.blue { color: var(--accent-blue); }
  .stat-value.purple { color: var(--accent-purple); }
  .stat-value.orange { color: var(--accent-orange); }
  .stat-value.cyan { color: var(--accent-cyan); }

  /* Actions */
  .actions {
    display: flex;
    gap: 12px;
    margin-bottom: 24px;
    flex-wrap: wrap;
  }

  .btn {
    padding: 12px 24px;
    border-radius: var(--radius-sm);
    border: none;
    font-family: 'Inter', sans-serif;
    font-size: 14px;
    font-weight: 600;
    cursor: pointer;
    transition: var(--transition);
    display: flex; align-items: center; gap: 8px;
    letter-spacing: -0.2px;
  }

  .btn-primary {
    background: var(--gradient-hero);
    color: white;
    box-shadow: 0 4px 15px rgba(124, 77, 255, 0.3);
  }

  .btn-primary:hover {
    transform: translateY(-2px);
    box-shadow: 0 6px 25px rgba(124, 77, 255, 0.4);
  }

  .btn-burst {
    background: linear-gradient(135deg, #ff5252, #ff8a80);
    color: white;
    box-shadow: 0 4px 15px rgba(255, 82, 82, 0.3);
  }

  .btn-burst:hover {
    transform: translateY(-2px);
    box-shadow: 0 6px 25px rgba(255, 82, 82, 0.4);
  }

  .btn-success {
    background: var(--gradient-green);
    color: #0a0a0f;
    box-shadow: 0 4px 15px rgba(0, 230, 118, 0.3);
  }

  .btn-success:hover {
    transform: translateY(-2px);
    box-shadow: 0 6px 25px rgba(0, 230, 118, 0.4);
  }

  .btn:active { transform: translateY(0); }

  /* Main grid */
  .main-grid {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 24px;
  }

  @media (max-width: 900px) {
    .main-grid { grid-template-columns: 1fr; }
  }

  /* Workers section */
  .section {
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    overflow: hidden;
  }

  .section-header {
    padding: 20px 24px;
    border-bottom: 1px solid var(--border);
    display: flex;
    justify-content: space-between;
    align-items: center;
  }

  .section-title {
    font-size: 16px;
    font-weight: 700;
    display: flex;
    align-items: center;
    gap: 10px;
  }

  .section-body {
    padding: 16px;
    max-height: 500px;
    overflow-y: auto;
  }

  .section-body::-webkit-scrollbar {
    width: 4px;
  }

  .section-body::-webkit-scrollbar-track {
    background: transparent;
  }

  .section-body::-webkit-scrollbar-thumb {
    background: var(--border);
    border-radius: 4px;
  }

  /* Worker cards */
  .worker-card {
    display: grid;
    grid-template-columns: auto 1fr auto;
    align-items: center;
    gap: 16px;
    padding: 14px 16px;
    border-radius: var(--radius-sm);
    margin-bottom: 8px;
    background: var(--bg-secondary);
    border: 1px solid transparent;
    transition: var(--transition);
  }

  .worker-card:hover {
    border-color: var(--border);
    background: var(--bg-card-hover);
  }

  .worker-avatar {
    width: 40px; height: 40px;
    border-radius: 12px;
    display: flex; align-items: center; justify-content: center;
    font-weight: 700;
    font-size: 15px;
    font-family: 'JetBrains Mono', monospace;
  }

  .worker-avatar.idle {
    background: var(--accent-blue-dim);
    color: var(--accent-blue);
    border: 1px solid rgba(68, 138, 255, 0.2);
  }

  .worker-avatar.working {
    background: var(--accent-green-dim);
    color: var(--accent-green);
    border: 1px solid rgba(0, 230, 118, 0.2);
    animation: work-pulse 1.5s ease-in-out infinite;
  }

  @keyframes work-pulse {
    0%, 100% { box-shadow: 0 0 0 0 rgba(0, 230, 118, 0.3); }
    50% { box-shadow: 0 0 0 6px rgba(0, 230, 118, 0); }
  }

  .worker-avatar.crashed {
    background: var(--accent-red-dim);
    color: var(--accent-red);
    border: 1px solid rgba(255, 82, 82, 0.2);
    animation: crash-shake 0.5s ease-in-out;
  }

  @keyframes crash-shake {
    0%, 100% { transform: translateX(0); }
    25% { transform: translateX(-4px); }
    75% { transform: translateX(4px); }
  }

  .worker-avatar.restarted {
    background: var(--accent-orange-dim);
    color: var(--accent-orange);
    border: 1px solid rgba(255, 171, 64, 0.2);
  }

  .worker-name {
    font-weight: 600;
    font-size: 14px;
    margin-bottom: 3px;
  }

  .worker-meta {
    font-size: 12px;
    color: var(--text-secondary);
    font-family: 'JetBrains Mono', monospace;
  }

  .worker-status-tag {
    font-size: 11px;
    padding: 4px 10px;
    border-radius: 100px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.5px;
  }

  .tag-idle { background: var(--accent-blue-dim); color: var(--accent-blue); }
  .tag-working { background: var(--accent-green-dim); color: var(--accent-green); }
  .tag-crashed { background: var(--accent-red-dim); color: var(--accent-red); }
  .tag-restarted { background: var(--accent-orange-dim); color: var(--accent-orange); }

  /* Event log */
  .event-item {
    display: flex;
    align-items: flex-start;
    gap: 12px;
    padding: 10px 14px;
    border-radius: var(--radius-sm);
    margin-bottom: 6px;
    font-size: 13px;
    font-family: 'JetBrains Mono', monospace;
    background: var(--bg-secondary);
    animation: slideIn 0.3s ease-out;
    line-height: 1.5;
  }

  @keyframes slideIn {
    from { opacity: 0; transform: translateY(-8px); }
    to { opacity: 1; transform: translateY(0); }
  }

  .event-icon {
    font-size: 14px;
    flex-shrink: 0;
    margin-top: 2px;
  }

  .event-time {
    color: var(--text-dim);
    font-size: 11px;
    flex-shrink: 0;
    margin-top: 2px;
  }

  .event-msg { flex: 1; word-break: break-word; }
  .event-msg.processing { color: var(--accent-blue); }
  .event-msg.completed { color: var(--accent-green); }
  .event-msg.crashed { color: var(--accent-red); }
  .event-msg.restarted { color: var(--accent-orange); }

  /* Architecture diagram */
  .arch-section {
    margin-bottom: 24px;
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 24px 32px;
  }

  .arch-title {
    font-size: 14px;
    font-weight: 700;
    color: var(--text-secondary);
    text-transform: uppercase;
    letter-spacing: 1px;
    margin-bottom: 20px;
    display: flex;
    align-items: center;
    gap: 8px;
  }

  .arch-flow {
    display: flex;
    align-items: center;
    justify-content: center;
    gap: 8px;
    flex-wrap: wrap;
  }

  .arch-node {
    padding: 12px 20px;
    border-radius: var(--radius-sm);
    font-size: 13px;
    font-weight: 600;
    font-family: 'JetBrains Mono', monospace;
    text-align: center;
    border: 1px solid;
    min-width: 120px;
  }

  .arch-node.api {
    background: var(--accent-purple-dim);
    color: var(--accent-purple);
    border-color: rgba(124, 77, 255, 0.2);
  }

  .arch-node.queue {
    background: var(--accent-blue-dim);
    color: var(--accent-blue);
    border-color: rgba(68, 138, 255, 0.2);
  }

  .arch-node.pool {
    background: var(--accent-green-dim);
    color: var(--accent-green);
    border-color: rgba(0, 230, 118, 0.2);
  }

  .arch-node.supervisor {
    background: var(--accent-orange-dim);
    color: var(--accent-orange);
    border-color: rgba(255, 171, 64, 0.2);
  }

  .arch-node.health {
    background: var(--accent-cyan-dim);
    color: var(--accent-cyan);
    border-color: rgba(24, 255, 255, 0.2);
  }

  .arch-arrow {
    color: var(--text-dim);
    font-size: 20px;
    font-weight: 300;
  }

  /* Queue bar */
  .queue-bar-container {
    margin-top: 24px;
    margin-bottom: 24px;
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 20px 24px;
  }

  .queue-bar-label {
    display: flex;
    justify-content: space-between;
    margin-bottom: 10px;
    font-size: 12px;
    font-weight: 600;
    color: var(--text-secondary);
    text-transform: uppercase;
    letter-spacing: 0.5px;
  }

  .queue-bar-track {
    height: 8px;
    background: var(--bg-secondary);
    border-radius: 100px;
    overflow: hidden;
  }

  .queue-bar-fill {
    height: 100%;
    border-radius: 100px;
    background: var(--gradient-hero);
    transition: width 0.5s cubic-bezier(0.4, 0, 0.2, 1);
    box-shadow: 0 0 10px rgba(124, 77, 255, 0.3);
  }

  /* Footer */
  .footer {
    text-align: center;
    padding: 32px 0 16px;
    color: var(--text-dim);
    font-size: 12px;
  }

  .footer a {
    color: var(--accent-purple);
    text-decoration: none;
  }

  .go-badge {
    display: inline-flex;
    align-items: center;
    gap: 4px;
    background: var(--accent-blue-dim);
    color: var(--accent-blue);
    padding: 2px 8px;
    border-radius: 4px;
    font-size: 11px;
    font-weight: 600;
    font-family: 'JetBrains Mono', monospace;
  }
</style>
</head>
<body>
<div class="container">

  <!-- Header -->
  <header class="header">
    <div class="header-left">
      <div class="logo-icon">🦎</div>
      <div>
        <div class="header-title">Self-Healing Service</div>
        <div class="header-subtitle">Resilient worker pool with auto-recovery · Built with <span class="go-badge">Go</span></div>
      </div>
    </div>
    <div class="status-badge healthy" id="systemBadge">
      <span class="status-dot"></span>
      <span id="systemStatusText">HEALTHY</span>
    </div>
  </header>


  <!-- Stats -->
  <div class="stats-grid">
    <div class="stat-card">
      <div class="stat-label">Total Enqueued</div>
      <div class="stat-value blue" id="totalEnqueued">0</div>
    </div>
    <div class="stat-card">
      <div class="stat-label">Jobs Completed</div>
      <div class="stat-value green" id="totalCompleted">0</div>
    </div>
    <div class="stat-card">
      <div class="stat-label">Crashes</div>
      <div class="stat-value red" id="totalCrashes">0</div>
    </div>
    <div class="stat-card">
      <div class="stat-label">Self-Heals</div>
      <div class="stat-value purple" id="totalRestarts">0</div>
    </div>
    <div class="stat-card">
      <div class="stat-label">Queue Pending</div>
      <div class="stat-value orange" id="queuePending">0</div>
    </div>
    <div class="stat-card">
      <div class="stat-label">Uptime</div>
      <div class="stat-value cyan" id="uptime">0s</div>
    </div>
  </div>

  <!-- Queue Bar -->
  <div class="queue-bar-container">
    <div class="queue-bar-label">
      <span>Queue Utilization</span>
      <span id="queuePercent">0%</span>
    </div>
    <div class="queue-bar-track">
      <div class="queue-bar-fill" id="queueFill" style="width: 0%"></div>
    </div>
  </div>

  <!-- Actions -->
  <div class="actions">
    <button class="btn btn-primary" onclick="submitJobs(1)">📨 Submit 1 Job</button>
    <button class="btn btn-primary" onclick="submitJobs(10)">📦 Submit 10 Jobs</button>
    <button class="btn btn-burst" onclick="burstMode()">💥 Burst Mode (50)</button>
    <button class="btn btn-success" onclick="submitJobs(100)">🚀 Stress Test (100)</button>
  </div>

  <!-- Main content -->
  <div class="main-grid">
    <!-- Workers -->
    <div class="section">
      <div class="section-header">
        <div class="section-title">🔧 Worker Pool</div>
        <div id="workerCount" style="font-size:12px;color:var(--text-secondary);font-family:'JetBrains Mono',monospace;">5 workers</div>
      </div>
      <div class="section-body" id="workersContainer">
        <!-- Rendered dynamically -->
      </div>
    </div>

    <!-- Event Log -->
    <div class="section">
      <div class="section-header">
        <div class="section-title">📋 Live Event Stream</div>
        <button class="btn" style="background:var(--bg-secondary);color:var(--text-secondary);font-size:12px;padding:6px 12px;" onclick="clearEvents()">Clear</button>
      </div>
      <div class="section-body" id="eventsContainer">
        <!-- Rendered dynamically -->
      </div>
    </div>
  </div>

  <div class="footer">
    Self-Healing Service · Built with <span class="go-badge">Go</span> · Channels · Goroutines · recover()
  </div>

</div>

<script>
const MAX_EVENTS = 100;
let events = [];

// SSE Connection
const evtSource = new EventSource('/api/events');

evtSource.onmessage = function(e) {
  try {
    const data = JSON.parse(e.data);
    
    if (data.type === 'health') {
      updateHealth(data.health);
    } else if (data.type) {
      // Worker event
      addEvent(data);
    }
  } catch(err) {
    console.error('Parse error:', err);
  }
};

function updateHealth(h) {
  document.getElementById('totalEnqueued').textContent = h.total_enqueued || 0;
  document.getElementById('totalCompleted').textContent = h.total_completed || 0;
  document.getElementById('totalCrashes').textContent = h.total_crashes || 0;
  document.getElementById('totalRestarts').textContent = h.total_restarts || 0;
  document.getElementById('queuePending').textContent = h.queue_pending || 0;
  document.getElementById('uptime').textContent = h.uptime || '0s';

  // Queue bar
  const pct = h.queue_capacity > 0 ? Math.round((h.queue_pending / h.queue_capacity) * 100) : 0;
  document.getElementById('queueFill').style.width = pct + '%';
  document.getElementById('queuePercent').textContent = pct + '%';

  // System status badge
  const badge = document.getElementById('systemBadge');
  const statusText = document.getElementById('systemStatusText');
  badge.className = 'status-badge ' + h.system_status;
  statusText.textContent = h.system_status.toUpperCase();

  // Workers
  renderWorkers(h.workers || []);
}

function renderWorkers(workers) {
  workers.sort((a, b) => a.id - b.id);
  const container = document.getElementById('workersContainer');
  document.getElementById('workerCount').textContent = workers.length + ' workers';

  container.innerHTML = workers.map(w => {
    const status = w.status || 'idle';
    const statusClass = status === 'working' ? 'working' : status === 'crashed' ? 'crashed' : status === 'restarted' ? 'restarted' : 'idle';
    const tagClass = 'tag-' + statusClass;

    return '<div class="worker-card">' +
      '<div class="worker-avatar ' + statusClass + '">W' + w.id + '</div>' +
      '<div>' +
        '<div class="worker-name">Worker ' + w.id + '</div>' +
        '<div class="worker-meta">✅ ' + (w.jobs_completed || 0) + ' done · 💥 ' + (w.crash_count || 0) + ' crashes · 🔄 ' + (w.restart_count || 0) + ' heals</div>' +
      '</div>' +
      '<span class="worker-status-tag ' + tagClass + '">' + status + '</span>' +
    '</div>';
  }).join('');
}

const eventIcons = {
  processing: '⚙️',
  completed: '✅',
  crashed: '💥',
  restarted: '🔄'
};

function addEvent(evt) {
  events.unshift(evt);
  if (events.length > MAX_EVENTS) events.pop();
  renderEvents();
}

function renderEvents() {
  const container = document.getElementById('eventsContainer');
  container.innerHTML = events.map(e => {
    const icon = eventIcons[e.type] || '📌';
    const cls = e.type || '';
    const time = e.timestamp ? new Date(e.timestamp).toLocaleTimeString() : '';
    return '<div class="event-item">' +
      '<span class="event-icon">' + icon + '</span>' +
      '<span class="event-msg ' + cls + '">' + (e.message || '') + '</span>' +
      '<span class="event-time">' + time + '</span>' +
    '</div>';
  }).join('');
}

function clearEvents() {
  events = [];
  renderEvents();
}

async function submitJobs(count) {
  try {
    await fetch('/api/submit?count=' + count, { method: 'POST' });
  } catch(e) {
    console.error('Submit error:', e);
  }
}

async function burstMode() {
  try {
    await fetch('/api/burst', { method: 'POST' });
  } catch(e) {
    console.error('Burst error:', e);
  }
}
</script>
</body>
</html>`
