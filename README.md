# 🦎 Self-Healing Worker Service

> The software equivalent of a lizard regrowing its tail while calmly serving HTTP requests.

A production-grade **self-healing worker pool** built in Go — featuring automatic crash recovery, exponential backoff retries, real-time health monitoring, and a stunning live dashboard.

## 🧠 What "Self-Healing" Means

A service that:
- **Detects failures** — panic recovery catches worker crashes instantly
- **Restarts broken workers** — supervisor loop auto-restarts crashed goroutines
- **Retries failed tasks** — exponential backoff retry mechanism
- **Stays responsive under stress** — buffered channels + goroutine pool

## 🏗 Architecture

```
HTTP API → Job Queue → Worker Pool
                     ↓
                 Supervisor
                     ↓
              Health Monitor
```

| Component | Responsibility |
|-----------|---------------|
| **HTTP API** | Accept jobs, expose health endpoints |
| **Job Queue** | Buffered Go channel (500 capacity) |
| **Worker Pool** | 5 goroutines processing jobs concurrently |
| **Supervisor** | `recover()` loop that auto-restarts crashed workers |
| **Health Monitor** | Tracks heartbeats, detects stalls, reports system status |

## ⚡ Key Go Concepts Used

- **Goroutines** — Lightweight concurrent workers
- **Channels** — Type-safe job queue with backpressure
- **panic/recover** — Self-healing crash recovery
- **Server-Sent Events** — Real-time dashboard streaming
- **sync.RWMutex** — Thread-safe state management

## 🚀 Run

```bash
go run main.go
```

Open **http://localhost:8080** for the live dashboard.

## 📡 API

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/` | GET | Live dashboard |
| `/api/health` | GET | System health JSON |
| `/api/submit?count=N` | POST | Submit N jobs |
| `/api/burst` | POST | Burst mode (50 rapid jobs) |
| `/api/events` | GET | SSE event stream |

## 🧪 What to Test

- ✔ Watch workers crash and self-heal in real-time
- ✔ Hit **Burst Mode** → see queue fill up and process
- ✔ Submit 100 jobs → observe stability under load
- ✔ Check the health API for system status

## 🔧 Tech Stack

- **Language**: Go (Golang)
- **Concurrency**: Goroutines + Channels
- **Transport**: HTTP + Server-Sent Events (SSE)
- **Dashboard**: Embedded HTML/CSS/JS (no external deps)
- **Architecture**: Supervisor pattern (inspired by Erlang/OTP)

---

*Built to demonstrate Go's power for building resilient, self-healing infrastructure.*
