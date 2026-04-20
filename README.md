# 🤖 Agentic AI System — Multi-Step Task Orchestrator

A **premium, custom-built multi-agent AI system** that decomposes complex user tasks into intelligent steps, executes them through dependency-aware pipelines, and streams real-time progress via a modern glassmorphism interface.

> [!NOTE]
> **No black-box agent frameworks used.** Every agent, orchestration logic, batching algorithm, and retry mechanism is hand-crafted with full transparency and direct control.

---

## ✨ Features

- **🧠 Intelligent Task Planning** — AI-powered task decomposition into ordered, logical execution steps.
- **🔄 Multi-Agent Coordination** — 4 specialized agents (Retriever, Analyzer, Writer, Summarizer) collaborating in sync.
- **📦 Manual Batch Execution** — Dependency-aware grouping with parallel execution for maximum speed.
- **📡 Real-Time Streaming** — Server-Sent Events (SSE) provide live updates as agents work.
- **🛡️ Resilience & Recovery** — Exponential backoff with jitter, dead letter queues, and graceful degradation.
- **📊 Hybrid Messaging** — High-performance Redis Streams with an automatic **In-Memory Fallback** for local development.
- **💎 Premium Design** — Clean, "Big" minimal UI with glassmorphism aesthetics and animated status tracking.

---

## 🏗️ Architecture

```mermaid
graph TD
    User((User)) -->|POST /api/task| API[FastAPI Server]
    API -->|SSE Stream| UI[Modern Frontend]
    
    subgraph Orchestrator
        API --> Planner[Planner Agent]
        Planner --> Batcher[Batch Manager]
        Batcher --> Retry[Retry Manager]
    end
    
    subgraph AgentPool
        Retry --> R[Retriever]
        Retry --> A[Analyzer]
        Retry --> W[Writer]
        Retry --> S[Summarizer]
    end
    
    subgraph MessageQueue
        AgentPool <--> Redis[(Redis Streams)]
        AgentPool <--> Fallback[(In-Memory Fallback)]
    end
```

---

## 📁 Project Structure

```bash
├── backend/
│   ├── main.py                    # FastAPI entry point
│   ├── agents/                    # Specialized AI agents
│   ├── orchestrator/              # Planning & Batching logic
│   ├── messaging/                 # Redis & Fallback messaging
│   └── document_parser.py         # Multi-format doc extractor
├── frontend/
│   ├── index.html                 # Clean, Big UI
│   ├── style.css                  # Glassmorphism design system
│   └── app.js                     # SSE & Pipeline visualization
├── docs/                          # Architecture & Post-mortem
├── .env.example                   # Configuration template
└── docker-compose.yml             # Redis & App services
```

---

## 🚀 Quick Start

### Prerequisites
- **Python 3.11+**
- **Google Gemini API Key** ([Get one here](https://aistudio.google.com/app/apikey))
- **Redis** (Optional: system falls back to in-memory if Redis is unavailable)

### 1. Setup Environment
```bash
# Clone the repository
git clone <repository-url>
cd agentic-ai-system

# Create and activate virtual environment
python -m venv venv
source venv/bin/activate  # Windows: venv\Scripts\activate

# Install dependencies
pip install -r backend/requirements.txt
```

### 2. Configure
```bash
cp .env.example .env
# Edit .env and add your GEMINI_API_KEY
```

### 3. Run
```bash
python -m uvicorn backend.main:app --host 0.0.0.0 --port 8000
```
Navigate to **http://localhost:8000**

---

## 🔧 API Reference

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/` | GET | Premium Frontend UI |
| `/api/task` | POST | Submit task & start SSE stream |
| `/api/task/upload` | POST | Submit task with document context |
| `/health` | GET | System & Redis health status |
| `/api/system/stats` | GET | Batch & Retry performance metrics |

---

## 🧪 Core Design Philosophy

1. **Transparency**: Explicit agent classes instead of hidden framework abstractions.
2. **Deterministic Batching**: Uses topological sorting to group tasks that can run in parallel.
3. **Speed First**: Optimized for low latency using `gemini-2.5-flash-lite` and asynchronous execution.
4. **Visual Feedback**: The UI isn't just for show — it visualizes the *actual* execution graph in real-time.

---

## 📄 License
MIT License - 2024 Agentic AI Team
