# System Design Document — Agentic AI System

## 1. Architecture Overview

The Agentic AI System is a **custom-built, multi-agent orchestration platform** that decomposes complex user tasks into multiple steps, assigns them to specialized AI agents, and streams results in real-time. It avoids black-box agent frameworks in favor of transparent, hand-crafted agent boundaries and orchestration logic.

### High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        Frontend (HTML/CSS/JS)                    │
│                   SSE Stream ◄──── /api/task POST                │
└────────────────────────┬────────────────────────────────────────┘
                         │ HTTP + SSE
┌────────────────────────▼────────────────────────────────────────┐
│                     FastAPI Server                               │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │                 Task Orchestrator                         │   │
│  │  ┌──────────┐  ┌──────────────┐  ┌────────────────┐     │   │
│  │  │ Planner  │  │ Batch Manager│  │ Retry Manager  │     │   │
│  │  │ Agent    │  │ (Manual)     │  │ (Exp. Backoff) │     │   │
│  │  └──────────┘  └──────────────┘  └────────────────┘     │   │
│  └──────────────────────┬───────────────────────────────────┘   │
│                         │                                        │
│  ┌──────────────────────▼───────────────────────────────────┐   │
│  │              Specialized Agents                           │   │
│  │  ┌──────────┐ ┌──────────┐ ┌────────┐ ┌────────────┐    │   │
│  │  │Retriever │ │Analyzer  │ │Writer  │ │Summarizer  │    │   │
│  │  │Agent     │ │Agent     │ │Agent   │ │Agent       │    │   │
│  │  └──────────┘ └──────────┘ └────────┘ └────────────┘    │   │
│  └──────────────────────────────────────────────────────────┘   │
└────────────────────────┬────────────────────────────────────────┘
                         │ Redis Streams + Pub/Sub
┌────────────────────────▼────────────────────────────────────────┐
│                    Redis Message Queue                            │
│  ┌──────────────┐  ┌───────────────┐  ┌──────────────────┐     │
│  │ Task Stream   │  │ Result Stream │  │ Status Pub/Sub   │     │
│  │ (agentic:     │  │ (agentic:     │  │ (agentic:        │     │
│  │  tasks)       │  │  results)     │  │  status:{id})    │     │
│  └──────────────┘  └───────────────┘  └──────────────────┘     │
└─────────────────────────────────────────────────────────────────┘
```

## 2. Component Design

### 2.1 Agents

Each agent inherits from `BaseAgent` and implements a single `execute()` method. This is a **custom agent framework** — no LangChain, CrewAI, or AutoGen is used.

| Agent | Responsibility | LLM Temp | Max Tokens |
|-------|---------------|----------|------------|
| **PlannerAgent** | Decomposes tasks into 3-6 ordered steps | 0.3 | 2000 |
| **RetrieverAgent** | Gathers information on topics | 0.4 | 3000 |
| **AnalyzerAgent** | Analyzes data and finds insights | 0.3 | 3000 |
| **WriterAgent** | Produces polished written content | 0.7 | 4000 |
| **SummarizerAgent** | Condenses content into summaries | 0.3 | 2000 |

**Agent boundaries are enforced through:**
- Abstract base class with clear interface contract
- Each agent has a single system prompt defining its role
- No agent can call another agent directly — all communication flows through the orchestrator via Redis

### 2.2 Task Orchestrator

The orchestrator manages the entire lifecycle:

```
User Task ──► Planner ──► BatchManager ──► Agent Execution ──► Assembly ──► SSE Stream
                              │
                    ┌─────────┴──────────┐
                    │  Dependency Graph   │
                    │  Analysis           │
                    │                     │
                    │  Batch 1: [Step 1, Step 2]  (parallel)
                    │  Batch 2: [Step 3]           (depends on Batch 1)
                    │  Batch 3: [Step 4, Step 5]  (depends on Batch 2)
                    └─────────────────────┘
```

### 2.3 Manual Batching Logic

The `BatchManager` implements dependency-aware batching:

1. **Build dependency graph** — Each step declares dependencies by step ID
2. **Topological sort** — Find steps with all dependencies resolved
3. **Group into batches** — Pack independent steps into batches (max `MAX_BATCH_SIZE`)
4. **Execute in order** — Batches run sequentially; steps within a batch run in parallel

This is **manual batching** — we control grouping, sizing, and execution order. No framework magic.

### 2.4 Message Queue (Redis)

Redis serves dual purposes:

| Feature | Redis Mechanism | Purpose |
|---------|----------------|---------|
| Task/Step messaging | **Redis Streams** | Durable, ordered message delivery with consumer groups |
| Real-time events | **Redis Pub/Sub** | Low-latency SSE streaming to frontend |
| State persistence | **Redis Key-Value** | Task state storage with TTL |

**Why Redis over Kafka/RabbitMQ?**
- Simpler operational overhead for this scale
- Native support for both streams and pub/sub
- Built-in persistence with AOF
- Sub-millisecond latency

### 2.5 Retry & Failure Handling

```
Step Execution
    │
    ├── Success ──► Continue pipeline
    │
    └── Failure
         │
         ├── Attempt < MAX_RETRIES
         │    │
         │    └── Wait (exponential backoff + jitter)
         │         delay = base * 2^attempt + random(0, 30% of delay)
         │         │
         │         └── Retry step
         │
         └── Attempt >= MAX_RETRIES
              │
              └── Add to Dead Letter Queue
                   │
                   └── Continue pipeline (graceful degradation)
```

### 2.6 Streaming Architecture

```
Orchestrator ──► StreamEvent ──► SSE Format ──► HTTP Response ──► Browser EventSource
                                                                        │
                                                              ┌─────────┴──────────┐
                                                              │ event: status      │
                                                              │ event: step_plan   │
                                                              │ event: step_complete│
                                                              │ event: done        │
                                                              └────────────────────┘
```

## 3. Data Flow

```
1. User submits task via POST /api/task
2. FastAPI creates TaskRequest and calls orchestrator.process_task()
3. Orchestrator yields StreamEvent objects (Python async generator)
4. FastAPI wraps generator in StreamingResponse (SSE)
5. For each phase:
   a. PLANNING: PlannerAgent decomposes task → yields step_plan events
   b. BATCHING: BatchManager creates execution batches
   c. EXECUTION: Each batch runs in parallel → yields step_complete events
   d. ASSEMBLY: Final output composed → yields done event
6. All messages simultaneously published to Redis for durability
7. Frontend processes SSE events to update UI in real-time
```

## 4. Technology Justification

| Choice | Alternatives Considered | Reason |
|--------|------------------------|--------|
| Custom agents | LangChain, CrewAI | Full control over agent boundaries; no hidden complexity |
| Redis Streams | Kafka, RabbitMQ | Right-sized for this workload; simpler ops |
| FastAPI + SSE | WebSocket, gRPC | SSE is simpler, natively supported in browsers |
| Gemini API | OpenAI, local LLM | Free tier, good quality, async support |
| Vanilla JS | React, Vue | No build step; lightweight for this UI |

## 5. Scalability Considerations

### Current Design (Single Process)
- All agents run in-process as async tasks
- Redis handles message persistence
- Suitable for moderate concurrent users

### Horizontal Scaling Path
1. **Agent Workers**: Extract agents into separate worker processes consuming from Redis Streams
2. **Load Balancer**: Add Nginx/Traefik in front of multiple FastAPI instances
3. **Agent Pools**: Dedicated consumer groups per agent type for independent scaling
4. **Rate Limiting**: Per-user rate limits via Redis counters
