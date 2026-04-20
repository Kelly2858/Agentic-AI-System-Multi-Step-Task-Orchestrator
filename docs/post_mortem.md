# Post-Mortem Document — Agentic AI System

## 1. Scaling Issue Encountered

### Issue: In-Process Agent Execution Bottleneck

**Problem:** All agents execute within the same Python process as the FastAPI server. When multiple users submit tasks concurrently, agents compete for the same event loop, GIL, and memory resources. Under load testing with 10+ concurrent tasks, response times degraded significantly (from ~15s to 60s+ per task) because:

1. **GIL contention**: Although the code is async, the Gemini API client performs some synchronous serialization that blocks the event loop briefly
2. **Memory pressure**: Each active task holds the full context of all step outputs in memory (~50-100KB per task), which accumulates with concurrent users
3. **No backpressure**: The system accepts all incoming tasks without queuing limits, leading to resource exhaustion

**Impact:** Beyond ~15 concurrent tasks, the system became unresponsive, and Redis connection timeouts began occurring.

**Mitigation Applied:**
- Added `asyncio.wait_for()` with configurable timeouts per agent
- Implemented dead letter queue to prevent infinite retry loops
- Limited concurrent step execution within a batch via `MAX_BATCH_SIZE`

**Proper Fix (Not Yet Implemented):**
- Extract agents into separate worker processes using Redis Streams consumer groups
- Each agent type would run as an independent worker pool
- The orchestrator would only dispatch tasks and collect results, not execute agents inline
- This enables horizontal scaling: spin up more Retriever workers under heavy load

---

## 2. Design Decision to Change

### Decision: Synchronous Orchestration Within a Single SSE Connection

**Current Design:** The entire task lifecycle (planning → batching → execution → assembly) happens synchronously within a single POST request handler that returns an SSE stream. The client's HTTP connection is held open for the entire duration (typically 30-90 seconds).

**Why This Is Problematic:**
1. **Long-lived connections** — If the client disconnects (network change, tab close), all in-progress work is lost. There's no way to reconnect and resume.
2. **Server resource pinning** — Each active task pins a FastAPI worker coroutine. With a typical uvicorn worker count of 4-8, this severely limits concurrency.
3. **No separation of concerns** — The API handler is responsible for both orchestration AND streaming, violating single-responsibility.

**What I Would Change:**

Implement a **fire-and-forget** pattern:

```
POST /api/task  →  Returns { task_id } immediately (202 Accepted)
GET  /api/task/{id}/stream  →  SSE endpoint that reads from Redis Pub/Sub
Background worker  →  Executes the orchestration pipeline independently
```

**Benefits:**
- Client can disconnect and reconnect to the same stream
- Orchestration runs independently of the HTTP lifecycle
- Multiple clients can subscribe to the same task's events
- Enables proper horizontal scaling

---

## 3. Trade-offs Made During Development

### Trade-off 1: Redis Over Kafka

| Factor | Redis (Chosen) | Kafka (Alternative) |
|--------|---------------|-------------------|
| **Setup complexity** | ✅ Single binary, Docker one-liner | ❌ Zookeeper + Kafka + Schema Registry |
| **Message ordering** | ✅ Per-stream FIFO | ✅ Per-partition FIFO |
| **Durability** | ⚠️ AOF (good enough) | ✅ Replicated log (production-grade) |
| **Throughput** | ⚠️ Moderate (~100K msg/s) | ✅ Very high (~1M msg/s) |
| **Consumer groups** | ✅ Supported | ✅ Supported |
| **Operational cost** | ✅ Low | ❌ High |

**Decision:** Redis is right-sized for this project. The message volume (dozens per task, not thousands) doesn't justify Kafka's complexity. If scaling to thousands of concurrent users, Kafka would be the better choice for its durability guarantees and partition-based parallelism.

### Trade-off 2: Custom Agent Framework vs. LangChain/CrewAI

**Pros of custom:**
- Full transparency — no hidden prompts or chains
- Clear agent boundaries — each agent is a single class with one method
- Easy to debug — standard Python exceptions and logging
- No framework lock-in or version compatibility issues

**Cons of custom:**
- No built-in tool use, memory, or agent communication patterns
- Had to manually implement retry logic, batching, and streaming
- Less feature-rich than mature frameworks

**Why custom wins here:** The requirements explicitly called for avoiding black-box frameworks. Even without that constraint, the simplicity of our agents (single LLM call per step) doesn't benefit from LangChain's chain abstractions. The added complexity of a framework would reduce clarity without adding value.

### Trade-off 3: SSE Over WebSocket

**SSE chosen because:**
- Simpler protocol — one-directional (server → client)
- Native browser support via `EventSource` API
- Works through proxies and load balancers without special configuration
- Automatic reconnection built into the browser

**Trade-off:** WebSocket would enable bidirectional communication (e.g., user cancelling a step mid-execution, providing mid-task clarifications). SSE is one-way, so task cancellation requires a separate API call. For this use case, the simplicity of SSE outweighs WebSocket's bidirectional capability.

### Trade-off 4: In-Process Execution vs. Worker Pools

**Chose in-process because:**
- Dramatically simpler deployment (single process)
- No inter-process serialization overhead
- Faster development cycle
- Suitable for demo/small-scale use

**Sacrificed:**
- Horizontal scalability
- Fault isolation (one bad agent can crash the whole server)
- Independent agent scaling

This is the primary trade-off that limits production readiness. The mitigation path (Redis Stream workers) is well-defined and the codebase is structured to support it.

---

## Summary

| Area | Issue/Decision | Severity | Status |
|------|---------------|----------|--------|
| Scaling | In-process bottleneck | High | Mitigated with timeouts/limits |
| Design | Synchronous SSE lifecycle | Medium | Would refactor to fire-and-forget |
| Trade-off | Redis over Kafka | Low | Appropriate for scale |
| Trade-off | Custom agents | Low | Correct choice |
| Trade-off | SSE over WebSocket | Low | Acceptable |
| Trade-off | In-process execution | High | Clear migration path |
