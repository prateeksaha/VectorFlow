# VectorFlow 🚀

> **Event-driven RAG ingestion + Self-RAG agentic retrieval** — Spring AI + Kafka + Qdrant + LangGraph  
> *Production-grade. Not a notebook.*

---

## What is VectorFlow?

VectorFlow is a two-service system built for learning and production use:

| Service | Port | What it does |
|---|---|---|
| **Ingestion Service** | `:8080` | Consumes Kafka events → chunks text → embeds with Ollama → upserts into Qdrant |
| **Retrieval Service** | `:8081` | Two modes: plain vector search **and** a full LangGraph Self-RAG agentic pipeline |

The retrieval service ships with **two independent query modes**:

| Endpoint | Mode | What it returns |
|---|---|---|
| `POST /api/v1/search` | Plain vector search | Raw ranked chunks from Qdrant |
| `POST /api/v1/rag/ask` | LangGraph Self-RAG agent | LLM-synthesised answer + full execution trace |

---

## Architecture

```
                        ┌─────────────────────────────────────────────────┐
                        │              Kafka Cluster                       │
  Producer              │                                                  │
  (any service)  ──────▶│  vectorflow.document-ingest  (3 partitions)     │
                        │  vectorflow.document-ingest.DLT  (dead-letter)  │
                        │  vectorflow.model-change                         │
                        │  vectorflow.re-embed  (3 partitions)            │
                        └────────────────┬────────────────────────────────┘
                                         │
                             ┌───────────▼───────────┐
                             │   Ingestion Service   │  Spring Boot 3.3
                             │   (Java 21 vThreads)  │  Port :8080
                             │                       │
                             │  ┌─────────────────┐  │
                             │  │ Idempotency      │  │◀── Redis
                             │  │ Guard (Redis)    │  │
                             │  └────────┬────────┘  │
                             │           │            │
                             │  ┌────────▼────────┐  │
                             │  │ Chunking Service │  │
                             │  │ (sliding window) │  │
                             │  └────────┬────────┘  │
                             │           │            │
                             │  ┌────────▼────────┐  │
                             │  │ Spring AI        │  │◀── Ollama (local)
                             │  │ EmbeddingModel   │  │    nomic-embed-text
                             │  └────────┬────────┘  │
                             │           │            │
                             │  ┌────────▼────────┐  │
                             │  │ Qdrant gRPC      │  │──▶ Qdrant :6334
                             │  │ Upsert / Delete  │  │
                             │  └─────────────────┘  │
                             │                       │
                             │  ┌─────────────────┐  │
                             │  │ Kafka Streams    │  │  Re-indexing topology
                             │  │ Re-Index Topo    │  │  (model drift detection)
                             │  └─────────────────┘  │
                             └───────────────────────┘

                             ┌───────────────────────────────────────────────────┐
                             │             Retrieval Service                      │  Spring Boot 3.3
  REST Client  ◀────────────│         (Java 21 vThreads)                        │  Port :8081
                             │                                                   │
                             │  ── Mode 1: Plain Vector Search ───────────────── │
                             │  POST /api/v1/search                              │
                             │  GET  /api/v1/search?q=...                        │
                             │  embed query → Qdrant ANN → ranked chunks         │
                             │                                                   │
                             │  ── Mode 2: Self-RAG LangGraph Agent ───────────── │
                             │  POST /api/v1/rag/ask                             │
                             │  GET  /api/v1/rag/ask?q=...                       │
                             │                                                   │
                             │  ┌─────────────────────────────────────────────┐  │
                             │  │            SELF-RAG RETRY LOOP              │  │
                             │  │                                             │  │
                             │  │  [RagNode]        embed + Qdrant ANN        │  │◀── Ollama
                             │  │       │                                     │  │    nomic-embed-text
                             │  │  [GradeNode]      LLM: chunk relevant?      │  │◀── Ollama llama3
                             │  │       │                                     │  │
                             │  │       ├─(no docs)──────────────▶ END        │  │
                             │  │       │           EDGE 1                    │  │
                             │  │  [GenerateNode]   LLM: write answer         │  │◀── Ollama llama3
                             │  │       │                                     │  │
                             │  │  [ReflectNode]    LLM: is answer good?      │  │◀── Ollama llama3
                             │  │       │                                     │  │
                             │  │       ├─(good)─────────────────▶ END        │  │
                             │  │       │           EDGE 2                    │  │
                             │  │  [QueryRewriteNode] LLM: rewrite query      │  │◀── Ollama llama3
                             │  │       │           smarter                   │  │
                             │  │       └── retryCount++ ──────────────────── ┘  │
                             │  │           (loops back to RagNode)              │
                             │  └─────────────────────────────────────────────┘  │
                             └───────────────────────────────────────────────────┘

  Observability: Prometheus :9090 → Grafana :3000
```

---

## LangGraph Self-RAG Pipeline

The retrieval service implements a **Self-RAG (Corrective RAG)** pattern modelled on LangGraph concepts — entirely in Java with no Python dependency.

### What is LangGraph?

LangGraph is a framework for building **stateful, multi-step AI pipelines** with cycles (loops). Instead of calling an LLM once and returning the result, the agent can:
- Judge the quality of its own answer
- Decide to retry with a smarter query
- Loop back through retrieval until the answer is good enough

### The 5 Nodes

| Node | Class | What it does |
|---|---|---|
| **RagNode** | `nodes/RagNode.java` | Embeds query → ANN search in Qdrant → `retrievedChunks` |
| **GradeNode** | `nodes/GradeNode.java` | LLM asks "yes/no: is this chunk relevant?" for each chunk → `relevantChunks` |
| **GenerateNode** | `nodes/GenerateNode.java` | LLM synthesises grounded answer from relevant chunks → `answer` |
| **ReflectNode** | `nodes/ReflectNode.java` | LLM judges its own answer: "good" or "retry" → `reflectDecision` |
| **QueryRewriteNode** | `nodes/QueryRewriteNode.java` | LLM rewrites query with better keywords for the next loop → `rewrittenQuery` |

### The 2 Conditional Edges

```
After GradeNode:
  gradeDecision = "generate"         → proceed to GenerateNode
  gradeDecision = "no_relevant_docs" → EXIT with fallback message

After ReflectNode:
  reflectDecision = "good"  → EXIT with answer (success)
  reflectDecision = "retry" → go to QueryRewriteNode → loop back
```

### The Retry Loop (Cycle)

```
[START]
   │
   ▼
┌──────────────────────────────────────────────────────────────┐
│                     SELF-RAG RETRY LOOP                      │
│                                                              │
│  [RagNode]           Node 1: embed + retrieve from Qdrant    │
│      │               uses activeQuery() — picks up           │
│      │               rewrittenQuery automatically on retry   │
│      ▼                                                       │
│  [GradeNode]         Node 2: LLM grades each chunk (yes/no)  │
│      │                                                       │
│      ├─(no_relevant_docs)──────────────────────▶ END (fallback)
│      │                       CONDITIONAL EDGE 1              │
│      ▼ (generate)                                            │
│  [GenerateNode]      Node 3: LLM writes answer from chunks   │
│      │                                                       │
│      ▼                                                       │
│  [ReflectNode]       Node 4: LLM judges its own answer       │
│      │                                                       │
│      ├─(good)──────────────────────────────────▶ END (success)
│      │                       CONDITIONAL EDGE 2              │
│      ▼ (retry, if retryCount < maxRetries)                   │
│  [QueryRewriteNode]  Node 5: LLM rewrites query smarter      │
│      │                                                       │
│      └── retryCount++ ───────────────────────────────────────┘
│                       (loops back to RagNode)
│
└─── if retryCount >= maxRetries → END (best answer so far)
```

### GraphState — The Shared Notebook

Every node reads from and writes to `GraphState` (an immutable Java record).
Each node returns a new copy with only its own fields updated — mirroring Python
LangGraph's `TypedDict` reducer pattern.

| Field | Written by | Read by |
|---|---|---|
| `query` | caller | RagNode, ReflectNode, QueryRewriteNode |
| `retrievedChunks` | RagNode | GradeNode |
| `relevantChunks` | GradeNode | GenerateNode |
| `gradeDecision` | GradeNode | Pipeline (Conditional Edge 1) |
| `answer` | GenerateNode | ReflectNode, caller |
| `reflectDecision` | ReflectNode | Pipeline (Conditional Edge 2) |
| `rewrittenQuery` | QueryRewriteNode | RagNode (next loop iteration) |
| `retryCount` | Pipeline loop | Pipeline (loop guard) |
| `maxRetries` | caller (default: 2) | Pipeline (loop guard) |

### Python LangGraph Equivalent

```python
# What your Java code does, expressed in Python LangGraph:

graph = StateGraph(GraphState)
graph.add_node("retrieve",  rag_node)
graph.add_node("grade",     grade_node)
graph.add_node("generate",  generate_node)
graph.add_node("reflect",   reflect_node)
graph.add_node("rewrite",   query_rewrite_node)

graph.set_entry_point("retrieve")
graph.add_edge("retrieve", "grade")
graph.add_conditional_edges("grade",   route_after_grade,   {"generate": "generate", "no_relevant_docs": END})
graph.add_edge("generate", "reflect")
graph.add_conditional_edges("reflect", route_after_reflect, {"good": END, "retry": "rewrite"})
graph.add_edge("rewrite", "retrieve")   # ← the cycle / loop-back

app = graph.compile()
result = app.invoke({"query": "What is the refund policy?"})
```

---

## Module Layout

```
vectorflow-parent/
├── common/                          # Shared records: events, DTOs
│   └── src/main/java/com/vectorflow/common/
│       ├── event/
│       │   ├── DocumentIngestEvent.java   # Kafka event (UPSERT / DELETE / RE_EMBED)
│       │   └── DeadLetterEvent.java       # DLQ envelope
│       └── model/
│           ├── ChunkEmbeddingResult.java  # In-memory pipeline result
│           ├── SearchRequest.java         # REST API request
│           └── SearchResult.java          # REST API result
│
├── ingestion-service/               # Kafka consumer + embedding + Qdrant upsert
│   └── src/main/java/com/vectorflow/ingestion/
│       ├── IngestionApplication.java
│       ├── config/
│       │   ├── KafkaConfig.java          # Topics, consumer factory, error handler, DLQ
│       │   ├── QdrantConfig.java         # gRPC client
│       │   ├── RedisConfig.java          # Idempotency store
│       │   └── ThreadingConfig.java      # Virtual-thread executor (Java 21)
│       ├── consumer/
│       │   ├── DocumentIngestionConsumer.java   # @KafkaListener — main pipeline
│       │   ├── IngestionErrorHandler.java        # DLQ publisher
│       │   └── IngestionProcessingException.java
│       ├── chunking/
│       │   └── DocumentChunkingService.java     # Sliding-window token splitter
│       ├── embedding/
│       │   └── EmbeddingPipelineService.java    # Spring AI embed + deterministic UUID
│       ├── idempotency/
│       │   └── IdempotencyService.java          # Redis set/get with TTL
│       ├── qdrant/
│       │   ├── QdrantVectorService.java         # upsert, deleteByDocumentId
│       │   └── QdrantCollectionInitializer.java # Create collection on startup
│       ├── streams/
│       │   └── ReIndexingTopology.java          # Kafka Streams model-drift topology
│       └── metrics/
│           └── IngestionMetrics.java            # Micrometer counters + histograms
│
├── retrieval-service/               # REST API — plain search + Self-RAG agent
│   └── src/main/java/com/vectorflow/retrieval/
│       ├── RetrievalApplication.java
│       ├── config/
│       │   └── QdrantRetrievalConfig.java       # Qdrant gRPC client + collection name bean
│       ├── controller/
│       │   ├── RetrievalController.java         # POST + GET /api/v1/search  (plain search)
│       │   ├── RagController.java               # POST + GET /api/v1/rag/ask (Self-RAG agent)
│       │   └── GlobalExceptionHandler.java      # RFC-7807 Problem Detail
│       ├── dto/
│       │   ├── SearchResponse.java              # Plain search response envelope
│       │   └── RagResponse.java                 # Self-RAG response with full execution trace
│       ├── service/
│       │   └── RetrievalService.java            # embed query → Qdrant ANN → results
│       └── langgraph/                           # ── LangGraph Self-RAG pipeline ──
│           ├── GraphNode.java                   # Functional interface all nodes implement
│           ├── GraphState.java                  # Immutable shared state (the "notebook")
│           ├── LangGraphRagPipeline.java        # Compiled graph: nodes + edges + retry loop
│           └── nodes/
│               ├── RagNode.java                 # Node 1: embed query + Qdrant ANN search
│               ├── GradeNode.java               # Node 2: LLM relevance grader (yes/no per chunk)
│               ├── GenerateNode.java            # Node 3: LLM answer synthesis from chunks
│               ├── ReflectNode.java             # Node 4: LLM self-judges answer quality
│               └── QueryRewriteNode.java        # Node 5: LLM rewrites query for retry
│
├── monitoring/
│   ├── prometheus.yml               # Scrape config for both services
│   └── grafana/
│       ├── provisioning/            # Auto-provisioned datasource + dashboard
│       └── dashboards/vectorflow.json
│
├── docker-compose.yml               # Zookeeper, Kafka, Qdrant, Redis, Prometheus, Grafana
├── .env.example                     # Environment variable template (copy to .env)
└── README.md
```

---

## Prerequisites

| Tool | Version | Notes |
|---|---|---|
| Java | 21 (LTS) | Virtual threads, records, pattern matching |
| Maven | 3.9+ | Multi-module build |
| Docker + Docker Compose | 24+ | All infra runs in containers |
| Ollama | Latest | Free local embeddings — no API key needed |

> ⚠️ **Important:** If you have Kafka installed locally via Homebrew, stop it first —  
> it conflicts with Docker Kafka on port 9092.
> ```bash
> brew services stop kafka
> brew services stop zookeeper
> ```

---

## Quick Start

### 1. Install & start Ollama

```bash
# Install
brew install ollama

# Start Ollama server
ollama serve &

# Pull the embedding model (~274 MB) — used by both ingestion and retrieval
# for converting text into vectors. MUST be the same model in both services.
ollama pull nomic-embed-text

# Pull the chat model (~4.7 GB) — used by the LangGraph Self-RAG pipeline
# for GradeNode, GenerateNode, ReflectNode and QueryRewriteNode.
# Any Ollama chat model works — swap via CHAT_MODEL env var.
ollama pull llama3

# Verify embedding model works
curl http://localhost:11434/api/embeddings \
  -d '{"model":"nomic-embed-text","prompt":"hello world"}'
# Should return a JSON array of 768 floats

# Verify chat model works
curl http://localhost:11434/api/chat \
  -d '{"model":"llama3","messages":[{"role":"user","content":"say hi"}],"stream":false}'
# Should return a JSON response with a message
```

> 💡 **Smaller chat models** if you have limited RAM:
> ```bash
> ollama pull phi3        # ~2.3 GB — fast, good quality
> ollama pull mistral     # ~4.1 GB — excellent quality
> ollama pull tinyllama   # ~600 MB — smallest, lower quality
> ```
> Then set `CHAT_MODEL=phi3` (or whichever you chose) before starting the retrieval service.

### 2. Start infrastructure

```bash
docker compose up -d
```

This starts: Zookeeper, Kafka (all 4 topics pre-created), Qdrant, Redis, Prometheus, Grafana.

Verify everything is up:
```bash
docker compose ps
```

### 3. Build

```bash
mvn clean package -DskipTests
```

### 4. Run both services

```bash
# Run in background
java -jar ingestion-service/target/ingestion-service-1.0.0-SNAPSHOT.jar &
java -jar retrieval-service/target/retrieval-service-1.0.0-SNAPSHOT.jar &
```

Or run in separate terminal tabs (recommended — easier to read logs):
```bash
# Terminal 1
java -jar ingestion-service/target/ingestion-service-1.0.0-SNAPSHOT.jar

# Terminal 2
java -jar retrieval-service/target/retrieval-service-1.0.0-SNAPSHOT.jar
```

### 5. Verify services are healthy

```bash
curl http://localhost:8080/actuator/health   # Ingestion service
curl http://localhost:8081/actuator/health   # Retrieval service
```

Both should return `{"status":"UP"}`.

### 6. Ingest a document (test)

Embed and upsert a test document directly:

```bash
# Step 1 — embed text using Ollama
VECTOR=$(curl -s http://localhost:11434/api/embeddings \
  -d '{"model":"nomic-embed-text","prompt":"Your document text goes here."}' \
  | python3 -c "import sys,json; print(json.dumps(json.load(sys.stdin)['embedding']))")

# Step 2 — upsert into Qdrant
curl -X PUT http://localhost:6333/collections/vectorflow-docs/points \
  -H "Content-Type: application/json" \
  -d "{
    \"points\": [{
      \"id\": \"a1b2c3d4-0001-0001-0001-000000000001\",
      \"vector\": $VECTOR,
      \"payload\": {
        \"documentId\": \"doc-001\",
        \"chunkIndex\": 0,
        \"chunkText\": \"Your document text goes here.\",
        \"title\": \"My First Document\",
        \"modelId\": \"nomic-embed-text\"
      }
    }]
  }"
```

Or publish directly to Kafka (ingestion service processes it automatically):
```bash
docker exec -it vectorflow-kafka kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic vectorflow.document-ingest \
  --property "parse.key=true" \
  --property "key.separator=:"
```

### 7. Search (plain vector search)

```bash
# POST — full control
curl -X POST http://localhost:8081/api/v1/search \
  -H "Content-Type: application/json" \
  -d '{"query": "your search query", "topK": 5, "scoreThreshold": 0.70}'

# GET — quick test
curl "http://localhost:8081/api/v1/search?q=your+search+query"
```

Example response:
```json
{
  "query": "your search query",
  "results": [
    {
      "documentId": "doc-001",
      "chunkIndex": 0,
      "chunkText": "Your document text goes here.",
      "score": 0.77,
      "metadata": { "title": "My First Document", "modelId": "nomic-embed-text" }
    }
  ],
  "totalHits": 1,
  "searchedAt": "2024-01-01T12:00:00Z"
}
```

---

### 8. Ask the Self-RAG Agent (LangGraph pipeline)

This endpoint runs the full 5-node Self-RAG graph — not just retrieval, but
grading → generation → reflection → optional retry with rewritten query.

```bash
# POST — full control
curl -X POST http://localhost:8081/api/v1/rag/ask \
  -H "Content-Type: application/json" \
  -d '{
    "query": "What is the refund policy?",
    "topK": 5,
    "scoreThreshold": 0.70
  }'

# GET — quick test (uses defaults: topK=5, threshold=0.70)
curl "http://localhost:8081/api/v1/rag/ask?q=What+is+the+refund+policy"

# GET — with custom params
curl "http://localhost:8081/api/v1/rag/ask?q=refund+policy&topK=3&threshold=0.65"
```

**Example response — answered on first attempt (no retry):**
```json
{
  "query": "What is the refund policy?",

  "answer": "Based on the provided context [Doc: doc-001, Chunk: 0], refunds are
             accepted within 30 days of purchase. Items must be unused and in their
             original packaging. Contact support@company.com to initiate a return.",

  "retrievedCount": 5,
  "relevantCount": 3,

  "gradeDecision":   "generate",
  "reflectDecision": "good",
  "retryCount":      0,
  "rewrittenQuery":  null,

  "relevantChunks": [
    {
      "documentId": "doc-001",
      "chunkIndex": 0,
      "chunkText": "Refunds are accepted within 30 days of purchase...",
      "score": 0.91,
      "metadata": { "title": "Return Policy", "modelId": "nomic-embed-text" }
    }
  ],
  "answeredAt": "2024-01-01T12:00:00Z"
}
```

**Example response — answered after 1 retry:**
```json
{
  "query": "What is the refund policy?",

  "answer": "According to context [Doc: doc-001], the return and cancellation
             policy allows merchandise returns within 30 days...",

  "retrievedCount": 5,
  "relevantCount": 2,

  "gradeDecision":   "generate",
  "reflectDecision": "good",
  "retryCount":      1,
  "rewrittenQuery":  "merchandise return cancellation terms and conditions policy",

  "relevantChunks": [ ... ],
  "answeredAt": "2024-01-01T12:00:01Z"
}
```

**What each response field tells you:**

| Field | Meaning |
|---|---|
| `answer` | The LLM-synthesised answer (or fallback message if nothing was found) |
| `retrievedCount` | Total chunks fetched from Qdrant by RagNode |
| `relevantCount` | Chunks that survived GradeNode's LLM relevance filter |
| `gradeDecision` | `"generate"` = had relevant chunks; `"no_relevant_docs"` = found nothing |
| `reflectDecision` | `"good"` = answer accepted; `"retry"` = last loop triggered a retry |
| `retryCount` | `0` = answered first try; `1` or `2` = retried that many times |
| `rewrittenQuery` | The smarter query used in the last retry (`null` if no retry happened) |
| `relevantChunks` | The actual chunks used as context for the LLM generation step |

---

## Inspecting the Vector Store (Qdrant)

After ingesting documents you can query Qdrant's REST API directly at **http://localhost:6333**
to see exactly what is stored — collection config, payloads, and raw vectors.

### 1. Check the collection health

```bash
curl -s http://localhost:6333/collections/vectorflow-docs | jq
```

<details>
<summary>Sample output</summary>

```json
{
  "result": {
    "status": "green",
    "optimizer_status": "ok",
    "points_count": 1,
    "segments_count": 8,
    "config": {
      "params": {
        "vectors": {
          "size": 768,
          "distance": "Cosine"
        }
      }
    }
  },
  "status": "ok"
}
```
</details>

| Field | Meaning |
|---|---|
| `status: green` | Collection is healthy |
| `points_count` | Total number of vector points stored |
| `size: 768` | Vector dimensions — matches `nomic-embed-text` output |
| `distance: Cosine` | Similarity metric used for ANN search |

---

### 2. List all stored points (payload only, no vector)

```bash
curl -s -X POST http://localhost:6333/collections/vectorflow-docs/points/scroll \
  -H "Content-Type: application/json" \
  -d '{
    "limit": 10,
    "with_payload": true,
    "with_vector": false
  }' | jq
```

<details>
<summary>Sample output</summary>

```json
{
  "result": {
    "points": [
      {
        "id": "a1b2c3d4-0001-0001-0001-000000000001",
        "payload": {
          "chunkIndex": 0,
          "chunkText": "VectorFlow is an event-driven RAG pipeline built with Spring AI, Kafka and Qdrant...",
          "documentId": "doc-001",
          "modelId": "nomic-embed-text",
          "title": "VectorFlow Overview"
        },
        "vector": null
      }
    ],
    "next_page_offset": null
  },
  "status": "ok"
}
```
</details>

> `"vector": null` is expected here — `"with_vector": false` suppresses it for readability.

Each point payload is built by `QdrantVectorService.toPointStruct()`:

| Payload Field | Source | Example |
|---|---|---|
| `documentId` | `ChunkEmbeddingResult.documentId()` | `"doc-001"` |
| `chunkIndex` | `ChunkEmbeddingResult.chunkIndex()` | `0`, `1`, `2` … |
| `chunkText` | `ChunkEmbeddingResult.chunkText()` | First 512 tokens of your content |
| `modelId` | `ChunkEmbeddingResult.modelId()` | `"nomic-embed-text"` |
| custom fields | `metadata` map on the event | `"author"`, `"category"`, etc. |

---

### 3. View points with the full vector

```bash
curl -s -X POST http://localhost:6333/collections/vectorflow-docs/points/scroll \
  -H "Content-Type: application/json" \
  -d '{
    "limit": 10,
    "with_payload": true,
    "with_vector": true
  }' | jq '{
    points: [.result.points[] | {
      id:                  .id,
      payload:             .payload,
      vector_dimensions:   (.vector | length),
      vector_first_5:      (.vector[:5]),
      vector_last_5:       (.vector[-5:])
    }]
  }'
```

<details>
<summary>Sample output</summary>

```json
{
  "points": [
    {
      "id": "a1b2c3d4-0001-0001-0001-000000000001",
      "payload": {
        "chunkIndex": 0,
        "chunkText": "VectorFlow is an event-driven RAG pipeline...",
        "documentId": "doc-001",
        "modelId": "nomic-embed-text",
        "title": "VectorFlow Overview"
      },
      "vector_dimensions": 768,
      "vector_first_5": [0.045318056, 0.049486864, -0.18633312, -0.03443955, 0.051230054],
      "vector_last_5":  [-0.003865485, -0.014486378, -0.03786003, -0.060243968, -0.004387811]
    }
  ]
}
```
</details>

**What those float numbers mean:**

```
Text: "VectorFlow is an event-driven RAG pipeline..."
         ↓  nomic-embed-text (Ollama)
Vector: [0.045, 0.049, -0.186, -0.034, 0.051, ... 763 more floats]
```

- Each float is a **dimension** in a 768-dimensional semantic space
- The **direction** of the vector (not magnitude) encodes the **meaning** of the text
- Two semantically similar texts produce vectors with **high cosine similarity** (close to `1.0`)
- Qdrant uses these for **ANN (Approximate Nearest Neighbour)** search via the HNSW index

To dump the complete raw 768-float vector for a single point:

```bash
curl -s -X POST http://localhost:6333/collections/vectorflow-docs/points/scroll \
  -H "Content-Type: application/json" \
  -d '{"limit": 1, "with_payload": false, "with_vector": true}' \
  | jq '.result.points[0].vector'
```

---

### 4. Filter points by documentId

```bash
curl -s -X POST http://localhost:6333/collections/vectorflow-docs/points/scroll \
  -H "Content-Type: application/json" \
  -d '{
    "filter": {
      "must": [{ "key": "documentId", "match": { "value": "doc-001" } }]
    },
    "with_payload": true,
    "with_vector": false,
    "limit": 20
  }' | jq
```

> This is exactly the filter used internally by `QdrantVectorService.deleteByDocumentId()`.

---

### 5. Live semantic similarity search

Embed a natural language query with Ollama, then ask Qdrant for the nearest neighbours:

```bash
# Step 1 — get the query vector from Ollama
QUERY_VECTOR=$(curl -s http://localhost:11434/api/embeddings \
  -H "Content-Type: application/json" \
  -d '{"model":"nomic-embed-text","prompt":"what is VectorFlow?"}' \
  | jq '.embedding')

# Step 2 — search Qdrant with that vector
curl -s -X POST http://localhost:6333/collections/vectorflow-docs/points/search \
  -H "Content-Type: application/json" \
  -d "{
    \"vector\": $QUERY_VECTOR,
    \"limit\": 5,
    \"with_payload\": true,
    \"with_vector\": false
  }" | jq '[.result[] | {score: .score, text: .payload.chunkText}]'
```

<details>
<summary>Sample output</summary>

```json
[
  {
    "score": 0.91,
    "text": "VectorFlow is an event-driven RAG pipeline built with Spring AI, Kafka and Qdrant..."
  }
]
```
</details>

The `score` is the **cosine similarity** between your query vector and the stored chunk vector:

| Score range | Meaning |
|---|---|
| `0.90 – 1.00` | Near-perfect semantic match |
| `0.75 – 0.90` | Strong match |
| `0.60 – 0.75` | Related but loose match |
| `< 0.60` | Likely unrelated |

> This is exactly what the **retrieval service** does on `POST /api/v1/search` — it embeds your query, calls Qdrant ANN search, and returns the top-K results above a configurable `scoreThreshold`.

---

### 6. Qdrant Web UI (no curl needed)

Browse collections and points visually at:

```
http://localhost:6333/dashboard
```

---

## Stopping & Restarting

### Stop everything

```bash
# 1. Stop Spring Boot services
pkill -f "ingestion-service"
pkill -f "retrieval-service"

# 2. Stop Docker containers
docker compose down
```

### Soft restart — keeps all data
Qdrant vectors, Kafka messages and Redis keys are **preserved**.

```bash
docker compose up -d
java -jar ingestion-service/target/ingestion-service-1.0.0-SNAPSHOT.jar &
java -jar retrieval-service/target/retrieval-service-1.0.0-SNAPSHOT.jar &
```

### Hard reset — wipes everything clean
Deletes all Qdrant vectors, Kafka offsets, Redis keys and Grafana state.

```bash
# Stop services first
pkill -f "ingestion-service"
pkill -f "retrieval-service"

# Tear down containers AND delete all volumes
docker compose down -v

# Start fresh
docker compose up -d

# Rebuild (only needed if you changed code)
mvn clean package -DskipTests

# Run services
java -jar ingestion-service/target/ingestion-service-1.0.0-SNAPSHOT.jar &
java -jar retrieval-service/target/retrieval-service-1.0.0-SNAPSHOT.jar &
```

### Quick reference

| Command | What it does |
|---|---|
| `pkill -f "ingestion-service"` | Stop ingestion service |
| `pkill -f "retrieval-service"` | Stop retrieval service |
| `docker compose down` | Stop Docker, **keep** data |
| `docker compose down -v` | Stop Docker, **delete** all data |
| `docker compose up -d` | Start infrastructure |
| `docker compose ps` | Check container status |
| `ollama serve &` | Start Ollama embedding server |

---

## Observability

| URL | What |
|---|---|
| `http://localhost:3000` | Grafana (admin / vectorflow) |
| `http://localhost:9090` | Prometheus |
| `http://localhost:8090` | Kafka UI — topics, consumer groups, lag |
| `http://localhost:6333/dashboard` | Qdrant Web UI — collections, vectors |
| `http://localhost:8080/actuator/health` | Ingestion service health |
| `http://localhost:8081/actuator/health` | Retrieval service health |
| `http://localhost:8080/actuator/prometheus` | Ingestion service raw metrics |
| `http://localhost:8081/actuator/prometheus` | Retrieval service raw metrics |

### Key Metrics

| Metric | Description |
|---|---|
| `vectorflow_ingestion_embedding_latency_ms` | p50/p95/p99 per-chunk embedding time |
| `vectorflow_ingestion_consumer_lag` | Kafka consumer lag gauge |
| `vectorflow_ingestion_events_total` | Events processed by type + outcome |
| `vectorflow_ingestion_dlq_total` | Events routed to dead-letter topic |
| `vectorflow_ingestion_idempotency_skips_total` | Duplicate events skipped |
| `vectorflow_ingestion_qdrant_upsert_latency_ms` | Qdrant batch upsert latency |
| `vectorflow_retrieval_query_latency_ms` | Query embedding latency |
| `vectorflow_retrieval_qdrant_search_latency_ms` | Qdrant ANN search latency |

---

## Ollama Models

VectorFlow uses two categories of Ollama model:

### Embedding Models

Used by **both services** to convert text → vectors. Must be **identical** in both
ingestion and retrieval so stored vectors and query vectors are comparable.

| Model | Pull command | Dimensions | Size | Quality |
|---|---|---|---|---|
| `nomic-embed-text` ✅ default | `ollama pull nomic-embed-text` | 768 | 274 MB | ⭐⭐⭐⭐ Great |
| `mxbai-embed-large` | `ollama pull mxbai-embed-large` | 1024 | 670 MB | ⭐⭐⭐⭐⭐ Best |
| `all-minilm` | `ollama pull all-minilm` | 384 | 46 MB | ⭐⭐⭐ Tiny & fast |

> ⚠️ If you change the embedding model, update `QDRANT_VECTOR_SIZE` in `.env` to match
> the new dimensions and run a **hard reset** (`docker compose down -v`) to recreate
> the Qdrant collection with the correct size.

Configure via: `EMBEDDING_MODEL=nomic-embed-text`

---

### Chat Models (LangGraph Self-RAG pipeline only)

Used by the **retrieval service LangGraph nodes** for grading, generation,
reflection and query rewriting. Does NOT affect ingestion.

| Model | Pull command | Size | Quality | Notes |
|---|---|---|---|---|
| `llama3` ✅ default | `ollama pull llama3` | 4.7 GB | ⭐⭐⭐⭐⭐ Excellent | Best overall |
| `mistral` | `ollama pull mistral` | 4.1 GB | ⭐⭐⭐⭐⭐ Excellent | Strong reasoning |
| `phi3` | `ollama pull phi3` | 2.3 GB | ⭐⭐⭐⭐ Great | Fast, low RAM |
| `tinyllama` | `ollama pull tinyllama` | 600 MB | ⭐⭐ Basic | Minimal RAM |

Configure via: `CHAT_MODEL=llama3`

> 💡 **Which chat model should you use?**
> - 16 GB RAM or more → `llama3` or `mistral`
> - 8 GB RAM → `phi3`
> - Under 8 GB RAM → `tinyllama` (quality will be noticeably lower)

---

## Swap Embedding Provider (Ollama → OpenAI)

If you want to use OpenAI instead of Ollama:

**1. Update both `pom.xml` files:**
```xml
<!-- Replace spring-ai-ollama-spring-boot-starter with: -->
<dependency>
    <groupId>org.springframework.ai</groupId>
    <artifactId>spring-ai-openai-spring-boot-starter</artifactId>
</dependency>
```

**2. Update both `application.yml` files:**
```yaml
spring:
  ai:
    openai:
      api-key: ${OPENAI_API_KEY}
      embedding:
        options:
          model: text-embedding-3-small   # 1536 dims
```

**3. Update `.env`:**
```
OPENAI_API_KEY=sk-...
EMBEDDING_MODEL=text-embedding-3-small
QDRANT_VECTOR_SIZE=1536
```

No other code changes — Spring AI's `EmbeddingModel` abstraction is provider-agnostic.

---

## Production Checklist

- [ ] Set `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=3` and use 3 Kafka brokers
- [ ] Enable Qdrant TLS (`vectorflow.qdrant.use-tls=true`)
- [ ] Use Redis Cluster or Redis Sentinel for HA idempotency store
- [ ] Store secrets (API keys) in Kubernetes Secrets or HashiCorp Vault
- [ ] Configure Kafka consumer group lag alerts in Grafana
- [ ] Set `vectorflow.idempotency.ttl-hours` based on your SLA window
- [ ] Add Qdrant payload index on `documentId` for fast delete performance
- [ ] Set JVM flags: `-XX:+UseZGC` for low-latency GC alongside virtual threads

---

## Performance Notes (Java 21)

- **Virtual threads** (`spring.threads.virtual.enabled=true`) — each Kafka
  listener and HTTP request parks cheaply during I/O (embedding API + Qdrant gRPC).
  No thread pool sizing needed.
- **3 Kafka partitions + `concurrency=3`** — 3 listener threads run in parallel,
  each on its own virtual thread for maximum throughput.
- **Deterministic Qdrant point UUIDs** — derived from `documentId + chunkIndex`
  so re-embedding the same document overwrites existing points, never duplicates.
- **Manual offset commit** (`MANUAL_IMMEDIATE`) — Kafka offset is only committed
  after Qdrant confirms the upsert, guaranteeing at-least-once delivery.
- **Idempotent Kafka producer** (`ENABLE_IDEMPOTENCE=true`) — prevents duplicate
  messages on producer retries.
