# VectorFlow 🚀

> **Event-driven RAG ingestion pipeline** — Spring AI + Kafka + Qdrant  
> *Production-grade. Not a notebook.*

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

                             ┌───────────────────────┐
                             │   Retrieval Service   │  Spring Boot 3.3
  REST Client  ◀────────────│   (Java 21 vThreads)  │  Port :8081
                             │                       │
                             │  POST /api/v1/search  │
                             │  GET  /api/v1/search  │
                             └───────────────────────┘

  Observability: Prometheus :9090 → Grafana :3000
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
├── retrieval-service/               # REST API for semantic search
│   └── src/main/java/com/vectorflow/retrieval/
│       ├── RetrievalApplication.java
│       ├── config/
│       │   └── QdrantRetrievalConfig.java
│       ├── controller/
│       │   ├── RetrievalController.java         # POST + GET /api/v1/search
│       │   └── GlobalExceptionHandler.java      # RFC-7807 Problem Detail
│       ├── dto/
│       │   └── SearchResponse.java
│       └── service/
│           └── RetrievalService.java            # embed query → Qdrant ANN → results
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

# Pull the embedding model (~274 MB, downloaded once and cached)
ollama pull nomic-embed-text

# Verify it works
curl http://localhost:11434/api/embeddings \
  -d '{"model":"nomic-embed-text","prompt":"hello world"}'
# Should return a JSON array of 768 floats
```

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

### 7. Search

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

## Embedding Models (Ollama)

| Model | Pull command | Dimensions | Size | Quality |
|---|---|---|---|---|
| `nomic-embed-text` ✅ default | `ollama pull nomic-embed-text` | 768 | 274 MB | ⭐⭐⭐⭐ Great |
| `mxbai-embed-large` | `ollama pull mxbai-embed-large` | 1024 | 670 MB | ⭐⭐⭐⭐⭐ Best |
| `all-minilm` | `ollama pull all-minilm` | 384 | 46 MB | ⭐⭐⭐ Tiny & fast |

> ⚠️ If you change the model, update `QDRANT_VECTOR_SIZE` in `.env` to match the
> new model's dimensions and run a **hard reset** (`docker compose down -v`) to
> recreate the Qdrant collection with the correct size.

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
