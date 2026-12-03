# VectorFlow MCP Server

Exposes VectorFlow's retrieval and ingestion capabilities as a
[Model Context Protocol (MCP)](https://modelcontextprotocol.io/) server
built with **Spring AI 1.0 + Java 21**.

## What is MCP?

MCP is an open standard that lets AI assistants (Claude, Cursor, Continue, etc.)
call **Tools**, read **Resources**, and use **Prompts** from external servers.
Think of it as an HTTP API spec designed specifically for LLMs.

## Capabilities

| Type | Name | Description |
|---|---|---|
| 🔧 Tool | `search_documents` | Semantic nearest-neighbour search (plain retrieval) |
| 🔧 Tool | `ask_knowledge_base` | Full Self-RAG pipeline with grading, reflection, retry |
| 🔧 Tool | `ingest_document` | Publish a Kafka UPSERT event → chunk, embed, store |
| 🔧 Tool | `delete_document` | Publish a Kafka DELETE event → remove all vectors |
| 🔧 Tool | `get_ingestion_status` | Query Qdrant directly for chunk count by documentId |
| 📄 Resource | `vectorflow://collection/stats` | Qdrant collection stats (points, vectors, status) |
| 📄 Resource | `vectorflow://config/embedding-model` | Active embedding model & Ollama URL |
| 📄 Resource | `vectorflow://documents/{id}` | All stored chunks for a specific document |
| 💬 Prompt | `summarize_document` | Generate a document summary from stored chunks |
| 💬 Prompt | `compare_documents` | Compare and contrast two documents |
| 💬 Prompt | `explain_topic` | Search + explain a topic for a given audience |

## Transports

### Phase 1 — stdio (default)
The MCP client launches this JAR as a subprocess and communicates over stdin/stdout.
Works immediately with Claude Desktop and most IDE MCP clients.

**application.yml:**
```yaml
spring.ai.mcp.server.transport: STDIO
```

### Phase 2 — HTTP/SSE (remote)
Add this dependency to `pom.xml` and switch the transport:
```xml
<dependency>
    <groupId>org.springframework.ai</groupId>
    <artifactId>spring-ai-mcp-server-webmvc-spring-boot-starter</artifactId>
</dependency>
```
```yaml
spring.ai.mcp.server.transport: HTTP_SSE
```
This starts a standard Spring MVC server with `/sse` and `/messages` endpoints.
Any MCP client that supports HTTP/SSE (Cursor, VS Code extension, etc.) can connect.

## Quick Start

### Prerequisites
- Java 21+
- Qdrant running (`docker compose up qdrant`)
- Kafka running (`docker compose up kafka`)
- Ollama running with `nomic-embed-text` pulled
- retrieval-service running on port 8081

### Build
```bash
# From repo root
mvn -pl mcp-server package -DskipTests
```

### Run (stdio mode — for Claude Desktop)
Point Claude Desktop at the JAR. Copy `claude_desktop_config.json` block into:
- macOS: `~/Library/Application Support/Claude/claude_desktop_config.json`
- Windows: `%APPDATA%\Claude\claude_desktop_config.json`

Update the `-jar` path to the absolute path of the built JAR, then restart Claude Desktop.

### Run (standalone — for testing)
```bash
java --enable-preview \
  -jar mcp-server/target/mcp-server-1.0.0-SNAPSHOT.jar \
  --spring.ai.mcp.server.transport=STDIO
```

## Architecture

```
Claude Desktop / Cursor
        │
        │  stdin/stdout (stdio transport)
        ▼
 ┌─────────────────────────────┐
 │      mcp-server (this)      │
 │  Spring AI MCP Server Auto  │
 │                             │
 │  Tools  ──► retrieval-service (HTTP)
 │          ──► Kafka (ingest/delete events)
 │          ──► Qdrant (status checks)
 │  Resources ► Qdrant (read-only)
 │  Prompts ──► assembled locally
 └─────────────────────────────┘
```

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `OLLAMA_BASE_URL` | `http://localhost:11434` | Ollama base URL |
| `EMBEDDING_MODEL` | `nomic-embed-text` | Embedding model name |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka brokers |
| `QDRANT_HOST` | `localhost` | Qdrant gRPC host |
| `QDRANT_PORT` | `6334` | Qdrant gRPC port |
| `QDRANT_COLLECTION` | `vectorflow-docs` | Collection name |
| `RETRIEVAL_SERVICE_URL` | `http://localhost:8081` | retrieval-service base URL |
| `INGESTION_SERVICE_URL` | `http://localhost:8080` | ingestion-service base URL |
| `KAFKA_INGEST_TOPIC` | `document-ingest` | Kafka topic for ingest events |
