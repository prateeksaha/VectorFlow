package com.vectorflow.demo;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * VectorStore Demo — Spring AI VectorStore vs Raw gRPC Client.
 *
 * <p>This module runs alongside (not instead of) the ingestion and retrieval
 * services. It hits the same Qdrant collection using two different approaches:
 *
 * <ul>
 *   <li><strong>Approach 1 — Spring AI VectorStore</strong> (new):
 *       {@code vectorStore.add(docs)} / {@code vectorStore.similaritySearch(req)}
 *       — Spring AI handles embedding, gRPC, and type conversion internally.</li>
 *   <li><strong>Approach 2 — Raw gRPC client</strong> (what you already know):
 *       {@code QdrantClient.searchAsync(SearchPoints...)} — same code as your
 *       {@code RetrievalService}, manually building every request object.</li>
 * </ul>
 *
 * <p>Endpoints:
 * <ul>
 *   <li>{@code POST /demo/ingest}         — store a document via VectorStore.add()</li>
 *   <li>{@code GET  /demo/search/spring}  — search via VectorStore.similaritySearch()</li>
 *   <li>{@code GET  /demo/search/raw}     — search via raw QdrantClient (same as retrieval-service)</li>
 *   <li>{@code GET  /demo/compare}        — run BOTH and show results side-by-side</li>
 * </ul>
 *
 * <p>Port: {@code 8082} (ingestion=8080, retrieval=8081, this=8082)
 */
@SpringBootApplication
public class VectorStoreDemoApplication {

    public static void main(String[] args) {
        SpringApplication.run(VectorStoreDemoApplication.class, args);
    }
}
