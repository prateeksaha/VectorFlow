package com.vectorflow.retrieval;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Entry-point for the VectorFlow Retrieval Service.
 *
 * <p>Exposes a REST API for semantic similarity search over the Qdrant
 * vector collection populated by the Ingestion Service.
 *
 * <p>Virtual threads are enabled via {@code spring.threads.virtual.enabled=true}
 * in {@code application.yml} — each HTTP request (which blocks on the
 * embedding API + Qdrant gRPC) runs on a cheap virtual thread.
 */
@SpringBootApplication
public class RetrievalApplication {

    public static void main(String[] args) {
        SpringApplication.run(RetrievalApplication.class, args);
    }
}
