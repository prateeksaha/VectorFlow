package com.vectorflow.retrieval.config;

import io.qdrant.client.QdrantClient;
import io.qdrant.client.QdrantGrpcClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Qdrant gRPC client configuration for the retrieval service.
 * Intentionally identical to the ingestion-side config — both services
 * point at the same Qdrant instance but via independent connections.
 */
@Configuration
public class QdrantRetrievalConfig {

    @Value("${vectorflow.qdrant.host:localhost}")
    private String host;

    @Value("${vectorflow.qdrant.port:6334}")
    private int port;

    @Value("${vectorflow.qdrant.use-tls:false}")
    private boolean useTls;

    @Value("${vectorflow.qdrant.collection-name:vectorflow-docs}")
    private String collectionName;

    @Bean
    public QdrantClient qdrantClient() {
        return new QdrantClient(
                QdrantGrpcClient.newBuilder(host, port, useTls).build()
        );
    }

    @Bean
    public String qdrantCollectionName() {
        return collectionName;
    }
}
