package com.vectorflow.mcp.config;

import io.qdrant.client.QdrantClient;
import io.qdrant.client.QdrantGrpcClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Configures the Qdrant gRPC client used by {@link com.vectorflow.mcp.tools.IngestionStatusTool}
 * to check whether a document's chunks are present in the vector store.
 */
@Configuration
public class QdrantConfig {

    @Value("${vectorflow.qdrant.host:localhost}")
    private String host;

    @Value("${vectorflow.qdrant.port:6334}")
    private int port;

    @Value("${vectorflow.qdrant.collection-name:vectorflow-docs}")
    private String collectionName;

    @Bean
    public QdrantClient qdrantClient() {
        return new QdrantClient(QdrantGrpcClient.newBuilder(host, port, false).build());
    }

    /**
     * Exposes the collection name as a plain {@code String} bean so it can
     * be injected by name in the same way as the other modules.
     */
    @Bean(name = "qdrantCollectionName")
    public String qdrantCollectionName() {
        return collectionName;
    }
}
