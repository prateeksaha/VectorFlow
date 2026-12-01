package com.vectorflow.ingestion.config;

import io.qdrant.client.QdrantClient;
import io.qdrant.client.QdrantGrpcClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Configures the Qdrant gRPC client.
 *
 * <p>We use the gRPC client (not HTTP REST) for two reasons:
 * <ol>
 *   <li>Lower latency per upsert call — no HTTP header overhead.</li>
 *   <li>Streaming support for batch upserts over a single persistent connection.</li>
 * </ol>
 */
@Configuration
public class QdrantConfig {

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
