package com.vectorflow.demo.config;

import io.qdrant.client.QdrantClient;
import io.qdrant.client.QdrantGrpcClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Manual Qdrant gRPC client configuration — the "old way".
 *
 * <p><strong>Learning point:</strong>
 * Compare this class to what Spring AI VectorStore does automatically.
 *
 * <ul>
 *   <li><strong>With raw client (this class)</strong> — you must manually create
 *       the {@link QdrantClient} bean, inject host/port/tls from properties,
 *       and wire it into every service that needs it.</li>
 *   <li><strong>With Spring AI VectorStore</strong> — you add
 *       {@code spring-ai-qdrant-store-spring-boot-starter} to pom.xml,
 *       set {@code spring.ai.vectorstore.qdrant.*} in application.yml,
 *       and Spring Boot auto-creates the entire client and VectorStore bean
 *       with zero Java config code.</li>
 * </ul>
 *
 * <p>Both clients point at the same Qdrant instance so the comparison
 * endpoint can verify they return identical results.
 */
@Configuration
public class RawQdrantConfig {

    @Value("${spring.ai.vectorstore.qdrant.host:localhost}")
    private String host;

    @Value("${spring.ai.vectorstore.qdrant.port:6334}")
    private int port;

    @Value("${spring.ai.vectorstore.qdrant.use-tls:false}")
    private boolean useTls;

    @Value("${spring.ai.vectorstore.qdrant.collection-name:vectorflow-docs}")
    private String collectionName;

    /**
     * Raw Qdrant gRPC client — identical to what ingestion-service and
     * retrieval-service create in their own {@code QdrantConfig} classes.
     *
     * <p>Spring AI VectorStore creates its own client internally from the
     * {@code spring.ai.vectorstore.qdrant.*} properties — this bean is a
     * separate instance used only by {@link com.vectorflow.demo.service.RawGrpcSearchService}.
     */
    @Bean(name = "demoRawQdrantClient")
    public QdrantClient demoRawQdrantClient() {
        return new QdrantClient(
                QdrantGrpcClient.newBuilder(host, port, useTls).build()
        );
    }

    /**
     * Exposes the collection name as a named String bean so services
     * can inject it without repeating the @Value annotation.
     */
    @Bean(name = "demoCollectionName")
    public String demoCollectionName() {
        return collectionName;
    }
}
