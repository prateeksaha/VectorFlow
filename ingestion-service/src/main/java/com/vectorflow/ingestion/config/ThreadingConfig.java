package com.vectorflow.ingestion.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.core.task.support.TaskExecutorAdapter;
import org.springframework.scheduling.annotation.AsyncConfigurer;

import java.util.concurrent.Executors;

/**
 * Wires Java 21 virtual threads as the default async executor.
 *
 * <p>Why virtual threads matter here:
 * <ul>
 *   <li>Each embedding call to OpenAI blocks on an HTTP round-trip (~200–800 ms).
 *       With platform threads you need a large pool to avoid starvation.
 *       Virtual threads make every blocking call cheap — no pool sizing needed.</li>
 *   <li>Kafka listener threads also benefit: when a listener is waiting for
 *       Qdrant gRPC acknowledgement the virtual thread parks instantly.</li>
 * </ul>
 *
 * <p>{@code spring.threads.virtual.enabled=true} in application.yml makes
 * Spring Boot use virtual threads for Tomcat/Undertow as well.
 */
@Configuration
public class ThreadingConfig implements AsyncConfigurer {

    /**
     * Virtual-thread-per-task executor used by {@code @Async} methods
     * (embedding pipeline stages).
     */
    @Bean(name = "virtualThreadExecutor")
    public AsyncTaskExecutor virtualThreadExecutor() {
        return new TaskExecutorAdapter(
                Executors.newVirtualThreadPerTaskExecutor()
        );
    }

    @Override
    public AsyncTaskExecutor getAsyncExecutor() {
        return virtualThreadExecutor();
    }
}
