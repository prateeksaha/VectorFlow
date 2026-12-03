package com.vectorflow.mcp;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * VectorFlow MCP Server.
 *
 * <p>Exposes VectorFlow capabilities as a Model Context Protocol (MCP) server
 * so that any MCP client (Claude Desktop, Cursor, Continue, etc.) can:
 *
 * <ul>
 *   <li><strong>Tools</strong> — search documents, run the Self-RAG agent,
 *       ingest/delete documents, check ingestion status.</li>
 *   <li><strong>Resources</strong> — read-only views of documents, collection
 *       stats, and the current embedding model config.</li>
 *   <li><strong>Prompts</strong> — reusable prompt templates ("summarize
 *       document X", "compare two documents").</li>
 * </ul>
 *
 * <h2>Transport</h2>
 * <ul>
 *   <li><strong>Phase 1 (stdio)</strong> — default; plug directly into Claude
 *       Desktop by adding this process to your {@code claude_desktop_config.json}.</li>
 *   <li><strong>Phase 2 (HTTP/SSE)</strong> — add the
 *       {@code spring-ai-mcp-server-webmvc-spring-boot-starter} dependency and
 *       set {@code spring.ai.mcp.server.transport=HTTP_SSE}.</li>
 * </ul>
 */
@SpringBootApplication
public class McpServerApplication {

    public static void main(String[] args) {
        SpringApplication.run(McpServerApplication.class, args);
    }
}
