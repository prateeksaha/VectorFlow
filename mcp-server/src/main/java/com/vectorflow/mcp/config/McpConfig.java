package com.vectorflow.mcp.config;

import com.vectorflow.mcp.prompts.VectorFlowPrompts;
import com.vectorflow.mcp.resources.VectorFlowResources;
import com.vectorflow.mcp.tools.*;
import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.server.McpSyncServerExchange;
import io.modelcontextprotocol.spec.McpSchema;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

/**
 * Wires all MCP Tools, Resources, and Prompts into the Spring AI MCP server.
 *
 * <p>Spring AI's MCP auto-configuration picks up beans of types:
 * <ul>
 *   <li>{@code McpServerFeatures.SyncToolSpecification}  — for each Tool</li>
 *   <li>{@code McpServerFeatures.SyncResourceSpecification} — for each Resource</li>
 *   <li>{@code McpServerFeatures.SyncPromptSpecification} — for each Prompt</li>
 * </ul>
 *
 * <p>All interactions here are <em>synchronous</em> (blocking on virtual threads),
 * which is the simplest model and works perfectly with stdio transport.
 * Switch to {@code McpServerFeatures.AsyncToolSpecification} when you move to
 * HTTP/SSE and want non-blocking I/O throughout.
 *
 * <h2>MCP Concepts Quick Reference</h2>
 * <ul>
 *   <li><strong>Tool</strong> — a function the LLM can invoke (like a function
 *       call). The MCP framework handles serialising the JSON schema and
 *       routing the call.</li>
 *   <li><strong>Resource</strong> — read-only data exposed at a URI
 *       ({@code vectorflow://...}). The LLM can read it without side effects.</li>
 *   <li><strong>Prompt</strong> — a named, parameterised prompt template that
 *       the LLM client can include in a conversation.</li>
 * </ul>
 */
@Configuration
public class McpConfig {

    // ── Tools ─────────────────────────────────────────────────────────────

    @Bean
    public McpServerFeatures.SyncToolSpecification searchTool(SearchTool tool) {
        return tool.toolSpecification();
    }

    @Bean
    public McpServerFeatures.SyncToolSpecification ragTool(RagTool tool) {
        return tool.toolSpecification();
    }

    @Bean
    public McpServerFeatures.SyncToolSpecification ingestTool(IngestTool tool) {
        return tool.toolSpecification();
    }

    @Bean
    public McpServerFeatures.SyncToolSpecification deleteTool(DeleteTool tool) {
        return tool.toolSpecification();
    }

    @Bean
    public McpServerFeatures.SyncToolSpecification ingestionStatusTool(IngestionStatusTool tool) {
        return tool.toolSpecification();
    }

    // ── Resources ─────────────────────────────────────────────────────────

    @Bean
    public List<McpServerFeatures.SyncResourceSpecification> vectorFlowResources(
            VectorFlowResources resources) {
        return resources.resourceSpecifications();
    }

    // ── Prompts ───────────────────────────────────────────────────────────

    @Bean
    public List<McpServerFeatures.SyncPromptSpecification> vectorFlowPrompts(
            VectorFlowPrompts prompts) {
        return prompts.promptSpecifications();
    }
}
