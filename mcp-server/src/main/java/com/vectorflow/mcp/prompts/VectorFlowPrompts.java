package com.vectorflow.mcp.prompts;

import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.server.McpSyncServerExchange;
import io.modelcontextprotocol.spec.McpSchema;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;

/**
 * Reusable MCP Prompt templates for VectorFlow.
 *
 * <p>Prompts are parameterised message templates that the LLM client can
 * include in a conversation. They let users invoke complex, multi-step
 * interactions with a single named command — like slash-commands in a chat UI.
 *
 * <h2>Available Prompts</h2>
 * <ol>
 *   <li>{@code summarize_document} — retrieves all chunks for a document and
 *       asks the LLM to produce a concise summary.</li>
 *   <li>{@code compare_documents} — retrieves chunks for two documents and
 *       asks the LLM to compare and contrast them.</li>
 *   <li>{@code explain_topic} — searches the knowledge base for a topic and
 *       asks the LLM to explain it in simple terms.</li>
 * </ol>
 */
@Component
public class VectorFlowPrompts {

    public List<McpServerFeatures.SyncPromptSpecification> promptSpecifications() {
        return List.of(
                summarizeDocumentPrompt(),
                compareDocumentsPrompt(),
                explainTopicPrompt()
        );
    }

    // ── 1. summarize_document ─────────────────────────────────────────────

    private McpServerFeatures.SyncPromptSpecification summarizeDocumentPrompt() {
        var prompt = new McpSchema.Prompt(
                "summarize_document",
                "Retrieve all stored chunks for a document and produce a concise summary. "
                + "Requires: documentId.",
                List.of(new McpSchema.PromptArgument("documentId",
                        "The unique ID of the document to summarize.", true))
        );
        return new McpServerFeatures.SyncPromptSpecification(prompt, this::handleSummarizeDocument);
    }

    private McpSchema.GetPromptResult handleSummarizeDocument(McpSyncServerExchange exchange,
                                                               McpSchema.GetPromptRequest req) {
        String documentId = (String) req.arguments().getOrDefault("documentId", "<documentId>");

        String userMessage = """
                Read the document resource at vectorflow://documents/%s to retrieve all stored
                text chunks, then produce a concise, well-structured summary covering:
                1. The main topic or purpose of the document.
                2. Key points and findings.
                3. Any important conclusions or recommendations.
                Keep the summary under 300 words.
                """.formatted(documentId);

        return new McpSchema.GetPromptResult(
                "Summarize document: " + documentId,
                List.of(new McpSchema.PromptMessage(
                        McpSchema.Role.USER,
                        new McpSchema.TextContent(userMessage)))
        );
    }

    // ── 2. compare_documents ─────────────────────────────────────────────

    private McpServerFeatures.SyncPromptSpecification compareDocumentsPrompt() {
        var prompt = new McpSchema.Prompt(
                "compare_documents",
                "Retrieve chunks for two documents and produce a structured comparison. "
                + "Requires: documentIdA, documentIdB.",
                List.of(
                        new McpSchema.PromptArgument("documentIdA",
                                "ID of the first document.", true),
                        new McpSchema.PromptArgument("documentIdB",
                                "ID of the second document.", true)
                )
        );
        return new McpServerFeatures.SyncPromptSpecification(prompt, this::handleCompareDocuments);
    }

    private McpSchema.GetPromptResult handleCompareDocuments(McpSyncServerExchange exchange,
                                                              McpSchema.GetPromptRequest req) {
        String idA = (String) req.arguments().getOrDefault("documentIdA", "<documentIdA>");
        String idB = (String) req.arguments().getOrDefault("documentIdB", "<documentIdB>");

        String userMessage = """
                Read the document resource at vectorflow://documents/%s (Document A) and
                vectorflow://documents/%s (Document B), then produce a structured comparison:
                
                ## Similarities
                - List topics, findings, or conclusions that appear in both documents.
                
                ## Differences
                - Highlight how the documents differ in scope, perspective, or conclusions.
                
                ## Recommendation
                - Which document would you recommend for someone wanting a quick overview?
                  Which for someone needing deep technical detail?
                """.formatted(idA, idB);

        return new McpSchema.GetPromptResult(
                "Compare documents: " + idA + " vs " + idB,
                List.of(new McpSchema.PromptMessage(
                        McpSchema.Role.USER,
                        new McpSchema.TextContent(userMessage)))
        );
    }

    // ── 3. explain_topic ─────────────────────────────────────────────────

    private McpServerFeatures.SyncPromptSpecification explainTopicPrompt() {
        var prompt = new McpSchema.Prompt(
                "explain_topic",
                "Search the VectorFlow knowledge base for a topic and explain it in plain language. "
                + "Requires: topic. Optional: audience (default: 'a software engineer').",
                List.of(
                        new McpSchema.PromptArgument("topic",
                                "The concept or topic to search for and explain.", true),
                        new McpSchema.PromptArgument("audience",
                                "The target audience for the explanation (e.g. 'a junior developer', "
                                + "'a non-technical product manager'). Defaults to 'a software engineer'.",
                                false)
                )
        );
        return new McpServerFeatures.SyncPromptSpecification(prompt, this::handleExplainTopic);
    }

    private McpSchema.GetPromptResult handleExplainTopic(McpSyncServerExchange exchange,
                                                          McpSchema.GetPromptRequest req) {
        String topic    = (String) req.arguments().getOrDefault("topic", "<topic>");
        String audience = (String) req.arguments().getOrDefault("audience", "a software engineer");

        String userMessage = """
                Use the search_documents tool to search VectorFlow for: "%s"
                (use topK=8, threshold=0.65 to cast a wide net).
                
                Then, using only the retrieved content as your source material, explain
                the topic to %s. Your explanation should:
                - Start with a one-sentence plain-English definition.
                - Give 2-3 concrete examples or analogies.
                - Highlight any key caveats or common misconceptions.
                - Stay factual — only use information from the retrieved chunks.
                
                If no relevant content is found, say so clearly and suggest a different query.
                """.formatted(topic, audience);

        return new McpSchema.GetPromptResult(
                "Explain topic: " + topic,
                List.of(new McpSchema.PromptMessage(
                        McpSchema.Role.USER,
                        new McpSchema.TextContent(userMessage)))
        );
    }
}
