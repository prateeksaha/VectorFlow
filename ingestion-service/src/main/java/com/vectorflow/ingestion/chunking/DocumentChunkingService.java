package com.vectorflow.ingestion.chunking;

import com.vectorflow.common.event.DocumentIngestEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;

/**
 * Splits raw document text into overlapping chunks suitable for embedding.
 *
 * <p>Strategy: <strong>sliding-window token approximation</strong>.
 * We approximate tokens as {@code ceil(chars / 4)} (OpenAI's rough average).
 * Each chunk targets {@code chunkSizeTokens} tokens with {@code overlapTokens}
 * of overlap to preserve context at chunk boundaries.
 *
 * <p>For production you can swap this with Spring AI's built-in
 * {@code TokenTextSplitter} or a sentence-boundary splitter without changing
 * the consumer — just replace this bean.
 */
@Slf4j
@Service
public class DocumentChunkingService {

    /** Target chunk size in approximate tokens. */
    @Value("${vectorflow.chunking.chunk-size-tokens:512}")
    private int chunkSizeTokens;

    /** Overlap between consecutive chunks in approximate tokens. */
    @Value("${vectorflow.chunking.overlap-tokens:64}")
    private int overlapTokens;

    private static final int CHARS_PER_TOKEN = 4;

    /**
     * Splits {@code event.content()} into overlapping text chunks.
     *
     * @param event the ingest event carrying the raw document text.
     * @return ordered list of chunk strings; never empty for non-blank content.
     */
    public List<String> chunk(DocumentIngestEvent event) {
        String text = event.content();
        if (text == null || text.isBlank()) {
            log.warn("documentId={} has blank content — returning empty chunk list",
                    event.documentId());
            return List.of();
        }

        int chunkChars   = chunkSizeTokens * CHARS_PER_TOKEN;
        int overlapChars = overlapTokens   * CHARS_PER_TOKEN;
        int stepChars    = chunkChars - overlapChars;

        List<String> chunks = new ArrayList<>();
        int start = 0;
        while (start < text.length()) {
            int end = Math.min(start + chunkChars, text.length());
            // Snap end to nearest word boundary to avoid mid-word cuts
            if (end < text.length()) {
                int lastSpace = text.lastIndexOf(' ', end);
                if (lastSpace > start) end = lastSpace;
            }
            chunks.add(text.substring(start, end).strip());
            start += stepChars;
        }

        log.debug("documentId={} split into {} chunk(s) [chunkTokens={}, overlapTokens={}]",
                event.documentId(), chunks.size(), chunkSizeTokens, overlapTokens);
        return chunks;
    }
}
