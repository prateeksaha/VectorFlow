package com.vectorflow.retrieval.langgraph;

/**
 * LangGraph concept — <strong>Node</strong>.
 *
 * <p>A node is a single step in the graph that:
 * <ol>
 *   <li>Reads from the current {@link GraphState}</li>
 *   <li>Does some work (LLM call, vector search, grading logic, etc.)</li>
 *   <li>Returns an updated {@link GraphState} for the next node</li>
 * </ol>
 *
 * <p>Every concrete node (Retrieve, Grade, Generate) implements this interface,
 * making it trivial to add/remove/reorder nodes in the graph without touching
 * the pipeline wiring code.
 */
@FunctionalInterface
public interface GraphNode {

    /**
     * Executes this node's logic.
     *
     * @param state the current graph state received from the previous node (or initial)
     * @return new state with this node's contributions merged in
     * @throws Exception any checked exception from downstream calls (Qdrant, LLM, etc.)
     */
    GraphState execute(GraphState state) throws Exception;
}
