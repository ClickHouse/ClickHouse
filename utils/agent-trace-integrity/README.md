# Agent execution trace integrity

Load a sealed trace batch with tenant, trace ID, span ID, optional parent ID (empty for root), and positive logical ordinal. Each child must have a strictly later ordinal than its parent. Ordinals represent causal order assigned by the trace producer, not synchronized machine clocks.

Query agent_trace_integrity by tenant and trace ID. The view groups duplicate span IDs, checks that there is exactly one root, and joins parent IDs within the same tenant and trace. Missing or duplicated parents and non-increasing edges invalidate the trace. With one root, unique IDs, and strictly increasing edges, every node reaches the root; cycles cannot satisfy the ordinal rule. A missing trace produces no decision row, so consumers must deny by default. Duplicate rows are rejected, not arbitrarily treated as valid.

Run schema.sql and test.sql in an empty disposable database using clickhouse-client --multiquery. Use a sealed input batch, external trace manifest and access controls: missing leaf spans cannot be inferred from this graph alone, and a structurally valid trace is not proof that tool execution actually happened. Cross-tenant joins are constrained, not a substitute for authorization. Production retention, ingestion deduplication and performance validation are separate concerns. No server engine modification.
