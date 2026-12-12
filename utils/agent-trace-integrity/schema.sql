-- Reference trace validation over sealed batches of agent spans.
CREATE TABLE agent_trace_spans (
    tenant String,
    trace_id String,
    span_id String,
    parent_id String,
    ordinal UInt64,
    CONSTRAINT nonempty_ids CHECK tenant != '' AND trace_id != '' AND span_id != '',
    CONSTRAINT positive_ordinal CHECK ordinal > 0
) ENGINE = MergeTree ORDER BY (tenant, trace_id, span_id);

CREATE VIEW agent_trace_nodes AS
SELECT tenant, trace_id, span_id, count() AS copies,
    any(parent_id) AS parent_id, any(ordinal) AS ordinal
FROM agent_trace_spans GROUP BY tenant, trace_id, span_id;

CREATE VIEW agent_trace_integrity AS
SELECT n.tenant AS tenant, n.trace_id AS trace_id,
    count() AS spans,
    countIf(n.copies != 1) AS duplicate_ids,
    countIf(n.parent_id = '') AS roots,
    countIf(n.parent_id != '' AND
        (coalesce(p.copies, toUInt64(0)) != 1 OR coalesce(p.ordinal, toUInt64(0)) >= n.ordinal)) AS invalid_edges,
    (duplicate_ids = 0 AND roots = 1 AND invalid_edges = 0) AS valid
FROM agent_trace_nodes AS n
LEFT JOIN agent_trace_nodes AS p ON n.tenant = p.tenant
    AND n.trace_id = p.trace_id AND n.parent_id = p.span_id
GROUP BY n.tenant, n.trace_id;
