SET enable_analyzer = 1;
SET enable_property_graph = 1;
SET enable_keyed_recursive_cte = 1;

DROP PROPERTY GRAPH IF EXISTS pgq_walk;
DROP TABLE IF EXISTS pgq_node;
DROP TABLE IF EXISTS pgq_arc;
CREATE TABLE pgq_node (id UInt64, bucket UInt8) ENGINE = Memory;
CREATE TABLE pgq_arc (src UInt64, dst UInt64) ENGINE = Memory;
INSERT INTO pgq_node VALUES (1, 1), (2, 1), (3, 0), (4, 0), (5, 0), (6, 0);
INSERT INTO pgq_arc VALUES (1, 3), (1, 3), (2, 3), (3, 4), (1, 5), (5, 4), (4, 1), (1, 9), (9, 6);
CREATE PROPERTY GRAPH pgq_walk VERTEX TABLES (pgq_node KEY (id))
    EDGE TABLES (pgq_arc SOURCE KEY (src) REFERENCES pgq_node DESTINATION KEY (dst) REFERENCES pgq_node);

-- Parallel edges and equal-length paths lead to one result per destination. The missing
-- intermediate vertex 9 prevents a path to vertex 6. The shortest cycle has length 3.
SELECT * FROM GRAPH_TABLE(pgq_walk MATCH p = ANY SHORTEST (a WHERE a.id = 1)->+(b)
    COLUMNS (b.id, PATH_LENGTH(p) AS hops)) ORDER BY id;

-- Equality on a non-key property can select multiple sources sharing a destination.
SELECT * FROM GRAPH_TABLE(pgq_walk MATCH p = ANY SHORTEST (a WHERE a.bucket = 1)->*(b)
    WHERE b.id IN (3, 4) COLUMNS (a.id AS src, b.id AS dst, PATH_LENGTH(p) AS hops)) ORDER BY ALL;

-- A partial `DISTINCT` must never truncate the frontier.
SELECT * FROM GRAPH_TABLE(pgq_walk MATCH p = ANY SHORTEST (a WHERE a.id = 4)<-[:pgq_arc]-*(b)
    COLUMNS (b.id, PATH_LENGTH(p) AS hops)) ORDER BY id
    SETTINGS distinct_overflow_mode = 'break', max_rows_in_distinct = 1;

DROP PROPERTY GRAPH pgq_walk;
DROP TABLE pgq_arc;
DROP TABLE pgq_node;
