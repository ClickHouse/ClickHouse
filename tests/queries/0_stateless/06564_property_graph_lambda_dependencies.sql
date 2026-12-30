-- A lambda in `WITH` with constant arguments can read vertex properties in its body.
-- The plans that read only the keys of the edges must not drop the vertices it reads.

SET enable_property_graph = 1;
SET enable_keyed_recursive_cte = 1;

DROP PROPERTY GRAPH IF EXISTS pgq_dense;
DROP PROPERTY GRAPH IF EXISTS pgq_dense_trusted;
DROP TABLE IF EXISTS pgq_dense_e;
DROP TABLE IF EXISTS pgq_dense_v;

CREATE TABLE pgq_dense_v (id UInt64, name String) ENGINE = Memory;
CREATE TABLE pgq_dense_e (src UInt64, dst UInt64) ENGINE = Memory;
INSERT INTO pgq_dense_v VALUES (1, 'A'), (2, 'B');
INSERT INTO pgq_dense_e SELECT 1, 2 FROM numbers(4);
CREATE PROPERTY GRAPH pgq_dense VERTEX TABLES (pgq_dense_v KEY (id))
    EDGE TABLES (pgq_dense_e SOURCE KEY (src) REFERENCES pgq_dense_v DESTINATION KEY (dst) REFERENCES pgq_dense_v);
CREATE PROPERTY GRAPH pgq_dense_trusted VERTEX TABLES (pgq_dense_v KEY (id))
    EDGE TABLES (pgq_dense_e SOURCE KEY (src) REFERENCES pgq_dense_v DESTINATION KEY (dst) REFERENCES pgq_dense_v)
    OPTIONS (TRUSTED MODE);

SELECT 'dense';
WITH (x -> b.name) AS expose SELECT * FROM GRAPH_TABLE(pgq_dense MATCH (a)->(b) COLUMNS (expose(1) AS value));
WITH (x -> b.name = x) AS check SELECT count() FROM GRAPH_TABLE(pgq_dense MATCH (a)->(b) WHERE check('B') COLUMNS (a.id));

SELECT 'trusted';
WITH (x -> concat(a.name, x, b.name)) AS expose SELECT * FROM GRAPH_TABLE(pgq_dense_trusted MATCH (a)->(b) COLUMNS (expose('-') AS value));

SELECT 'traversal';
WITH (x -> b.name) AS expose SELECT * FROM GRAPH_TABLE(pgq_dense MATCH p = ANY SHORTEST (a WHERE a.id = 1)->+(b)
    COLUMNS (expose(1) AS value, PATH_LENGTH(p) AS hops));

SELECT 'keys only';
WITH (x -> b.id + x) AS expose SELECT * FROM GRAPH_TABLE(pgq_dense_trusted MATCH (a)->(b) COLUMNS (expose(10) AS value));

DROP PROPERTY GRAPH pgq_dense_trusted;
DROP PROPERTY GRAPH pgq_dense;
DROP TABLE pgq_dense_e;
DROP TABLE pgq_dense_v;
