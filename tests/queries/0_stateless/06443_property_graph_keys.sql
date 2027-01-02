SET enable_analyzer = 1;
SET enable_property_graph = 1;
SET enable_keyed_recursive_cte = 1;

DROP PROPERTY GRAPH IF EXISTS pgq_trusted;
DROP PROPERTY GRAPH IF EXISTS pgq_checked;
DROP TABLE IF EXISTS pgq_vertices;
DROP TABLE IF EXISTS pgq_edges;
CREATE TABLE pgq_vertices (id Int64, name String) ENGINE = Memory;
CREATE TABLE pgq_edges (src Int64, dst Int64, weight UInt8) ENGINE = Memory;
CREATE PROPERTY GRAPH pgq_checked
    VERTEX TABLES (pgq_vertices KEY (id))
    EDGE TABLES (pgq_edges SOURCE KEY (src) REFERENCES pgq_vertices DESTINATION KEY (dst) REFERENCES pgq_vertices);
INSERT INTO pgq_vertices VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Carol');
INSERT INTO pgq_edges VALUES (1, 2, 1), (1, 2, 2), (2, 1, 3), (2, 3, 4), (3, 3, 5), (1, 4, 6), (4, 2, 7);

-- A missing intermediate vertex must exclude the whole path, even if both endpoints exist.
SELECT * FROM GRAPH_TABLE(pgq_checked MATCH (a)->(b)->(c) WHERE a.id = 1
    COLUMNS (b.id AS via, c.id AS dest)) ORDER BY ALL;
SELECT * FROM GRAPH_TABLE(pgq_checked MATCH (a)<-[e]-(b) WHERE a.id = 2
    COLUMNS (b.id, e.weight)) ORDER BY ALL;
SELECT count() FROM GRAPH_TABLE(pgq_checked MATCH (a)->(a) COLUMNS (a.id));
SELECT count() FROM GRAPH_TABLE(pgq_checked MATCH ()-[]-() COLUMNS (1 AS flag));

-- Sparse graph with isolated vertices, parallel edges and a missing intermediate vertex.
INSERT INTO pgq_vertices VALUES (7, 'Erin'), (8, 'Frank');
SELECT * FROM GRAPH_TABLE(pgq_checked MATCH (a)->(b)->(c) WHERE c.id = 2
    COLUMNS (a.id AS start_id, b.id AS via)) ORDER BY ALL;
SELECT * FROM GRAPH_TABLE(pgq_checked MATCH (a)->(b)->(a) COLUMNS (a.id AS x, b.id AS y)) ORDER BY ALL;
INSERT INTO pgq_vertices VALUES (4, 'Dave');
SELECT `plus(a.id, b.id)` FROM GRAPH_TABLE(pgq_checked MATCH (a)->(b) WHERE a.id = 1 COLUMNS (a.id + b.id)) ORDER BY 1;
SELECT count() FROM GRAPH_TABLE(pgq_checked MATCH (a)->(b)->(c) WHERE a.id = 1 COLUMNS (c.id));

CREATE PROPERTY GRAPH pgq_trusted
    VERTEX TABLES (pgq_vertices KEY (id))
    EDGE TABLES (pgq_edges SOURCE KEY (src) REFERENCES pgq_vertices DESTINATION KEY (dst) REFERENCES pgq_vertices)
    OPTIONS (TRUSTED MODE);
SELECT * FROM GRAPH_TABLE(pgq_trusted MATCH (a)-[e]->(b)->(a)
    COLUMNS (a.id AS x, b.id AS y, e.weight)) ORDER BY ALL;
SELECT * FROM GRAPH_TABLE(pgq_trusted MATCH (a)<-()<-(c) WHERE a.id = 2
    COLUMNS (a.id + c.id AS total)) ORDER BY ALL;
SELECT * FROM GRAPH_TABLE(pgq_trusted MATCH (a)->(b) WHERE b.id = 4 COLUMNS (a.name, b.id));
SELECT count() FROM GRAPH_TABLE(pgq_trusted MATCH (a)->(b) COLUMNS (1 AS flag))
    SETTINGS additional_table_filters = {'pgq_vertices': 'id != 4'};
SELECT * FROM GRAPH_TABLE(pgq_trusted MATCH p = ANY SHORTEST (a WHERE a.id = 1)->+(b)
    WHERE b.id != a.id COLUMNS (b.id, PATH_LENGTH(p) AS distance)) ORDER BY ALL;

DROP PROPERTY GRAPH pgq_trusted;
DROP PROPERTY GRAPH pgq_checked;
DROP TABLE pgq_edges;
DROP TABLE pgq_vertices;
