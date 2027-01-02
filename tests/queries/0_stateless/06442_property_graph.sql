SET enable_analyzer = 1;
SET enable_property_graph = 1;

DROP VIEW IF EXISTS pgq_reach;
DROP PROPERTY GRAPH IF EXISTS social;
DROP PROPERTY GRAPH IF EXISTS places;
DROP TABLE IF EXISTS people;
DROP TABLE IF EXISTS knows;
DROP TABLE IF EXISTS cities;
DROP TABLE IF EXISTS lives;

CREATE TABLE people (id UInt64, name String) ENGINE = Memory;
CREATE TABLE knows (src UInt64, dst UInt64, weight Int32) ENGINE = Memory;
CREATE PROPERTY GRAPH social
    VERTEX TABLES (people KEY (id) LABEL Person)
    EDGE TABLES (knows SOURCE KEY (src) REFERENCES people (id)
                       DESTINATION KEY (dst) REFERENCES people (id) LABEL Knows);

-- Parallel edges, a cycle, a loop and a dangling endpoint.
INSERT INTO people VALUES (1, 'Ann'), (2, 'Bob'), (3, 'Cy'), (4, 'Dee');
INSERT INTO knows VALUES (1, 2, 4), (2, 3, 1), (3, 1, 2), (3, 4, 4), (1, 2, 3), (4, 4, 6), (1, 9, 8);
SELECT * FROM GRAPH_TABLE(social MATCH (a:Person)-[e:Knows]->(b:Person)
    COLUMNS (a.name AS sender, b.name AS receiver, e.weight)) ORDER BY ALL;
SELECT * FROM GRAPH_TABLE(social MATCH (a IS Person WHERE a.id = 1)->(b)->(c)
    WHERE c.id != a.id COLUMNS (a.name AS sender, c.name AS receiver)) ORDER BY ALL;
SELECT * FROM GRAPH_TABLE(social MATCH (a)<-[e WHERE e.weight >= 4]-(b)
    COLUMNS (a.id AS dst, b.id AS src)) ORDER BY ALL;
SELECT count() FROM GRAPH_TABLE(social MATCH ()-[]-() COLUMNS (1 AS flag));
SELECT count() FROM GRAPH_TABLE(social MATCH (a)->(b)->(c)->(a) COLUMNS (a.id));
SELECT * FROM GRAPH_TABLE(social MATCH (a)->(b), (b)->(a) COLUMNS (a.name AS x, b.name AS y)) ORDER BY ALL;
SELECT g.person, p.name FROM GRAPH_TABLE(social MATCH (a)->(b) WHERE a.id = 3
    COLUMNS (a.name AS person, b.id)) AS g INNER JOIN people AS p ON g.id = p.id ORDER BY ALL;

SET enable_keyed_recursive_cte = 1;
-- Zero hops versus the shortest nonempty cycle. Repeated routes to an endpoint produce a single distance.
SELECT * FROM GRAPH_TABLE(social MATCH p = ANY SHORTEST (a:Person WHERE a.id = 1)-[:Knows]->*(b)
    COLUMNS (b.id, PATH_LENGTH(p) AS hops)) ORDER BY id;
SELECT * FROM GRAPH_TABLE(social MATCH p = ANY SHORTEST (a WHERE a.id = 1)->+(b)
    COLUMNS (b.id, PATH_LENGTH(p) AS hops)) ORDER BY id;
SELECT * FROM GRAPH_TABLE(social MATCH p = ANY SHORTEST (a WHERE a.id = 4)<-[:Knows]-+(b)
    COLUMNS (b.id, PATH_LENGTH(p) AS hops)) ORDER BY id;
SELECT * FROM GRAPH_TABLE(social MATCH ANY (a WHERE a.id IN (1, 2))->*(b WHERE b.id = 4)
    COLUMNS (a.name AS src, b.name AS dst)) ORDER BY ALL;

-- Composite keys, aliases and explicit property lists. Hidden keys still participate in joins.
CREATE TABLE cities (id UInt64, region UInt64, title String) ENGINE = Memory;
CREATE TABLE lives (id UInt64, city_id UInt64, region UInt64) ENGINE = Memory;
INSERT INTO cities VALUES (10, 1, 'Rome'), (10, 2, 'Paris');
INSERT INTO lives VALUES (1, 10, 1), (2, 10, 2);
CREATE PROPERTY GRAPH places
    VERTEX TABLES (people AS p KEY (id) LABEL Person PROPERTIES (name),
                   cities AS c KEY (region, id) LABEL City PROPERTIES ALL COLUMNS)
    EDGE TABLES (lives KEY (id) SOURCE KEY (id) REFERENCES p
                      DESTINATION KEY (region, city_id) REFERENCES c (region, id) NO PROPERTIES);
SELECT * FROM GRAPH_TABLE(places MATCH (a:Person)-[:lives]->(b:City) COLUMNS (a.name, b.title)) ORDER BY ALL;
SELECT count() FROM GRAPH_TABLE(places MATCH ()-[]-() COLUMNS (1 AS flag));
SELECT count() FROM GRAPH_TABLE(places MATCH () COLUMNS (1 AS flag));

-- Views retain the graph reference. Graphs retain their source table references.
CREATE VIEW pgq_reach AS SELECT * FROM GRAPH_TABLE(social
    MATCH p = ANY SHORTEST (a WHERE a.id = 1)->*(b) COLUMNS (b.name AS person, PATH_LENGTH(p) AS hops));
SELECT * FROM pgq_reach ORDER BY hops;
SET check_referential_table_dependencies = 1;
DROP PROPERTY GRAPH social; -- { serverError HAVE_DEPENDENT_OBJECTS }
DROP TABLE knows; -- { serverError HAVE_DEPENDENT_OBJECTS }
DROP VIEW pgq_reach;

CREATE PROPERTY GRAPH invalid VERTEX TABLES (people KEY (missing)); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
CREATE PROPERTY GRAPH invalid VERTEX TABLES (people KEY (id)) EDGE TABLES (knows SOURCE KEY (src, dst) REFERENCES people DESTINATION KEY (dst) REFERENCES people); -- { serverError BAD_ARGUMENTS }
SELECT * FROM GRAPH_TABLE(places MATCH (a:Person) COLUMNS (a.id)); -- { serverError UNKNOWN_IDENTIFIER }
SELECT * FROM GRAPH_TABLE(places MATCH (a)-[e]->(b) COLUMNS (e.id)); -- { serverError UNKNOWN_IDENTIFIER }
SELECT * FROM GRAPH_TABLE(places MATCH (a:Unknown) COLUMNS (a.name)); -- { serverError BAD_ARGUMENTS }
SELECT * FROM GRAPH_TABLE(social MATCH (a) COLUMNS (a.*)); -- { serverError BAD_ARGUMENTS }
SELECT * FROM GRAPH_TABLE(social MATCH (a) COLUMNS (a.name)) SETTINGS max_expanded_ast_elements = 3; -- { serverError TOO_BIG_AST }
SELECT * FROM GRAPH_TABLE(people MATCH (a) COLUMNS (a.name)); -- { serverError BAD_ARGUMENTS }
DROP PROPERTY GRAPH people; -- { serverError INCORRECT_QUERY }
DROP PROPERTY GRAPH places;
DROP PROPERTY GRAPH social;
SELECT count() FROM people;
DROP TABLE knows;
DROP TABLE people;
DROP TABLE lives;
DROP TABLE cities;
