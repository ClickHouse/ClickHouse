-- Tags: no-parallel
-- Tag no-parallel: creates a SQL UDF, a global object, which must be named as a table function.

-- A function in the query of `view` that has the name of a table function is not a table function: the definition of
-- a table created with `remote` over it is not parsed as one.

DROP FUNCTION IF EXISTS clusterAllReplicas;
CREATE FUNCTION clusterAllReplicas AS (x) -> x;

SELECT * FROM remote('127.0.0.1', view(SELECT clusterAllReplicas(1) AS n));

CREATE TABLE scalar_udf AS remote('127.0.0.1', view(SELECT clusterAllReplicas(1) AS n));
SELECT * FROM scalar_udf;
SELECT * FROM scalar_udf SETTINGS prefer_localhost_replica = 0;
DROP TABLE scalar_udf;

DROP FUNCTION clusterAllReplicas;
