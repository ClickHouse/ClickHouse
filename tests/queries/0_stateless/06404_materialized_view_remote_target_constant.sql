-- Reading a materialized view whose target is a remote table must accept constants in the projection.

DROP TABLE IF EXISTS mv;
DROP TABLE IF EXISTS remote_target;
DROP TABLE IF EXISTS data;

CREATE TABLE data (id UInt8) ENGINE = Memory;
INSERT INTO data VALUES (1);

CREATE TABLE remote_target AS remote('127.0.0.1', currentDatabase(), data);
CREATE MATERIALIZED VIEW mv TO remote_target AS SELECT toUInt8(0) AS id;

SELECT 1, id FROM remote_target;
SELECT 1, id FROM mv;
SELECT 'a', id + 1 FROM mv;

DROP TABLE mv;
DROP TABLE remote_target;
DROP TABLE data;
