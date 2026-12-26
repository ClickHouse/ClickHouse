-- Tags: no-parallel
-- no-parallel: the `MEMORY RESERVATION` resource is server-wide

CREATE OR REPLACE RESOURCE memory (MEMORY RESERVATION);
CREATE OR REPLACE WORKLOAD workload_06155 SETTINGS max_memory = '1Mi';

CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t VALUES (1);

-- The workload rejects a query that reserves more than its `max_memory`
SELECT 1 SETTINGS workload = 'workload_06155', reserve_memory = '2Mi'; -- { serverError RESOURCE_LIMIT_EXCEEDED }

BACKUP TABLE t TO Memory('backup') FORMAT Null SETTINGS workload = 'workload_06155', reserve_memory = '2Mi';
RESTORE TABLE t AS t_restored FROM Memory('backup') FORMAT Null SETTINGS workload = 'workload_06155', reserve_memory = '2Mi';
SELECT * FROM t_restored;

DROP TABLE t;
DROP TABLE t_restored;
DROP WORKLOAD workload_06155;
DROP RESOURCE memory;
