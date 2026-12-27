-- A user query cannot attach a table from a definition it states, also with cloud_mode = 0;
-- the short syntax re-attaches a detached table.

SET cloud_mode = 0;

CREATE TABLE t_detached (x UInt32) ENGINE = Memory;
DETACH TABLE t_detached;
CREATE TABLE t_src (x UInt32) ENGINE = Memory;
CREATE TABLE t_dst (x UInt32) ENGINE = Memory;

ATTACH TABLE t_new (x UInt32) ENGINE = Log; -- { serverError SUPPORT_IS_DISABLED }
ATTACH TABLE t_new (x UInt32) ENGINE = Memory; -- { serverError SUPPORT_IS_DISABLED }
ATTACH TABLE t_new UUID '0d7a2f61-5d3b-4c55-9b8e-05618a77ac01' (x UInt32) ENGINE = Memory; -- { serverError SUPPORT_IS_DISABLED }
ATTACH TABLE t_new FROM '/nonexistent' (x UInt32) ENGINE = Log; -- { serverError SUPPORT_IS_DISABLED }
ATTACH TABLE t_new ON CLUSTER test_shard_localhost (x UInt32) ENGINE = Memory; -- { serverError SUPPORT_IS_DISABLED }
ATTACH VIEW v_new (x UInt32) AS SELECT 1; -- { serverError SUPPORT_IS_DISABLED }
ATTACH MATERIALIZED VIEW mv_new TO t_dst (x UInt32) AS SELECT x FROM t_src; -- { serverError SUPPORT_IS_DISABLED }
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name IN ('t_new', 'v_new', 'mv_new');

-- the short syntax still attaches a detached table
ATTACH TABLE t_detached;
SELECT count() FROM t_detached;

DROP TABLE t_detached;
DROP TABLE t_src;
DROP TABLE t_dst;
