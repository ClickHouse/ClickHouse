-- Tags: no-parallel, no-fasttest, no-replicated-database
-- Tag no-parallel: uses a fail point which affects the whole server.
-- Tag no-fasttest: tests that enable a fail point run alone and are kept out of the fast test.
-- Tag no-replicated-database: inside a `Replicated` database a failed in-memory commit converges to the new metadata instead of rolling back.

-- A failed `ALTER` of an `ALIAS` column restores the old metadata. The implicit index of the alias must be restored with it:
-- the index files in the parts were written for the restored definition.

DROP TABLE IF EXISTS t_rolled_back_alias_alter;
CREATE TABLE t_rolled_back_alias_alter (a UInt64, b UInt64 ALIAS a + 1)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 1, index_granularity = 8192;
INSERT INTO t_rolled_back_alias_alter SELECT number FROM numbers(100000);

SYSTEM ENABLE FAILPOINT mt_alter_throw_in_start_mutation;
ALTER TABLE t_rolled_back_alias_alter MODIFY COLUMN b UInt64 ALIAS a + 1000000; -- { serverError FAULT_INJECTED }
SYSTEM DISABLE FAILPOINT mt_alter_throw_in_start_mutation;

SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_rolled_back_alias_alter' ORDER BY name;
SELECT count() FROM t_rolled_back_alias_alter WHERE b = 2 SETTINGS force_data_skipping_indices = 'auto_minmax_index_b';

DROP TABLE t_rolled_back_alias_alter;
