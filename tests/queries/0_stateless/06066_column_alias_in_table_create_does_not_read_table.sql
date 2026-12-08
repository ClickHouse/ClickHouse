-- `CREATE TABLE` analyzes the `ALIAS` columns (for the min-max count projection), but it must not build
-- the set of `x IN table`, which would read the table with the global context of the storage.
-- With parallel replicas in the default profile, such a read failed with
-- `Sending a distributed query with unknown (zero) client version`.

DROP TABLE IF EXISTS t_alias_create_no_read;
DROP TABLE IF EXISTS keys_alias_create_no_read;

CREATE TABLE keys_alias_create_no_read (k Nullable(UInt64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO keys_alias_create_no_read VALUES (NULL), (1), (2);

CREATE TABLE t_alias_create_no_read (p Nullable(UInt64), f Nullable(UInt8) ALIAS p IN keys_alias_create_no_read) ENGINE = MergeTree ORDER BY tuple();

-- Count the selected parts rather than `read_rows`: in a `Replicated` database the initiator of `CREATE TABLE`
-- also reads the rows of the DDL status of the replicas, which are not a read of a table.
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['SelectedParts'] FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query LIKE 'CREATE TABLE t_alias_create_no_read %';

INSERT INTO t_alias_create_no_read VALUES (1), (5), (NULL);
SELECT p, f FROM t_alias_create_no_read ORDER BY p;

DROP TABLE t_alias_create_no_read;
DROP TABLE keys_alias_create_no_read;
