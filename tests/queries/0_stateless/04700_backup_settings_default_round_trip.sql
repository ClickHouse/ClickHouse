-- { echo }
-- Every `stable` below must be 1: a formatted BACKUP/RESTORE query must re-parse to the same text.

-- DEFAULT first, then a backup-specific setting.
SELECT formatQuerySingleLine(formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS foo = DEFAULT, structure_only = 1$$)) = formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS foo = DEFAULT, structure_only = 1$$) AS stable;

-- DEFAULT last. This form did not parse at all.
SELECT formatQuerySingleLine(formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS structure_only = 1, foo = DEFAULT$$)) = formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS structure_only = 1, foo = DEFAULT$$) AS stable;

-- Several DEFAULT items in one clause.
SELECT formatQuerySingleLine(formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS a = DEFAULT, b = DEFAULT, structure_only = 1$$)) = formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS a = DEFAULT, b = DEFAULT, structure_only = 1$$) AS stable;

-- A lone DEFAULT item already round-tripped, so this is a no-regression control.
SELECT formatQuerySingleLine(formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS foo = DEFAULT$$)) = formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS foo = DEFAULT$$) AS stable;

-- RESTORE shares parseSettings and was broken identically.
SELECT formatQuerySingleLine(formatQuerySingleLine($$RESTORE TABLE t FROM Disk('d', 'b') SETTINGS foo = DEFAULT, allow_non_empty_tables = 1$$)) = formatQuerySingleLine($$RESTORE TABLE t FROM Disk('d', 'b') SETTINGS foo = DEFAULT, allow_non_empty_tables = 1$$) AS stable;

-- `base_backup` and `cluster_host_ids` are parsed by their own sub-parsers, which the old grammar could
-- not reach past a DEFAULT item.
SELECT formatQuerySingleLine(formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS foo = DEFAULT, base_backup = Disk('d', 'b0')$$)) = formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS foo = DEFAULT, base_backup = Disk('d', 'b0')$$) AS stable;
SELECT formatQuerySingleLine(formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS foo = DEFAULT, cluster_host_ids = [['h']]$$)) = formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS foo = DEFAULT, cluster_host_ids = [['h']]$$) AS stable;

-- BACKUP FROM SNAPSHOT goes through the same parseSettings.
SELECT formatQuerySingleLine(formatQuerySingleLine($$BACKUP FROM SNAPSHOT Disk('d', 's') TO Disk('d', 'b') SETTINGS foo = DEFAULT, id = 'x'$$)) = formatQuerySingleLine($$BACKUP FROM SNAPSHOT Disk('d', 's') TO Disk('d', 'b') SETTINGS foo = DEFAULT, id = 'x'$$) AS stable;

-- ASYNC and ON CLUSTER rebuild the SETTINGS node, so they must carry the DEFAULT items too.
SELECT formatQuerySingleLine(formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS foo = DEFAULT, structure_only = 1 ASYNC$$)) = formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS foo = DEFAULT, structure_only = 1 ASYNC$$) AS stable;
SELECT formatQuerySingleLine(formatQuerySingleLine($$BACKUP TABLE t ON CLUSTER 'c' TO Disk('d', 'b') SETTINGS foo = DEFAULT, structure_only = 1$$)) = formatQuerySingleLine($$BACKUP TABLE t ON CLUSTER 'c' TO Disk('d', 'b') SETTINGS foo = DEFAULT, structure_only = 1$$) AS stable;

-- A name written in both carriers, in either order: the DEFAULT wins, as it does for SET.
SELECT formatQuerySingleLine(formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS structure_only = 1, structure_only = DEFAULT$$)) = formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS structure_only = 1, structure_only = DEFAULT$$) AS stable;
SELECT formatQuerySingleLine(formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS structure_only = DEFAULT, structure_only = 1$$)) = formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS structure_only = DEFAULT, structure_only = 1$$) AS stable;

-- The ASYNC keyword wins over an `async` item in either carrier.
SELECT formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS async = DEFAULT ASYNC$$);

-- Alias pairs must resolve as one setting: defaulting either spelling drops the other's override.
SELECT formatQuerySingleLine(formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS s3_storage_class = 'x', s3_storage_class_name = DEFAULT$$)) = formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS s3_storage_class = 'x', s3_storage_class_name = DEFAULT$$) AS stable;
SELECT formatQuerySingleLine(formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS s3_storage_class_name = 'x', s3_storage_class = DEFAULT$$)) = formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS s3_storage_class_name = 'x', s3_storage_class = DEFAULT$$) AS stable;
SELECT formatQuerySingleLine(formatQuerySingleLine($$RESTORE TABLE t FROM Disk('d', 'b') SETTINGS allow_unresolved_access_dependencies = 1, allow_unresolved_access_dependencies = DEFAULT$$)) = formatQuerySingleLine($$RESTORE TABLE t FROM Disk('d', 'b') SETTINGS allow_unresolved_access_dependencies = 1, allow_unresolved_access_dependencies = DEFAULT$$) AS stable;

-- The UUID fields are generated after parsing, so their DEFAULT form must not reach the ON CLUSTER rebuild.
SELECT formatQuerySingleLine(formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS backup_uuid = DEFAULT$$)) = formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS backup_uuid = DEFAULT$$) AS stable;
SELECT formatQuerySingleLine(formatQuerySingleLine($$RESTORE TABLE t FROM Disk('d', 'b') SETTINGS restore_uuid = DEFAULT$$)) = formatQuerySingleLine($$RESTORE TABLE t FROM Disk('d', 'b') SETTINGS restore_uuid = DEFAULT$$) AS stable;

-- `cluster_host_ids = DEFAULT` clears the field; a lone `base_backup = DEFAULT` names a backup called
-- DEFAULT and stays as written.
SELECT formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS base_backup = DEFAULT$$);
SELECT formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS cluster_host_ids = DEFAULT$$);
SELECT formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS foo = DEFAULT, cluster_host_ids = [['h']], cluster_host_ids = DEFAULT$$);
-- A repeated key does reach the `base_backup` branch, and then the field is cleared.
SELECT formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS base_backup = Disk('d', 'b0'), base_backup = DEFAULT$$);
-- Both names reach their field through a keyword, so the case they are written in must not decide whether
-- the reset clears it.
SELECT formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS BASE_BACKUP = Disk('d', 'b0'), BASE_BACKUP = DEFAULT$$);
SELECT formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS foo = DEFAULT, CLUSTER_HOST_IDS = DEFAULT$$);

-- A JSON AST with a field name in `default_settings` is refused, since it would not round-trip.
SELECT formatQueryFromJSON('{"type":"BackupQuery","kind":"BACKUP","backup_name":{"type":"Function","name":"Disk","arguments":{"type":"ExpressionList","children":[{"type":"Literal","value":{"field_type":"String","value":"d"}},{"type":"Literal","value":{"field_type":"String","value":"b"}}]},"no_empty_args":true,"kind":"BACKUP_NAME"},"base_backup_name":{"type":"Function","name":"Disk","arguments":{"type":"ExpressionList","children":[{"type":"Literal","value":{"field_type":"String","value":"d"}},{"type":"Literal","value":{"field_type":"String","value":"base"}}]},"no_empty_args":true,"kind":"BACKUP_NAME"},"settings":{"type":"SetQuery","default_settings":["base_backup"]},"elements":[{"type":"TABLE","table_name":"t","new_table_name":"t"}]}'); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON('{"type":"BackupQuery","kind":"BACKUP","backup_name":{"type":"Function","name":"Disk","arguments":{"type":"ExpressionList","children":[{"type":"Literal","value":{"field_type":"String","value":"d"}},{"type":"Literal","value":{"field_type":"String","value":"b"}}]},"no_empty_args":true,"kind":"BACKUP_NAME"},"settings":{"type":"SetQuery","default_settings":["cluster_host_ids"]},"elements":[{"type":"TABLE","table_name":"t","new_table_name":"t"}]}'); -- { serverError BAD_ARGUMENTS }
-- Control: an ordinary core name in the same carrier is still accepted there.
SELECT formatQueryFromJSON('{"type":"BackupQuery","kind":"BACKUP","backup_name":{"type":"Function","name":"Disk","arguments":{"type":"ExpressionList","children":[{"type":"Literal","value":{"field_type":"String","value":"d"}},{"type":"Literal","value":{"field_type":"String","value":"b"}}]},"no_empty_args":true,"kind":"BACKUP_NAME"},"settings":{"type":"SetQuery","default_settings":["max_threads"]},"elements":[{"type":"TABLE","table_name":"t","new_table_name":"t"}]}');

-- A backup-specific DEFAULT is reprinted as written; formatting must be idempotent either way.
SELECT formatQuerySingleLine(formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS structure_only = DEFAULT$$)) = formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS structure_only = DEFAULT$$) AS stable;

-- Controls without `= DEFAULT`.
SELECT formatQuerySingleLine(formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS max_threads = {t:UInt64}$$)) = formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS max_threads = {t:UInt64}$$) AS stable;
SELECT formatQuerySingleLine(formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS max_threads = {t:UInt64}, structure_only = 1$$)) = formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS max_threads = {t:UInt64}, structure_only = 1$$) AS stable;
SELECT formatQuerySingleLine(formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS foo = DEFAULT, max_threads = {t:UInt64}$$)) = formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS foo = DEFAULT, max_threads = {t:UInt64}$$) AS stable;
SELECT formatQuerySingleLine(formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS foo = DEFAULT, param_x = 1$$)) = formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS foo = DEFAULT, param_x = 1$$) AS stable;
SELECT formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS param_x = 1$$);
SELECT formatQuerySingleLine(formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS structure_only = 1, max_threads = {t:UInt64}$$)) = formatQuerySingleLine($$BACKUP TABLE t TO Disk('d', 'b') SETTINGS structure_only = 1, max_threads = {t:UInt64}$$) AS stable;

-- Real backups: each of these clauses used to fail with `UNKNOWN_SETTING`, as a DEFAULT item diverted
-- the whole clause.
DROP TABLE IF EXISTS t_04700;
CREATE TABLE t_04700 (a UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_04700 SELECT number FROM numbers(16);

BACKUP TABLE t_04700 TO Memory('04700_b1') SETTINGS foo = DEFAULT, structure_only = 1 FORMAT Null;
BACKUP TABLE t_04700 TO Memory('04700_b2') SETTINGS foo = DEFAULT, password = 'p' FORMAT Null;
BACKUP TABLE t_04700 TO Memory('04700_b3') SETTINGS foo = DEFAULT, compression_level = 5 FORMAT Null;
BACKUP TABLE t_04700 TO Memory('04700_b4') SETTINGS foo = DEFAULT, data_file_name_prefix_length = 3 FORMAT Null;

-- The delivered value takes effect: `structure_only` empties the backup, and `structure_only = DEFAULT`
-- keeps all rows.
BACKUP TABLE t_04700 TO Memory('04700_so_on') SETTINGS foo = DEFAULT, structure_only = 1 FORMAT Null;
DROP TABLE IF EXISTS t_04700_r1;
RESTORE TABLE t_04700 AS t_04700_r1 FROM Memory('04700_so_on') FORMAT Null;
SELECT count() AS rows_with_structure_only FROM t_04700_r1;

BACKUP TABLE t_04700 TO Memory('04700_so_def') SETTINGS structure_only = 1, structure_only = DEFAULT FORMAT Null;
DROP TABLE IF EXISTS t_04700_r2;
RESTORE TABLE t_04700 AS t_04700_r2 FROM Memory('04700_so_def') FORMAT Null;
SELECT count() AS rows_with_structure_only_defaulted FROM t_04700_r2;

-- Same for a core setting: a tiny `max_execution_time` aborts the backup, and a reset of it in the same
-- clause lets it complete.
BACKUP TABLE t_04700 TO Memory('04700_slow') SETTINGS max_execution_time = 0.000001 FORMAT Null; -- { serverError TIMEOUT_EXCEEDED }
BACKUP TABLE t_04700 TO Memory('04700_reset') SETTINGS max_execution_time = 0.000001, max_execution_time = DEFAULT FORMAT Null;

DROP TABLE t_04700_r1;
DROP TABLE t_04700_r2;
DROP TABLE t_04700;
