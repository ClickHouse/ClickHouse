-- KQL arg_max and arg_min must return the value of the selected row even when it is null.

DROP TABLE IF EXISTS t_kql_arg_null;
CREATE TABLE t_kql_arg_null (device String, ts Nullable(Int64), code Nullable(Int64)) ENGINE = Memory;
INSERT INTO t_kql_arg_null VALUES ('d1', 1, 10), ('d1', 2, 20), ('d1', 3, NULL), ('d2', 1, NULL), ('d2', 2, 10), ('d2', 3, 20), ('d3', NULL, 5), ('d3', 1, 7);

SET enable_kusto_dialect = 1;
SET dialect = 'kusto';

t_kql_arg_null
| summarize last_code = arg_max(ts, code), first_code = arg_min(ts, code) by device
| sort by device asc;

-- Unaliased calls keep the selector-based default names.
t_kql_arg_null
| summarize arg_max(ts, code), arg_min(ts, code) by device
| project device, arg_max_ts, arg_min_ts
| sort by device asc;

SET dialect = 'clickhouse';

DROP TABLE t_kql_arg_null;
