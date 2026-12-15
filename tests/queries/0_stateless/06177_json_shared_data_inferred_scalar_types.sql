-- Inferred scalar values of a `JSON` column without dynamic paths go to the shared data with the binary encoding of their type.

SET enable_json_type = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS t_json_shared_scalars;
CREATE TABLE t_json_shared_scalars (json JSON(max_dynamic_paths = 0)) ENGINE = Memory;

INSERT INTO t_json_shared_scalars FORMAT JSONAsObject {"b": true, "i": -1, "u": 18446744073709551615, "f": 1.5, "s": "text", "d": "2020-01-02", "dt": "2020-01-02 03:04:05", "dt64": "2020-01-02 03:04:05.123456789", "ad": ["2020-01-02", "2020-01-03"], "adt": ["2020-01-02 03:04:05", "2020-01-03 03:04:05"], "adt64": ["2020-01-02 03:04:05.1", "2020-01-03 03:04:05.2"], "nd": "20200102", "bad": "2020-13-45"}

SELECT 'UTC';
SELECT JSONAllPathsWithTypes(json) FROM t_json_shared_scalars SETTINGS session_timezone = 'UTC';
SELECT json.dt, json.dt64, json.adt, toTypeName(json.dt64) FROM t_json_shared_scalars SETTINGS session_timezone = 'UTC';
SELECT hex(formatRowNoNewline('RowBinary', json)) FROM t_json_shared_scalars SETTINGS session_timezone = 'UTC';

SELECT 'Asia/Kolkata';
SELECT JSONAllPathsWithTypes(json) FROM t_json_shared_scalars SETTINGS session_timezone = 'Asia/Kolkata';
SELECT json.dt, json.dt64, json.adt FROM t_json_shared_scalars SETTINGS session_timezone = 'Asia/Kolkata';
SELECT hex(formatRowNoNewline('RowBinary', json)) FROM t_json_shared_scalars SETTINGS session_timezone = 'Asia/Kolkata';

SELECT 'parsed in the session time zone';
SELECT json.d, json.dt, toUnixTimestamp(json.dt::DateTime('UTC')), hex(formatRowNoNewline('RowBinary', json))
FROM format(JSONAsObject, 'json JSON(max_dynamic_paths = 0)', '{"d": "2020-01-02", "dt": "2020-01-02 03:04:05"}')
SETTINGS session_timezone = 'America/New_York';

DROP TABLE t_json_shared_scalars;
