-- A `Memory` table keeps the column of the query that filled it, with another `session_timezone` than the query that reads it.

CREATE TABLE json_memory (data JSON) ENGINE = Memory;
INSERT INTO json_memory SELECT CAST(map('date_time', toDateTime(0)::Dynamic, 'array', [toDateTime(0)]::Dynamic), 'JSON') SETTINGS session_timezone = 'UTC';

SELECT JSONAllPathsWithTypes(data) FROM json_memory;
SELECT JSONAllValues(data) FROM json_memory SETTINGS session_timezone = 'UTC';
SELECT JSONAllValues(data) FROM json_memory SETTINGS session_timezone = 'Asia/Kolkata';

DROP TABLE json_memory;
