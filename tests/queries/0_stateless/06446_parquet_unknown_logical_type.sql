-- https://github.com/ClickHouse/ClickHouse/issues/145961
-- An OPTIONAL INT32 column `c` (-3, 1, 2, 10, NULL) whose LogicalType sets union field 50, a member unknown to the reader.
-- As LogicalTypes.md says, the annotation is ignored and the column is read by its physical type.

DESCRIBE format(Parquet, base64Decode('UEFSMRUAFSwVLCwVChUAFQYVBgAAAgAAAAMP/f///wEAAAACAAAACgAAABUCGSxIBnNjaGVtYRUCABUCJQIYAWNsDGQAAAAWChkcGRwmABwVAhklAAYZGAFjFQAWChZOFk4mCAAAFk4WCgAoBWNyYWZ0GRwcAAAATQAAAFBBUjE='));
SELECT * FROM format(Parquet, base64Decode('UEFSMRUAFSwVLCwVChUAFQYVBgAAAgAAAAMP/f///wEAAAACAAAACgAAABUCGSxIBnNjaGVtYRUCABUCJQIYAWNsDGQAAAAWChkcGRwmABwVAhklAAYZGAFjFQAWChZOFk4mCAAAFk4WCgAoBWNyYWZ0GRwcAAAATQAAAFBBUjE='));
SELECT * FROM format(Parquet, 'c Nullable(Int32)', base64Decode('UEFSMRUAFSwVLCwVChUAFQYVBgAAAgAAAAMP/f///wEAAAACAAAACgAAABUCGSxIBnNjaGVtYRUCABUCJQIYAWNsDGQAAAAWChkcGRwmABwVAhklAAYZGAFjFQAWChZOFk4mCAAAFk4WCgAoBWNyYWZ0GRwcAAAATQAAAFBBUjE='));

-- A REQUIRED INT64 column `c` (1700000000123456, microseconds) with the same unknown logical type.
-- Only the type inferred from the physical type can be requested: `DateTime64` would read the number as seconds.
SELECT * FROM format(Parquet, 'c Nullable(Int64)', base64Decode('UEFSMRUAFRAVECwVAhUAFQYVBgAAQCIgGCQKBgAVAhksSAZzY2hlbWEVAgAVBCUAGAFjbAxkAAAAFgIZHBkcJggcFQQZFQAZGAFjFQAWAhYyFjImCAAAFjIWAgA5HBwAAABFAAAAUEFSMQ=='));
SELECT * FROM format(Parquet, 'c DateTime64(6, \'UTC\')', base64Decode('UEFSMRUAFRAVECwVAhUAFQYVBgAAQCIgGCQKBgAVAhksSAZzY2hlbWEVAgAVBCUAGAFjbAxkAAAAFgIZHBkcJggcFQQZFQAZGAFjFQAWAhYyFjImCAAAFjIWAgA5HBwAAABFAAAAUEFSMQ==')); -- { serverError INCORRECT_DATA }

-- A REQUIRED INT32 column `c` (-1, 1) with the same unknown logical type and min/max statistics 5 and 10.
-- The column order of an unknown logical type is ignored, so the statistics must not skip the row group.
INSERT INTO FUNCTION file(currentDatabase() || '_06446.parquet', RawBLOB) SELECT base64Decode('UEFSMRUAFRAVECwVBBUAFQYVBgAA/////wEAAAAVAhksSAZzY2hlbWEVAgAVAiUAGAFjbAxkAAAAFgQZHBkcJggcFQIZFQAZGAFjFQAWBBYyFjImCDxYBAoAAAAYBAUAAAAAAAAWMhYEADkcHAAAAFMAAABQQVIx') SETTINGS engine_file_truncate_on_insert = 1;
SELECT * FROM file(currentDatabase() || '_06446.parquet', Parquet) WHERE c = 1;

-- The same INT64 column inserted through a subquery. The structure of the insertion table doesn't reach the reader there,
-- so the column is read as Int64 and the INSERT casts the number as seconds. The reader can't know the unit
-- of an unknown logical type; the caller has to convert it, e.g. with fromUnixTimestamp64Micro.
INSERT INTO FUNCTION file(currentDatabase() || '_06446_us.parquet', RawBLOB) SELECT base64Decode('UEFSMRUAFRAVECwVAhUAFQYVBgAAQCIgGCQKBgAVAhksSAZzY2hlbWEVAgAVBCUAGAFjbAxkAAAAFgIZHBkcJggcFQQZFQAZGAFjFQAWAhYyFjImCAAAFjIWAgA5HBwAAABFAAAAUEFSMQ==') SETTINGS engine_file_truncate_on_insert = 1;
DROP TABLE IF EXISTS dst;
CREATE TABLE dst (c DateTime64(6, 'UTC')) ENGINE = Memory;
INSERT INTO dst SELECT * FROM (SELECT * FROM file(currentDatabase() || '_06446_us.parquet', Parquet));
INSERT INTO dst SELECT fromUnixTimestamp64Micro(c, 'UTC') FROM file(currentDatabase() || '_06446_us.parquet', Parquet, 'c Int64');
SELECT * FROM dst ORDER BY c;
DROP TABLE dst;
