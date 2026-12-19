SELECT formatQueryFromJSON(parseQueryToJSON('CREATE TABLE t (LOCAL TYPE T AS UInt64 CHECK VALUE > 0, x T, y T) ENGINE = Memory'));
SELECT formatQueryFromJSON(parseQueryToJSON('CREATE TYPE T AS UInt64 CHECK VALUE > 0'));
SELECT formatQueryFromJSON(parseQueryToJSON('CREATE OR REPLACE TYPE T AS String CHECK notEmpty(VALUE)'));
SELECT formatQueryFromJSON(replace(parseQueryToJSON('CREATE TABLE t (LOCAL TYPE T AS UInt64, x T) ENGINE = Memory'), '"local":true', '"local":false')); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON(replace(parseQueryToJSON('CREATE TABLE t (LOCAL TYPE T AS UInt64, x T) ENGINE = Memory'), '"or_replace":false', '"or_replace":true')); -- { serverError BAD_ARGUMENTS }

-- Check every output, even with repeated expressions or different base types.
CREATE TABLE bad (LOCAL TYPE X AS Int64 CHECK VALUE > 0, LOCAL TYPE Y AS Int64 CHECK VALUE + 1, x X, y Y) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
CREATE TABLE bad (LOCAL TYPE X AS Int64 CHECK VALUE > 0, LOCAL TYPE Y AS String CHECK length(VALUE), x X, y Y) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
CREATE TABLE bad (LOCAL TYPE X AS String CHECK match(VALUE, '['), x X) ENGINE = Memory; -- { serverError CANNOT_COMPILE_REGEXP }

SET async_insert = 0;
CREATE TABLE local_checks
(
    LOCAL TYPE X AS Int64 CHECK VALUE > 0,
    LOCAL TYPE Y AS Int64 CHECK VALUE > 0,
    id UInt64, x X, y Y,
    CONSTRAINT udt_renamed_check_1 CHECK id != 123
) ENGINE = MergeTree ORDER BY id;

ALTER TABLE local_checks ADD COLUMN `greater(x, 0)` UInt8; -- { serverError AMBIGUOUS_COLUMN_NAME }
ALTER TABLE local_checks RENAME COLUMN x TO renamed;
ALTER TABLE local_checks MODIFY COLUMN renamed Int64 COMMENT 'updated';
ALTER TABLE local_checks MODIFY COLUMN renamed String; -- { serverError NOT_IMPLEMENTED }
INSERT INTO local_checks VALUES (1, 0, 7); -- { serverError VIOLATED_CONSTRAINT }
INSERT INTO local_checks VALUES (1, 7, 0); -- { serverError VIOLATED_CONSTRAINT }
SELECT name FROM system.constraints WHERE database = currentDatabase() AND table = 'local_checks' ORDER BY name;
ALTER TABLE local_checks DROP CONSTRAINT udt_renamed_check_1;
ALTER TABLE local_checks DROP COLUMN y;
SELECT name FROM system.constraints WHERE database = currentDatabase() AND table = 'local_checks';
INSERT INTO local_checks VALUES (1, 0); -- { serverError VIOLATED_CONSTRAINT }
DROP TABLE local_checks;
