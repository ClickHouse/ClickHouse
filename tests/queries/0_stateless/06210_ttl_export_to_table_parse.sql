-- Parsing and formatting of the `EXPORT TO TABLE` TTL action. Parse-only: no destination is validated here.

SELECT formatQuerySingleLine('CREATE TABLE t (ts DateTime) ENGINE = MergeTree ORDER BY ts TTL ts + INTERVAL 3 MONTH EXPORT TO TABLE cold');
SELECT formatQuerySingleLine('CREATE TABLE t (ts DateTime) ENGINE = MergeTree ORDER BY ts TTL ts + INTERVAL 3 MONTH EXPORT TO TABLE db.cold');
SELECT formatQuerySingleLine('CREATE TABLE t (ts DateTime) ENGINE = MergeTree ORDER BY ts TTL ts + INTERVAL 1 MONTH EXPORT TO TABLE cold, ts + INTERVAL 1 YEAR DELETE');
SELECT formatQuerySingleLine('ALTER TABLE t MODIFY TTL ts + INTERVAL 3 MONTH EXPORT TO TABLE cold');

-- The formatted query must parse again to the same text (round trip).
SELECT formatQuerySingleLine(formatQuerySingleLine('CREATE TABLE t (ts DateTime) ENGINE = MergeTree ORDER BY ts TTL ts + INTERVAL 3 MONTH EXPORT TO TABLE db.cold'))
     = formatQuerySingleLine('CREATE TABLE t (ts DateTime) ENGINE = MergeTree ORDER BY ts TTL ts + INTERVAL 3 MONTH EXPORT TO TABLE db.cold');

-- A destination table is required.
SELECT formatQuerySingleLine('CREATE TABLE t (ts DateTime) ENGINE = MergeTree ORDER BY ts TTL ts + INTERVAL 3 MONTH EXPORT TO TABLE'); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine('CREATE TABLE t (ts DateTime) ENGINE = MergeTree ORDER BY ts TTL ts + INTERVAL 3 MONTH EXPORT cold'); -- { serverError SYNTAX_ERROR }
