DROP TABLE IF EXISTS inferred_not_null;

SET data_type_default_nullable = 1;
CREATE TABLE inferred_not_null
(
    ts DateTime,
    d NOT NULL DEFAULT toDate(ts),
    typed Date NOT NULL DEFAULT toDate(ts),
    inferred DEFAULT toDate(ts)
)
ENGINE = MergeTree ORDER BY d SETTINGS allow_nullable_key = 0;

INSERT INTO inferred_not_null (ts) VALUES ('2026-01-02 03:04:05');
SELECT toTypeName(ts), toTypeName(d), toTypeName(typed), toTypeName(inferred), d FROM inferred_not_null;
DROP TABLE inferred_not_null;

SET data_type_default_nullable = 0;
CREATE TABLE inferred_not_null
(
    n Nullable(UInt32),
    required_n NOT NULL DEFAULT n,
    implicit_n DEFAULT n,
    explicit_n NULL DEFAULT n,
    s LowCardinality(Nullable(String)),
    required_s NOT NULL DEFAULT s
)
ENGINE = Memory;

INSERT INTO inferred_not_null (n, s) VALUES (42, 'ok');
SELECT toTypeName(required_n), toTypeName(implicit_n), toTypeName(explicit_n), toTypeName(required_s), required_n, required_s
FROM inferred_not_null;
DROP TABLE inferred_not_null;

CREATE TABLE inferred_not_null (n NOT NULL DEFAULT NULL) ENGINE = Memory; -- { serverError ILLEGAL_SYNTAX_FOR_DATA_TYPE }
