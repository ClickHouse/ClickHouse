DROP TABLE IF EXISTS t_inferred_default_nullability;

SET data_type_default_nullable = 0;
CREATE TABLE t_inferred_default_nullability
(
    inferred_not_null NOT NULL DEFAULT toUInt64(1),
    inferred_null NULL DEFAULT toUInt64(2),
    inferred_implicit DEFAULT toUInt64(3),
    typed_not_null UInt64 NOT NULL DEFAULT 4
)
ENGINE = Memory;

INSERT INTO t_inferred_default_nullability VALUES (DEFAULT, DEFAULT, DEFAULT, DEFAULT);
SELECT toTypeName(inferred_not_null), toTypeName(inferred_null), toTypeName(inferred_implicit), toTypeName(typed_not_null)
FROM t_inferred_default_nullability;
SELECT * FROM t_inferred_default_nullability;
DROP TABLE t_inferred_default_nullability;

SET data_type_default_nullable = 1;
CREATE TABLE t_inferred_default_nullability
(
    inferred_not_null NOT NULL DEFAULT toUInt64(1),
    inferred_null NULL DEFAULT toUInt64(2),
    inferred_implicit DEFAULT toUInt64(3),
    typed_not_null UInt64 NOT NULL DEFAULT 4
)
ENGINE = Memory;

INSERT INTO t_inferred_default_nullability VALUES (DEFAULT, DEFAULT, DEFAULT, DEFAULT);
SELECT toTypeName(inferred_not_null), toTypeName(inferred_null), toTypeName(inferred_implicit), toTypeName(typed_not_null)
FROM t_inferred_default_nullability;
SELECT * FROM t_inferred_default_nullability;
DROP TABLE t_inferred_default_nullability;
