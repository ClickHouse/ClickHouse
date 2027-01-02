-- The data type name parser: the SQL-standard multiword spellings that start with NATIONAL,
-- and the MySQL-compatible numeric parameter of an integer type name.
-- Expected behaviour:
--   docs/reference/data-types/string.mdx lists NATIONAL CHARACTER LARGE OBJECT,
--   NATIONAL CHARACTER VARYING, NATIONAL CHAR VARYING, NATIONAL CHARACTER and NATIONAL CHAR
--   as aliases of String, and says that numeric parameters of a string type are ignored;
--   NATIONAL alone is not a type name, so nothing else continues it.
--   docs/reference/data-types/int-uint.mdx says that a numeric parameter of an integer type
--   name (TINYINT(8), SMALLINT(16), INT(32), BIGINT(64)) is accepted and ignored, and the
--   SIGNED and UNSIGNED modifiers choose the signed or the unsigned type.
-- The type of CAST(x, 'type') is parsed by the server, so a malformed spelling is reported
-- as an error instead of being accepted as some other type.

SELECT toTypeName(CAST('ab', 'NATIONAL CHARACTER LARGE OBJECT'));
SELECT toTypeName(CAST('ab', 'NATIONAL CHARACTER VARYING(2)'));
SELECT toTypeName(CAST('ab', 'NATIONAL CHAR VARYING(2)'));
SELECT toTypeName(CAST('ab', 'NATIONAL CHARACTER'));
SELECT toTypeName(CAST('ab', 'NATIONAL CHAR'));

-- NATIONAL is not a type name of its own, with or without a parameter list,
-- and no word other than the five spellings above may follow it.
SELECT CAST(1, 'NATIONAL'); -- { serverError UNKNOWN_TYPE }
SELECT CAST(1, 'NATIONAL(5)'); -- { serverError UNKNOWN_TYPE }
SELECT CAST(1, 'NATIONAL VARYING'); -- { serverError SYNTAX_ERROR }
SELECT CAST(1, 'NATIONAL LARGE OBJECT'); -- { serverError SYNTAX_ERROR }

SELECT toTypeName(CAST(1, 'INT(11)'));
SELECT toTypeName(CAST(1, 'INT(11) UNSIGNED'));
SELECT toTypeName(CAST(1, 'BIGINT(20) UNSIGNED'));

-- The parameter list of an integer type name holds one number and has to be closed
-- right after it; otherwise the type name is rejected.
SELECT CAST(1, 'INT(11, 2)'); -- { serverError SYNTAX_ERROR }
SELECT CAST(1, 'SMALLINT(5,)'); -- { serverError SYNTAX_ERROR }
SELECT CAST(1, 'INT(11 UNSIGNED)'); -- { serverError SYNTAX_ERROR }
SELECT CAST(1, 'BIGINT(20'); -- { serverError SYNTAX_ERROR }
