-- A NULL in an exact CAST literal must occur at the same array nesting
-- depth as the Nullable target that reads it.

SET input_format_null_as_default = 1;

-- Baseline: the ordinary CAST path already rejects this shape.
SELECT CAST([[1], NULL] AS Array(Array(Nullable(Int64)))); -- { serverError TYPE_MISMATCH }

-- Wrong NULL nesting with a wide integer using the exact literal path.
SELECT CAST([[1], NULL] AS Array(Array(Nullable(Int128)))); -- { serverError TYPE_MISMATCH }

-- All CAST syntaxes must behave consistently.
SELECT CAST([[1], NULL], 'Array(Array(Nullable(Int128)))'); -- { serverError TYPE_MISMATCH }
SELECT [[1], NULL]::Array(Array(Nullable(Int128))); -- { serverError TYPE_MISMATCH }

-- Exercise the other exact numeral readers.
SELECT CAST([[1], NULL] AS Array(Array(Nullable(UInt256)))); -- { serverError TYPE_MISMATCH }
SELECT CAST([[1.5], NULL] AS Array(Array(Nullable(Decimal(10, 2))))); -- { serverError TYPE_MISMATCH }

-- NULL at exactly the Nullable depth is valid.
SELECT CAST([[1], [NULL]] AS Array(Array(Nullable(Int128))));
SELECT CAST([[NULL, NULL], [1, NULL]] AS Array(Array(Nullable(Int128))));

-- One valid NULL must not hide another NULL at an invalid depth.
SELECT CAST([[NULL], NULL] AS Array(Array(Nullable(Int128)))); -- { serverError TYPE_MISMATCH }

-- Verify deeper array nesting.
SELECT CAST([[[1]], [NULL]] AS Array(Array(Array(Nullable(Int128))))); -- { serverError TYPE_MISMATCH }
SELECT CAST([[[1]], [[NULL]]] AS Array(Array(Array(Nullable(Int128)))));

-- Repeated NULLs in a canonical `::` operand must keep the exact value, as the lowercase and spaced variants do.
SELECT [607668569663131286404589520, NULL, NULL]::Array(Nullable(UInt128)) = CAST('[607668569663131286404589520, NULL, NULL]' AS Array(Nullable(UInt128)));
SELECT [607668569663131286404589520, NULL, null]::Array(Nullable(UInt128)) = CAST('[607668569663131286404589520, NULL, NULL]' AS Array(Nullable(UInt128)));
SELECT [607668569663131286404589520,  NULL, NULL]::Array(Nullable(UInt128)) = CAST('[607668569663131286404589520, NULL, NULL]' AS Array(Nullable(UInt128)));
SELECT [1.123456789012345678901234567, NULL, NULL]::Array(Nullable(Decimal(38, 27))) = CAST('[1.123456789012345678901234567, NULL, NULL]' AS Array(Nullable(Decimal(38, 27))));
