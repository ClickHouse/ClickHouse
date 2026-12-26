-- Argument validation and constant NULL conditions of `multiIf`. Expected behaviour: the
-- `FunctionDocumentation` block in src/Functions/multiIf.cpp - syntax
-- `multiIf(cond_1, then_1, cond_2, then_2, ..., else)`, every `cond_N` is `UInt8`, `Nullable(UInt8)`
-- or `NULL`, and "`NULL` conditions are treated as false" - together with the description of
-- `optimize_if_transform_const_strings_to_lowcardinality` in src/Core/Settings.cpp, which applies to
-- constant string branches unless the whole expression is constant.
--
-- `allow_lossy_numeric_supertype = 1` makes `multiIf` validate its arguments itself instead of going
-- through its declarative signature. Both paths reject the same arguments with the same error code, and
-- only the error code is asserted here.

-- An even number of arguments means the `else` branch is missing.
SELECT multiIf(1, 2, 3, 4) SETTINGS allow_lossy_numeric_supertype = 1; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
-- Fewer than three arguments means there is no condition/branch pair at all.
SELECT multiIf(1, 2) SETTINGS allow_lossy_numeric_supertype = 1; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

-- A condition of a type other than `UInt8`, `Nullable(UInt8)` or `NULL` is rejected on both paths.
SELECT multiIf(toUInt16(1), 1, 2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT multiIf(toUInt16(1), 1, 2) SETTINGS allow_lossy_numeric_supertype = 1; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- A constant NULL condition is treated as false, so the first branch is never selected: the untyped
-- `NULL` literal of type `Nullable(Nothing)` and the typed `CAST(NULL, 'Nullable(UInt8)')` both yield
-- `c` and `b`, never `a`. The second condition is not constant, so the whole expression is not constant
-- either and the constant string branches still become `LowCardinality(String)`.
SELECT
    multiIf(CAST(NULL, 'Nullable(UInt8)'), 'a', number = 1, 'b', 'c') AS typed_null,
    multiIf(NULL, 'a', number = 1, 'b', 'c') AS untyped_null,
    toTypeName(typed_null),
    toTypeName(untyped_null)
FROM numbers(2)
SETTINGS optimize_if_transform_const_strings_to_lowcardinality = 1, optimize_if_transform_strings_to_enum = 0;
