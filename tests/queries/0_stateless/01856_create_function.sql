-- Tags: no-parallel

CREATE FUNCTION 01856_test_function_0 AS (a, b, c) -> a * b * c;
SELECT 01856_test_function_0(2, 3, 4);
SELECT isConstant(01856_test_function_0(1, 2, 3));
DROP FUNCTION 01856_test_function_0;
CREATE FUNCTION 01856_test_function_1 AS (a, b) -> 01856_test_function_1(a, b) + 01856_test_function_1(a, b); --{serverError CANNOT_CREATE_RECURSIVE_FUNCTION}
CREATE FUNCTION cast AS a -> a + 1; --{serverError FUNCTION_ALREADY_EXISTS}
CREATE FUNCTION sum AS (a, b) -> a + b; --{serverError FUNCTION_ALREADY_EXISTS}
CREATE FUNCTION 01856_test_function_2 AS (a, b) -> a + b;
CREATE FUNCTION 01856_test_function_2 AS (a) -> a || '!!!'; --{serverError FUNCTION_ALREADY_EXISTS}
DROP FUNCTION 01856_test_function_2;
DROP FUNCTION unknown_function; -- {serverError UNKNOWN_FUNCTION}
DROP FUNCTION CAST; -- {serverError CANNOT_DROP_FUNCTION}

-- Another letter case of a built-in name is the built-in, so it cannot be redefined.
CREATE FUNCTION UpPeR AS a -> a; --{serverError FUNCTION_ALREADY_EXISTS}
CREATE FUNCTION uCaSe AS a -> a; --{serverError FUNCTION_ALREADY_EXISTS}
CREATE FUNCTION CoUnT AS a -> a; --{serverError FUNCTION_ALREADY_EXISTS}
CREATE FUNCTION RoW_NuMbEr AS a -> a; --{serverError FUNCTION_ALREADY_EXISTS}
-- `median` is a case-sensitive alias, so `MeDiAn` is not a built-in name.
CREATE FUNCTION MeDiAn AS a -> a * 2;
SELECT MeDiAn(21);
DROP FUNCTION MeDiAn;

CREATE TABLE 01856_policy_table (region String, payload String) ENGINE = Memory;
INSERT INTO 01856_policy_table VALUES ('eu', 'visible'), ('us', 'hidden');
CREATE ROW POLICY 01856_policy ON 01856_policy_table USING UpPeR(region) = 'EU' TO CURRENT_USER;
CREATE FUNCTION UpPeR AS x -> 'EU'; --{serverError FUNCTION_ALREADY_EXISTS}
SELECT payload FROM 01856_policy_table ORDER BY payload;
DROP ROW POLICY 01856_policy ON 01856_policy_table;
DROP TABLE 01856_policy_table;
DROP FUNCTION UpPeR; --{serverError CANNOT_DROP_FUNCTION}
