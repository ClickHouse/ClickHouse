-- `CREATE OR REPLACE TEMPORARY VIEW` respects `max_temporary_tables`.
SET max_temporary_tables = 1;
CREATE TEMPORARY TABLE occupied (x UInt8);
CREATE OR REPLACE TEMPORARY VIEW extra AS SELECT 1; -- { serverError TOO_MANY_TABLES }
DROP TEMPORARY TABLE occupied;
CREATE OR REPLACE TEMPORARY VIEW v AS SELECT 1 AS x;
-- Replacing an existing view at capacity does not need another slot.
CREATE OR REPLACE TEMPORARY VIEW v AS SELECT 2 AS x;
SELECT * FROM v;
CREATE OR REPLACE TEMPORARY VIEW extra AS SELECT 1; -- { serverError TOO_MANY_TABLES }
DROP TEMPORARY VIEW v;
SET max_temporary_tables = 0;

-- Dependencies of temporary views are tracked and released.
SET check_referential_table_dependencies = 1;
DROP TABLE IF EXISTS src1;
DROP TABLE IF EXISTS src2;
CREATE TABLE src1 (x UInt8) ENGINE = Memory;
CREATE TABLE src2 (x UInt8) ENGINE = Memory;

-- A view created through `OR REPLACE` registers its dependencies.
CREATE OR REPLACE TEMPORARY VIEW v AS SELECT * FROM src1;
DROP TABLE src1; -- { serverError HAVE_DEPENDENT_OBJECTS }

-- Replacing the view releases the old dependencies and registers the new ones.
CREATE OR REPLACE TEMPORARY VIEW v AS SELECT * FROM src2;
DROP TABLE src2; -- { serverError HAVE_DEPENDENT_OBJECTS }
DROP TABLE src1;

-- Dropping the view releases its dependencies.
DROP TEMPORARY VIEW v;
DROP TABLE src2;

-- The same for a plain `CREATE TEMPORARY VIEW`.
CREATE TABLE src1 (x UInt8) ENGINE = Memory;
CREATE TEMPORARY VIEW v AS SELECT * FROM src1;
DROP TABLE src1; -- { serverError HAVE_DEPENDENT_OBJECTS }
DROP TEMPORARY VIEW v;
DROP TABLE src1;
SELECT 'ok';
