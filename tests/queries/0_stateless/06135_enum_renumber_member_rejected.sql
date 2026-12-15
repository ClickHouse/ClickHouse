-- Changing the value of an existing Enum member must be rejected, whatever the order of the member names.
-- https://github.com/ClickHouse/ClickHouse/issues/116182

SELECT CAST(CAST('new' AS Enum8('new' = 1, 'shipped' = 2)) AS Enum8('new' = 9, 'shipped' = 2)); -- { serverError CANNOT_CONVERT_TYPE }
SELECT CAST(CAST('new' AS Enum8('new' = 1, 'shipped' = 2)) AS Enum16('new' = 9, 'shipped' = 2)); -- { serverError CANNOT_CONVERT_TYPE }
SELECT CAST(CAST('new' AS Enum16('new' = 1, 'shipped' = 2)) AS Enum8('new' = 9, 'shipped' = 2)); -- { serverError CANNOT_CONVERT_TYPE }

-- Same values in a different order, and added members, are still allowed.
SELECT CAST(CAST('new' AS Enum8('new' = 1, 'shipped' = 2)) AS Enum8('shipped' = 2, 'new' = 1));
SELECT CAST(CAST('shipped' AS Enum8('new' = 1, 'shipped' = 2)) AS Enum8('new' = 1, 'shipped' = 2, 'archived' = 0));
-- Names are matched exactly: a name that looks like a number is not read as a value.
SELECT toTypeName(CAST(CAST('1' AS Enum8('1' = 2)) AS Enum8('b' = 1, 'a' = 2)));

DROP TABLE IF EXISTS enum_renumber;
CREATE TABLE enum_renumber (id UInt32, status Enum8('new' = 1, 'shipped' = 2, 'cancelled' = 3)) ENGINE = MergeTree ORDER BY id;
INSERT INTO enum_renumber VALUES (1, 'new'), (2, 'shipped'), (3, 'cancelled');

ALTER TABLE enum_renumber MODIFY COLUMN status Enum8('new' = 9, 'shipped' = 2, 'cancelled' = 3) SETTINGS mutations_sync = 2; -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE enum_renumber MODIFY COLUMN status Enum8('new' = 1, 'shipped' = 2, 'cancelled' = 3, 'returned' = 4) SETTINGS mutations_sync = 2;

SELECT id, status FROM enum_renumber ORDER BY id;

DROP TABLE enum_renumber;
