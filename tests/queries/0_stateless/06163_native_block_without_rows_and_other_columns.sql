-- A block of the `Native` format without rows was not brought to the header: it went on with the columns written
-- in the data instead of the columns of the table, and the check of its structure after that was a logical error.

-- A block without rows with one column, `b String`.
SELECT count() FROM format(Native, 'a UInt64, b String', unhex('0100016206537472696e67'));

-- The same block, and then a block of two rows with both columns.
SELECT * FROM format(Native, 'a UInt64, b String', unhex('0100016206537472696e67020201610655496e74363400000000000000000100000000000000016206537472696e6701300131')) ORDER BY a;

-- A block without rows with the columns in another order: `b String, a UInt64`.
SELECT count() FROM format(Native, 'a UInt64, b String', unhex('0200016206537472696e6701610655496e743634'));

-- A block without rows with a column that the table does not have: `c String`.
SELECT count() FROM format(Native, 'a UInt64, b String', unhex('0100016306537472696e67'));
