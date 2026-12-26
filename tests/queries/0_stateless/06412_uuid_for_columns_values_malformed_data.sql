-- Malformed COLUMN_UUID text cannot describe a schema, so `values` must keep the argument as row data.
SELECT c1 FROM values('x UnknownType COLUMN_UUID ''oops''', 'second') ORDER BY c1;
SELECT c1 FROM values('x UInt8 COLUMN_UUID ''oops''', 'second') ORDER BY c1;

CREATE TABLE t_uuid_for_columns_values_malformed_data AS values('x UnknownType COLUMN_UUID ''oops''', 'second');
SELECT count() FROM t_uuid_for_columns_values_malformed_data;
SELECT count() FROM t_uuid_for_columns_values_malformed_data WHERE c1 = 'x UnknownType COLUMN_UUID ''oops''';
SELECT count() FROM t_uuid_for_columns_values_malformed_data WHERE c1 = 'second';
SELECT position(create_table_query, 'UnknownType COLUMN_UUID') > 0 FROM system.tables WHERE database = currentDatabase() AND table = 't_uuid_for_columns_values_malformed_data';
DROP TABLE t_uuid_for_columns_values_malformed_data;

-- Real column declarations and table-function structures still reject malformed UUIDs.
CREATE TABLE t_uuid_for_columns_malformed_tf AS null('x UInt8 COLUMN_UUID ''oops'''); -- { serverError CANNOT_PARSE_UUID }
CREATE TABLE t_uuid_for_columns_malformed_real (x UInt8 COLUMN_UUID 'oops') ENGINE = Memory; -- { clientError CANNOT_PARSE_UUID }
