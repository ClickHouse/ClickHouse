-- The specialized CSV reader reads the common shapes of `Decimal32`, `Decimal64`, `Date` and `DateTime` itself
-- and leaves every other input to the serialization. Both must give what the generic reader gives, so every
-- case is read with `input_format_csv_specialized_reader` on, then off. Rows with errors are skipped.

SET input_format_allow_errors_num = 100, input_format_allow_errors_ratio = 1;

SELECT 'Decimal(9, 2)';
SELECT * FROM format(CSV, 'id UInt8, v Decimal(9, 2), t UInt8', $$1,1,7
2,-1.5,7
3,+2.345,7
4,.5,7
5,5.,7
6,"3.25",7
7,'-0.01',7
8,1234567.89,7
9,12345678,7
10,0000001.10,7
11,1e2,7
12,1.2.3,7
13,-,7
14,"1.5,7
15,-0.001,7
$$) SETTINGS input_format_csv_specialized_reader = 1;
SELECT * FROM format(CSV, 'id UInt8, v Decimal(9, 2), t UInt8', $$1,1,7
2,-1.5,7
3,+2.345,7
4,.5,7
5,5.,7
6,"3.25",7
7,'-0.01',7
8,1234567.89,7
9,12345678,7
10,0000001.10,7
11,1e2,7
12,1.2.3,7
13,-,7
14,"1.5,7
15,-0.001,7
$$) SETTINGS input_format_csv_specialized_reader = 0;

SELECT 'Decimal(18, 18) and Decimal(18, 0)';
SELECT * FROM format(CSV, 'id UInt8, a Decimal(18, 18), b Decimal(18, 0)', $$1,0.1234567890123456789,123456789012345678
2,-0.000000000000000001,-1.999
3,1,1
4,0,1234567890123456789
$$) SETTINGS input_format_csv_specialized_reader = 1;
SELECT * FROM format(CSV, 'id UInt8, a Decimal(18, 18), b Decimal(18, 0)', $$1,0.1234567890123456789,123456789012345678
2,-0.000000000000000001,-1.999
3,1,1
4,0,1234567890123456789
$$) SETTINGS input_format_csv_specialized_reader = 0;

SELECT 'Date';
SELECT * FROM format(CSV, 'id UInt8, v Date', $$1,2000-01-01
2,"2000-02-29"
3,'2000-12-31'
4,2000-1-5
5,20000105
6,1969-12-31
7,2149-06-07
8,0000-00-00
9,2000-02-30
10,"2000-01-01
11,2000-01-01x
$$) SETTINGS input_format_csv_specialized_reader = 1;
SELECT * FROM format(CSV, 'id UInt8, v Date', $$1,2000-01-01
2,"2000-02-29"
3,'2000-12-31'
4,2000-1-5
5,20000105
6,1969-12-31
7,2149-06-07
8,0000-00-00
9,2000-02-30
10,"2000-01-01
11,2000-01-01x
$$) SETTINGS input_format_csv_specialized_reader = 0;

SELECT 'DateTime';
SELECT id, v, toUnixTimestamp(v) FROM format(CSV, 'id UInt8, v DateTime(\'America/New_York\')', $$1,2000-01-01 00:00:00
2,"2000-06-30 12:34:56"
3,2021-03-14 02:30:00
4,2021-11-07 01:30:00
5,2000-01-01T00:00:00
6,2000-01-01 00:00:00.5
7,2000-02-30 00:00:00
8,2000-01-01 24:00:00
9,1969-12-31 23:59:59
10,2106-02-07 06:28:16
11,2000-01-01 00:00:00Z
$$) SETTINGS input_format_csv_specialized_reader = 1;
SELECT id, v, toUnixTimestamp(v) FROM format(CSV, 'id UInt8, v DateTime(\'America/New_York\')', $$1,2000-01-01 00:00:00
2,"2000-06-30 12:34:56"
3,2021-03-14 02:30:00
4,2021-11-07 01:30:00
5,2000-01-01T00:00:00
6,2000-01-01 00:00:00.5
7,2000-02-30 00:00:00
8,2000-01-01 24:00:00
9,1969-12-31 23:59:59
10,2106-02-07 06:28:16
11,2000-01-01 00:00:00Z
$$) SETTINGS input_format_csv_specialized_reader = 0;

SELECT 'DateTime, basic';
SELECT id, v, toUnixTimestamp(v) FROM format(CSV, 'id UInt8, v DateTime(\'UTC\')', $$1,2000-01-01 00:00:00
2,"2000-06-30 12:34:56"
3,2000-02-30 00:00:00
4,2000-01-01 24:00:00
$$) SETTINGS input_format_csv_specialized_reader = 1, date_time_input_format = 'basic';
SELECT id, v, toUnixTimestamp(v) FROM format(CSV, 'id UInt8, v DateTime(\'UTC\')', $$1,2000-01-01 00:00:00
2,"2000-06-30 12:34:56"
3,2000-02-30 00:00:00
4,2000-01-01 24:00:00
$$) SETTINGS input_format_csv_specialized_reader = 0, date_time_input_format = 'basic';

SELECT 'Float64';
SELECT * FROM format(CSV, 'id UInt8, v Float64', $$1,1.5
2,"2.5"
3,0.1
4,1e400
5,-0
$$) SETTINGS input_format_csv_specialized_reader = 1, precise_float_parsing = 0;
SELECT * FROM format(CSV, 'id UInt8, v Float64', $$1,1.5
2,"2.5"
3,0.1
4,1e400
5,-0
$$) SETTINGS input_format_csv_specialized_reader = 0, precise_float_parsing = 0;

SELECT 'DateTime before the epoch in a time zone east of UTC';
SELECT id, v, toUnixTimestamp(v) FROM format(CSV, 'id UInt8, v DateTime(\'Asia/Kolkata\')', $$1,1970-01-01 00:00:00
2,1970-01-01 05:30:00
3,"1970-01-01 06:00:00"
$$) SETTINGS input_format_csv_specialized_reader = 1;
SELECT id, v, toUnixTimestamp(v) FROM format(CSV, 'id UInt8, v DateTime(\'Asia/Kolkata\')', $$1,1970-01-01 00:00:00
2,1970-01-01 05:30:00
3,"1970-01-01 06:00:00"
$$) SETTINGS input_format_csv_specialized_reader = 0;
