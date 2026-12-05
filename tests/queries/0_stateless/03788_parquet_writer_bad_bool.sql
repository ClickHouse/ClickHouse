insert into function file(currentDatabase() || '.parquet') select x from format(RowBinary, 'x Bool', 'a');
select x, reinterpret(x, 'UInt8') from file(currentDatabase() || '.parquet');
insert into function file(currentDatabase() || '_reinterpret.parquet') select reinterpret(toUInt8(97), 'Bool') as x;
select x, reinterpret(x, 'UInt8') from file(currentDatabase() || '_reinterpret.parquet');
