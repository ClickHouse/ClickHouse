SELECT CAST([[]], 'Array(Array(Array(UInt8)))');
SELECT array([[]], [[[toUInt8(1)]]]);
SELECT x FROM (SELECT [[]] AS x UNION ALL SELECT [[[toUInt8(1)]]] AS x) ORDER BY x;
SELECT CAST([[], []], 'Array(Array(Array(Array(String))))');
SELECT CAST(materialize([[[]], []]), 'Array(Array(Array(Array(UInt8))))');
SELECT CAST([[]], 'Array(UInt8)'); -- { serverError TYPE_MISMATCH }
SELECT CAST([[1]], 'Array(Array(Array(UInt8)))'); -- { serverError TYPE_MISMATCH }
