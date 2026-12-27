CREATE TABLE tuple_probe (v Tuple(a UInt8, b UInt8)) ENGINE = Memory;
INSERT INTO tuple_probe VALUES ((1, 2)), ((2, 1));
SELECT v = CAST((1, 2), 'Tuple(b UInt8, a Variant(UInt8, String))'),
       v IN (SELECT CAST((1, 2), 'Tuple(b UInt8, a Variant(UInt8, String))')),
       v NOT IN (SELECT CAST((1, 2), 'Tuple(b UInt8, a Variant(UInt8, String))'))
FROM tuple_probe ORDER BY v;
DROP TABLE tuple_probe;
