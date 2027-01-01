DROP TABLE IF EXISTS t_hex_datetime64;

CREATE TABLE t_hex_datetime64 (dt DateTime64(3, 'UTC')) ENGINE = Memory;
INSERT INTO t_hex_datetime64 VALUES ('1969-12-31 23:59:59.999'), ('1970-01-01 00:00:00.000'), ('2023-01-01 00:00:00.001'), ('2023-01-01 00:00:00.002');

SELECT hex(dt), bin(dt) FROM t_hex_datetime64 ORDER BY dt;
SELECT hex(toDateTime64('2023-01-01 00:00:00.001', 3, 'UTC')) = hex(toInt64(1672531200001));

SELECT hex(d0) = hex(reinterpretAsInt64(d0)), bin(d0) = bin(reinterpretAsInt64(d0)),
       hex(d6) = hex(reinterpretAsInt64(d6)), bin(d6) = bin(reinterpretAsInt64(d6)),
       hex(d9) = hex(reinterpretAsInt64(d9)), bin(d9) = bin(reinterpretAsInt64(d9))
FROM (SELECT dt, toDateTime64(dt, 0, 'UTC') AS d0, toDateTime64(dt, 6, 'UTC') AS d6, toDateTime64(dt, 9, 'UTC') AS d9 FROM t_hex_datetime64)
ORDER BY dt;

SELECT uniqExact(hex(dt)) FROM t_hex_datetime64 SETTINGS optimize_injective_functions_inside_uniq = 0;
SELECT uniqExact(hex(dt)) FROM t_hex_datetime64 SETTINGS optimize_injective_functions_inside_uniq = 1;

SELECT hex(toNullable(dt)), hex(dt::Dynamic) FROM t_hex_datetime64 ORDER BY dt;

DROP TABLE t_hex_datetime64;
