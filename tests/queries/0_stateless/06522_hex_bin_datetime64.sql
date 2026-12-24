DROP TABLE IF EXISTS t_hex_datetime64;

CREATE TABLE t_hex_datetime64 (dt DateTime64(3, 'UTC')) ENGINE = Memory;
INSERT INTO t_hex_datetime64 VALUES ('2023-01-01 00:00:00.001'), ('2023-01-01 00:00:00.002');

SELECT hex(dt), bin(dt) FROM t_hex_datetime64 ORDER BY dt;
SELECT hex(dt) = hex(toDecimal64(dt, 3)) FROM t_hex_datetime64 ORDER BY dt;
SELECT uniqExact(hex(dt)) FROM t_hex_datetime64 SETTINGS optimize_injective_functions_inside_uniq = 0;
SELECT uniqExact(hex(dt)) FROM t_hex_datetime64 SETTINGS optimize_injective_functions_inside_uniq = 1;

SELECT hex(toNullable(dt)), hex(dt::Dynamic) FROM t_hex_datetime64 ORDER BY dt;

DROP TABLE t_hex_datetime64;
