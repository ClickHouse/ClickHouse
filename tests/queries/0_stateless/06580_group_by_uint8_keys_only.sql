SELECT count(), sum(k)
FROM (SELECT toUInt8(number) AS k FROM numbers(257) GROUP BY k);

SELECT toUInt8(255) AS k FROM numbers(2) GROUP BY k SETTINGS optimize_group_by_constant_keys = 1;
