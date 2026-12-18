-- A JIT-compiled shift of a 128-bit integer by an amount computed from a 128-bit integer must not crash the server
-- on x86-64: https://github.com/llvm/llvm-project/issues/233186

SET compile_expressions = 1, min_count_to_compile_expression = 0;

DROP TABLE IF EXISTS t_jit_shift_128;
CREATE TABLE t_jit_shift_128 (s128 Int128, u128 UInt128) ENGINE = Memory;
INSERT INTO t_jit_shift_128 VALUES
    (0, 0), (1, 1), (63, 63), (64, 64), (127, 127), (128, 128), (255, 255), (256, 256), (257, 257),
    (-1, 18446744073709551616), (-63, 170141183460469231731687303715884105728), (-129, 340282366920938463463374607431768211455);

-- Each statement reads one column: a second input column can hide the crash.
SELECT bitShiftLeft(s128, toUInt8(s128)) AS r FROM t_jit_shift_128 ORDER BY r SETTINGS log_comment = '06069_shl_s128_u8';
SELECT bitShiftLeft(s128, toUInt16(s128)) AS r FROM t_jit_shift_128 ORDER BY r SETTINGS log_comment = '06069_shl_s128_u16';
SELECT bitShiftLeft(s128, toUInt64(s128)) AS r FROM t_jit_shift_128 ORDER BY r SETTINGS log_comment = '06069_shl_s128_u64';
SELECT bitShiftLeft(u128, toUInt8(u128)) AS r FROM t_jit_shift_128 ORDER BY r SETTINGS log_comment = '06069_shl_u128_u8';
SELECT bitShiftLeft(u128, toUInt16(u128)) AS r FROM t_jit_shift_128 ORDER BY r SETTINGS log_comment = '06069_shl_u128_u16';
SELECT bitShiftLeft(u128, toUInt64(u128)) AS r FROM t_jit_shift_128 ORDER BY r SETTINGS log_comment = '06069_shl_u128_u64';
SELECT bitShiftRight(u128, toUInt8(u128)) AS r FROM t_jit_shift_128 ORDER BY r SETTINGS log_comment = '06069_shr_u128_u8';
SELECT bitShiftRight(u128, toUInt16(u128)) AS r FROM t_jit_shift_128 ORDER BY r SETTINGS log_comment = '06069_shr_u128_u16';
SELECT bitShiftRight(u128, toUInt64(u128)) AS r FROM t_jit_shift_128 ORDER BY r SETTINGS log_comment = '06069_shr_u128_u64';

-- Compiled by a filter step, so it only depends on the embedded compiler being available.
SELECT number FROM numbers(1000) WHERE (number + 1) * 2 > 10 SETTINGS log_comment = '06069_compiler' FORMAT Null;

SYSTEM FLUSH LOGS query_log;

-- The shifts must compile whenever the control does: the test stays green on a build without the embedded compiler.
WITH shapes AS
(
    SELECT log_comment, argMax(ProfileEvents['CompiledFunctionExecute'] > 0, event_time_microseconds) AS compiled
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06069\_%'
        -- Not the runner's own `log_comment` (`<file>-<database>`) of the queries that do not set one.
        AND log_comment NOT LIKE '%.sql-%'
    GROUP BY log_comment
)
SELECT log_comment, compiled = (SELECT compiled FROM shapes WHERE log_comment = '06069_compiler')
FROM shapes
WHERE log_comment != '06069_compiler'
ORDER BY log_comment;

DROP TABLE t_jit_shift_128;
