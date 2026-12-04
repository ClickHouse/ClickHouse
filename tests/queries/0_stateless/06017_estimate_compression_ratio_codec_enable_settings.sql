-- estimateCompressionRatio must reject a codec whose enable setting is disabled, like a column definition does.

SET enable_wallaby_codec = 0, enable_zxc_codec = 0;

SELECT estimateCompressionRatio('Wallaby')(toFloat64(number)) FROM numbers(1000); -- { serverError BAD_ARGUMENTS }
SELECT estimateCompressionRatio('wallaby', 65536)(toFloat64(number)) FROM numbers(1000); -- { serverError BAD_ARGUMENTS }
SELECT estimateCompressionRatio('Wallaby')(toFloat64(number)) FROM numbers(0); -- { serverError BAD_ARGUMENTS }
SELECT estimateCompressionRatio('Delta, ZXC')(number) FROM numbers(1000); -- { serverError BAD_ARGUMENTS }
SELECT estimateCompressionRatio('FirstApplicable(Wallaby, ZSTD)')(toFloat64(number)) FROM numbers(1000); -- { serverError BAD_ARGUMENTS }
SELECT estimateCompressionRatioIf('Wallaby')(toFloat64(number), number % 2 = 0) FROM numbers(1000); -- { serverError BAD_ARGUMENTS }
SELECT estimateCompressionRatioState('Wallaby')(toFloat64(number)) FROM numbers(1000) FORMAT Null; -- { serverError BAD_ARGUMENTS }
SELECT estimateCompressionRatio('Wallaby')(toFloat64(number)) OVER () FROM numbers(10) FORMAT Null; -- { serverError BAD_ARGUMENTS }
CREATE TABLE estimate_wallaby (s AggregateFunction(estimateCompressionRatio('Wallaby'), Float64)) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }

-- Codecs without an enable setting and the default codec are not affected.
SELECT estimateCompressionRatio('ZSTD')(number) > 1, estimateCompressionRatio('Delta, LZ4')(number) > 1, estimateCompressionRatio(number) > 1 FROM numbers(1000);
SELECT estimateCompressionRatio('FirstApplicable(FPC, ZSTD)')(toFloat64(number)) > 1 FROM numbers(1000);

SELECT estimateCompressionRatio('Wallaby')(toFloat64(number)) > 1 FROM numbers(1000) SETTINGS enable_wallaby_codec = 1;
SELECT estimateCompressionRatio('Delta, ZXC')(number) > 1 FROM numbers(1000) SETTINGS enable_zxc_codec = 1;
SELECT estimateCompressionRatio('FirstApplicable(Wallaby, ZSTD)')(toFloat64(number)) > 1 FROM numbers(1000) SETTINGS enable_wallaby_codec = 1;
