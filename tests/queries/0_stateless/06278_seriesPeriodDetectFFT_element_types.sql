-- Tags: no-fasttest
-- Tag no-fasttest: needs the pocketfft contrib (USE_POCKETFFT, src/Functions/seriesPeriodDetectFFT.cpp:3).

-- seriesPeriodDetectFFT accepts "Array((U)Int8/16/32/64)" and "Array(Float*)" and returns the
-- period of the dominant frequency component (FunctionDocumentation in
-- src/Functions/seriesPeriodDetectFFT.cpp; the documented example repeats a 3-element pattern and
-- returns 3). executeImpl dispatches on the concrete element column type, and an array literal only
-- ever yields UInt8/UInt16/Int32/Float64, so the dispatch for the other documented element types
-- was never executed. CAST pins the element type.
--
-- Every series below is the same 3-element pattern repeated 8 times, so the period is 3 for all of
-- them, independently of the element type.

SELECT 'UInt32', seriesPeriodDetectFFT(CAST([10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30], 'Array(UInt32)'));
SELECT 'UInt64', seriesPeriodDetectFFT(CAST([10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30], 'Array(UInt64)'));
SELECT 'Int8', seriesPeriodDetectFFT(CAST([10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30], 'Array(Int8)'));
SELECT 'Int16', seriesPeriodDetectFFT(CAST([10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30], 'Array(Int16)'));
SELECT 'Int64', seriesPeriodDetectFFT(CAST([10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30, 10, 20, 30], 'Array(Int64)'));
SELECT 'Float32', seriesPeriodDetectFFT(CAST([10.5, 20.5, 40.5, 10.5, 20.5, 40.5, 10.5, 20.5, 40.5, 10.5, 20.5, 40.5, 10.5, 20.5, 40.5, 10.5, 20.5, 40.5, 10.5, 20.5, 40.5, 10.5, 20.5, 40.5], 'Array(Float32)'));
