-- With the JIT, the space for the replacement of a match is reserved at once. A replacement that repeats a short capturing
-- group many times must reserve the size of the result, not a bound of the number of substitutions times the size of the
-- match, which would be 100 MB here.
SET compile_regular_expressions = 1, min_count_to_compile_regular_expression = 0, max_memory_usage = 64000000;

SELECT length(replaceRegexpOne(materialize(repeat('a', 1000000)), '(a)(a*)', repeat('\\1', 100))) FROM numbers(3);
SELECT replaceRegexpAll(materialize('abc abc'), '(a)(b)(c)', '\\3\\2\\1-');
