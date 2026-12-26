-- `multiSearchFirstIndex` and `multiSearchFirstPosition` support up to 255 needles. With more needles in a non-constant array
-- they returned 0 (no match) for a needle that is in the haystack, while a constant array was rejected.

SELECT '255 needles';
SELECT multiSearchFirstIndex(materialize('target'), materialize(arrayConcat(arrayMap(x -> 'zzzz', range(254)), ['target'])));
SELECT multiSearchFirstPosition(materialize('target'), materialize(arrayConcat(arrayMap(x -> 'zzzz', range(254)), ['target'])));

SELECT 'the limit is per row';
SELECT multiSearchFirstIndex(materialize('target'), arrayConcat(arrayMap(x -> 'zzzz', range(200 + number)), ['target'])) FROM numbers(3);

SELECT 'more needles';
SELECT multiSearchFirstIndex(materialize('target'), materialize(arrayConcat(arrayMap(x -> 'zzzz', range(255)), ['target']))); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT multiSearchFirstIndex(materialize('target'), materialize(arrayConcat(arrayMap(x -> 'zzzz', range(256)), ['target']))); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT multiSearchFirstPosition(materialize('target'), materialize(arrayConcat(arrayMap(x -> 'zzzz', range(256)), ['target']))); -- { serverError TOO_MANY_ARGUMENTS_FOR_FUNCTION }
SELECT multiSearchFirstIndexCaseInsensitive(materialize('TARGET'), materialize(arrayConcat(arrayMap(x -> 'zzzz', range(256)), ['target']))); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT multiSearchFirstPositionUTF8(materialize('target'), materialize(arrayConcat(arrayMap(x -> 'zzzz', range(256)), ['target']))); -- { serverError TOO_MANY_ARGUMENTS_FOR_FUNCTION }
