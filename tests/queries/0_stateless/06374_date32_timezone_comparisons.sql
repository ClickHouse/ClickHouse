SET session_timezone = 'UTC';
SET optimize_and_compare_chain = 1;
SET optimize_redundant_comparisons = 1;
SET optimize_min_equality_disjunction_chain_length = 2;
SET optimize_min_inequality_conjunction_chain_length = 2;

-- UTC midnight lies strictly between two successive Tokyo midnights.
SELECT d FROM values('d Date32', ('2020-01-01'))
WHERE d > toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo') AND d < toDateTime('2020-01-02 00:00:00', 'Asia/Tokyo');

SELECT d FROM values('d Date32', ('2020-01-01'))
WHERE d > toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo') AND d <= toDate32('2020-01-01');

-- Rewriting the comparisons as IN or NOT IN would use the Tokyo dates.
SELECT count() FROM values('d Date32', ('2020-01-01'), ('2020-01-02'))
WHERE d = toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo') OR d = toDateTime('2020-01-02 00:00:00', 'Asia/Tokyo');

SELECT count() FROM values('d Date32', ('2020-01-01'), ('2020-01-02'))
WHERE d != toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo') AND d != toDateTime('2020-01-02 00:00:00', 'Asia/Tokyo');

-- When the zones agree the equality still matches.
SELECT count() FROM values('d Date32', ('2020-01-01'))
WHERE d = toDateTime('2020-01-01 00:00:00', 'UTC') AND d <= toDate32('2020-01-01');

-- Reverse the types, with a Date32 constant and a DateTime column.
SET session_timezone = 'Asia/Tokyo';
SELECT count() FROM values('dt DateTime(\'UTC\')', ('2020-01-01 00:00:00'))
WHERE dt > toDate32('2020-01-01') AND dt < toDateTime('2020-01-01 00:00:01', 'UTC');
