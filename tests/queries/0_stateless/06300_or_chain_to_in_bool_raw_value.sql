-- A `Bool` holding a byte other than 0 or 1 must not change the result when a comparison chain is rewritten to `IN` or `NOT IN`.

SET enable_analyzer = 1;

SET optimize_min_equality_disjunction_chain_length = 3, optimize_min_inequality_conjunction_chain_length = 3;

WITH materialize(reinterpret(unhex('02'), 'Bool')) AS b SELECT b = 2 OR b = 3 OR b = 4, b != 2 AND b != 3 AND b != 4;
WITH materialize(reinterpret(unhex('02'), 'Bool')) AS b SELECT b = 1 OR b = 0 OR b = 5, b != 1 AND b != 0 AND b != 5;
WITH materialize(toNullable(reinterpret(unhex('02'), 'Bool'))) AS b SELECT b = 2 OR b = 3 OR b = 4, b != 1 AND b != 0 AND b != 5;
WITH materialize(toLowCardinality(reinterpret(unhex('02'), 'Bool'))) AS b SELECT b = 2 OR b = 3 OR b = 4, b != 2 AND b != 3 AND b != 4;
WITH materialize(true) AS b SELECT b = 1 OR b = 2 OR b = 3, b != 1 AND b != 2 AND b != 3;

SET optimize_min_equality_disjunction_chain_length = 100, optimize_min_inequality_conjunction_chain_length = 100;

WITH materialize(reinterpret(unhex('02'), 'Bool')) AS b SELECT b = 2 OR b = 3 OR b = 4, b != 2 AND b != 3 AND b != 4;
WITH materialize(reinterpret(unhex('02'), 'Bool')) AS b SELECT b = 1 OR b = 0 OR b = 5, b != 1 AND b != 0 AND b != 5;
WITH materialize(toNullable(reinterpret(unhex('02'), 'Bool'))) AS b SELECT b = 2 OR b = 3 OR b = 4, b != 1 AND b != 0 AND b != 5;
WITH materialize(true) AS b SELECT b = 1 OR b = 2 OR b = 3, b != 1 AND b != 2 AND b != 3;
