EXPLAIN QUERY TREE SELECT tuple(sumIf(toInt64(1), 1)) FROM numbers(100) settings optimize_rewrite_sum_if_to_count_if=1;
EXPLAIN QUERY TREE SELECT tuple(sumIf(toInt64(1), number % 2 = 0)) FROM numbers(100) settings optimize_rewrite_sum_if_to_count_if=1;
