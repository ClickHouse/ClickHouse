-- nested with names of two dimensions gives an array of tuples after ARRAY JOIN: the pass has nothing to prune

SELECT x FROM numbers(1) ARRAY JOIN nested([['a', 'b']], [[number]], [[number + 1]]) AS x;
SELECT x FROM (SELECT x FROM numbers(1) ARRAY JOIN nested([['a', 'b']], [[number]], [[number + 1]]) AS x);
SELECT x.a FROM numbers(1) ARRAY JOIN nested([['a', 'b']], [[number]], [[number + 1]]) AS x;
