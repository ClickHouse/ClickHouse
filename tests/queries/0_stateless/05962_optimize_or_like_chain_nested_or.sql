-- Tags: no-fasttest, use-vectorscan
-- no-fasttest: the `multiMatchAny` row needs Vectorscan
-- Random settings limits: optimize_or_like_chain=(1, None)

-- A nested `OR` of `LIKE`s is rewritten like the same flat chain: https://github.com/ClickHouse/ClickHouse/issues/135262

SET optimize_or_like_chain_min_substrings = 4;

DROP TABLE IF EXISTS t_or_like_nested;
CREATE TABLE t_or_like_nested (s String, t String, n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_or_like_nested SELECT toString(number), toString(number * 7), number FROM numbers(100);

SELECT 'balanced';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE ((s LIKE '%1%') OR (s LIKE '%2%')) OR ((s LIKE '%3%') OR (s LIKE '%4%'))) WHERE explain ILIKE '%function_name: multiSearchAny,%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE ((s LIKE '%1%') OR (s LIKE '%2%')) OR ((s LIKE '%3%') OR (s LIKE '%4%'))) WHERE explain ILIKE '%function_name: indexHint,%';

SELECT 'function form';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE or(or(like(s, '%1%'), like(s, '%2%')), or(like(s, '%3%'), like(s, '%4%')))) WHERE explain ILIKE '%function_name: multiSearchAny,%';

SELECT 'left-deep';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE (((s LIKE '%1%' OR s LIKE '%2%') OR s LIKE '%3%') OR s LIKE '%4%')) WHERE explain ILIKE '%function_name: multiSearchAny,%';

SELECT 'ilike';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE ((s ILIKE '%1%') OR (s ILIKE '%2%')) OR ((s ILIKE '%3%') OR (s ILIKE '%4%'))) WHERE explain ILIKE '%function_name: multiSearchAnyCaseInsensitiveUTF8,%';

SELECT 'two columns';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE (s LIKE '%1%' OR t LIKE '%1%') OR (s LIKE '%2%' OR t LIKE '%2%') OR (s LIKE '%3%' OR t LIKE '%3%') OR (s LIKE '%4%' OR t LIKE '%4%')) WHERE explain ILIKE '%function_name: multiSearchAny,%';

SELECT 'mixed';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE (s LIKE '%1%' OR s LIKE '%2%' OR s LIKE '%3%' OR s LIKE '%4%') OR n = 0) WHERE explain ILIKE '%function_name: indexHint,%';

SELECT 'results';
SELECT count() FROM t_or_like_nested WHERE ((s LIKE '%1%') OR (s LIKE '%2%')) OR ((s LIKE '%3%') OR (s LIKE '%4%'));
SELECT count() FROM t_or_like_nested WHERE ((s LIKE '%1%') OR (s LIKE '%2%')) OR ((s LIKE '%3%') OR (s LIKE '%4%')) SETTINGS optimize_or_like_chain = 0;
SELECT count() FROM t_or_like_nested WHERE (s LIKE '%1%' OR t LIKE '%1%') OR (s LIKE '%2%' OR t LIKE '%2%') OR (s LIKE '%3%' OR t LIKE '%3%') OR (s LIKE '%4%' OR t LIKE '%4%');
SELECT count() FROM t_or_like_nested WHERE (s LIKE '%1%' OR t LIKE '%1%') OR (s LIKE '%2%' OR t LIKE '%2%') OR (s LIKE '%3%' OR t LIKE '%3%') OR (s LIKE '%4%' OR t LIKE '%4%') SETTINGS optimize_or_like_chain = 0;

SELECT 'group by keys';
SELECT ((s LIKE '%1%') OR (s LIKE '%2%')) OR ((s LIKE '%3%') OR (s LIKE '%4%')) AS e, count() FROM t_or_like_nested GROUP BY (s LIKE '%1%') OR (s LIKE '%2%'), (s LIKE '%3%') OR (s LIKE '%4%') ORDER BY ALL;
SELECT ((s LIKE '%1%') OR (s LIKE '%2%')) OR ((s LIKE '%3%') OR (s LIKE '%4%')) AS e, count() FROM t_or_like_nested GROUP BY s LIKE '%1%', s LIKE '%2%', s LIKE '%3%', s LIKE '%4%' ORDER BY ALL;
SELECT ((s LIKE '%1%') OR (s LIKE '%2%')) OR ((s LIKE '%3%') OR (s LIKE '%4%')) AS e, count() FROM t_or_like_nested GROUP BY ROLLUP((s LIKE '%1%') OR (s LIKE '%2%'), (s LIKE '%3%') OR (s LIKE '%4%')) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT ((s LIKE '%1%') OR (s LIKE '%2%')) OR ((s LIKE '%3%') OR (s LIKE '%4%')) AS e FROM t_or_like_nested GROUP BY s) WHERE explain ILIKE '%function_name: multiSearchAny,%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE ((s LIKE '%1%') OR (s LIKE '%2%')) OR ((s LIKE '%3%') OR (s LIKE '%4%')) GROUP BY s LIKE '%1%') WHERE explain ILIKE '%function_name: multiSearchAny,%';

SELECT 'result type';
SELECT n, (toNullable(n) = 1 OR CAST(n % 2, 'Bool')) OR ((s LIKE '%1%' OR s LIKE '%2%') OR (s LIKE '%3%' OR s LIKE '%4%')) FROM t_or_like_nested WHERE n < 6 ORDER BY n;
SELECT n, (toNullable(n) = 1 OR CAST(n % 2, 'Bool')) OR ((s LIKE '%1%' OR s LIKE '%2%') OR (s LIKE '%3%' OR s LIKE '%4%')) FROM t_or_like_nested WHERE n < 6 ORDER BY n SETTINGS optimize_or_like_chain = 0;

SELECT 'may throw';
SELECT (s LIKE '%no%' OR t LIKE '%yes%') OR (s LIKE concat('bad', char(92)) OR t LIKE '%2%') OR (t LIKE '%3%' OR t LIKE '%4%') FROM (SELECT materialize('ok') AS s, materialize('yes') AS t) SETTINGS short_circuit_function_evaluation = 'force_enable';
SELECT (s LIKE '%no%' OR t LIKE '%yes%') OR (match(s, '(') OR t LIKE '%2%') OR (t LIKE '%3%' OR t LIKE '%4%') FROM (SELECT materialize('ok') AS s, materialize('yes') AS t) SETTINGS short_circuit_function_evaluation = 'force_enable';
SELECT (s LIKE '%no%' OR t LIKE '%t%') OR (s LIKE '%yes%' OR s LIKE '%b%' OR s LIKE '%c%') FROM (SELECT materialize('yes') AS s, toString(intDiv(1, number)) AS t FROM numbers(1)) SETTINGS short_circuit_function_evaluation = 'force_enable', short_circuit_function_evaluation_reorder_arguments = 0; -- { serverError ILLEGAL_DIVISION }

SELECT 'more than 255 substrings';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE
    (s LIKE '%000%' OR s LIKE '%001%' OR s LIKE '%002%' OR s LIKE '%003%' OR s LIKE '%004%' OR s LIKE '%005%' OR s LIKE '%006%' OR s LIKE '%007%' OR s LIKE '%008%' OR s LIKE '%009%' OR s LIKE '%010%' OR s LIKE '%011%' OR s LIKE '%012%' OR s LIKE '%013%' OR s LIKE '%014%' OR s LIKE '%015%'
    OR s LIKE '%016%' OR s LIKE '%017%' OR s LIKE '%018%' OR s LIKE '%019%' OR s LIKE '%020%' OR s LIKE '%021%' OR s LIKE '%022%' OR s LIKE '%023%' OR s LIKE '%024%' OR s LIKE '%025%' OR s LIKE '%026%' OR s LIKE '%027%' OR s LIKE '%028%' OR s LIKE '%029%' OR s LIKE '%030%' OR s LIKE '%031%'
    OR s LIKE '%032%' OR s LIKE '%033%' OR s LIKE '%034%' OR s LIKE '%035%' OR s LIKE '%036%' OR s LIKE '%037%' OR s LIKE '%038%' OR s LIKE '%039%' OR s LIKE '%040%' OR s LIKE '%041%' OR s LIKE '%042%' OR s LIKE '%043%' OR s LIKE '%044%' OR s LIKE '%045%' OR s LIKE '%046%' OR s LIKE '%047%'
    OR s LIKE '%048%' OR s LIKE '%049%' OR s LIKE '%050%' OR s LIKE '%051%' OR s LIKE '%052%' OR s LIKE '%053%' OR s LIKE '%054%' OR s LIKE '%055%' OR s LIKE '%056%' OR s LIKE '%057%' OR s LIKE '%058%' OR s LIKE '%059%' OR s LIKE '%060%' OR s LIKE '%061%' OR s LIKE '%062%' OR s LIKE '%063%'
    OR s LIKE '%064%' OR s LIKE '%065%' OR s LIKE '%066%' OR s LIKE '%067%' OR s LIKE '%068%' OR s LIKE '%069%' OR s LIKE '%070%' OR s LIKE '%071%' OR s LIKE '%072%' OR s LIKE '%073%' OR s LIKE '%074%' OR s LIKE '%075%' OR s LIKE '%076%' OR s LIKE '%077%' OR s LIKE '%078%' OR s LIKE '%079%'
    OR s LIKE '%080%' OR s LIKE '%081%' OR s LIKE '%082%' OR s LIKE '%083%' OR s LIKE '%084%' OR s LIKE '%085%' OR s LIKE '%086%' OR s LIKE '%087%' OR s LIKE '%088%' OR s LIKE '%089%' OR s LIKE '%090%' OR s LIKE '%091%' OR s LIKE '%092%' OR s LIKE '%093%' OR s LIKE '%094%' OR s LIKE '%095%'
    OR s LIKE '%096%' OR s LIKE '%097%' OR s LIKE '%098%' OR s LIKE '%099%' OR s LIKE '%100%' OR s LIKE '%101%' OR s LIKE '%102%' OR s LIKE '%103%' OR s LIKE '%104%' OR s LIKE '%105%' OR s LIKE '%106%' OR s LIKE '%107%' OR s LIKE '%108%' OR s LIKE '%109%' OR s LIKE '%110%' OR s LIKE '%111%'
    OR s LIKE '%112%' OR s LIKE '%113%' OR s LIKE '%114%' OR s LIKE '%115%' OR s LIKE '%116%' OR s LIKE '%117%' OR s LIKE '%118%' OR s LIKE '%119%' OR s LIKE '%120%' OR s LIKE '%121%' OR s LIKE '%122%' OR s LIKE '%123%' OR s LIKE '%124%' OR s LIKE '%125%' OR s LIKE '%126%' OR s LIKE '%127%')
    OR (s LIKE '%128%' OR s LIKE '%129%' OR s LIKE '%130%' OR s LIKE '%131%' OR s LIKE '%132%' OR s LIKE '%133%' OR s LIKE '%134%' OR s LIKE '%135%' OR s LIKE '%136%' OR s LIKE '%137%' OR s LIKE '%138%' OR s LIKE '%139%' OR s LIKE '%140%' OR s LIKE '%141%' OR s LIKE '%142%' OR s LIKE '%143%'
    OR s LIKE '%144%' OR s LIKE '%145%' OR s LIKE '%146%' OR s LIKE '%147%' OR s LIKE '%148%' OR s LIKE '%149%' OR s LIKE '%150%' OR s LIKE '%151%' OR s LIKE '%152%' OR s LIKE '%153%' OR s LIKE '%154%' OR s LIKE '%155%' OR s LIKE '%156%' OR s LIKE '%157%' OR s LIKE '%158%' OR s LIKE '%159%'
    OR s LIKE '%160%' OR s LIKE '%161%' OR s LIKE '%162%' OR s LIKE '%163%' OR s LIKE '%164%' OR s LIKE '%165%' OR s LIKE '%166%' OR s LIKE '%167%' OR s LIKE '%168%' OR s LIKE '%169%' OR s LIKE '%170%' OR s LIKE '%171%' OR s LIKE '%172%' OR s LIKE '%173%' OR s LIKE '%174%' OR s LIKE '%175%'
    OR s LIKE '%176%' OR s LIKE '%177%' OR s LIKE '%178%' OR s LIKE '%179%' OR s LIKE '%180%' OR s LIKE '%181%' OR s LIKE '%182%' OR s LIKE '%183%' OR s LIKE '%184%' OR s LIKE '%185%' OR s LIKE '%186%' OR s LIKE '%187%' OR s LIKE '%188%' OR s LIKE '%189%' OR s LIKE '%190%' OR s LIKE '%191%'
    OR s LIKE '%192%' OR s LIKE '%193%' OR s LIKE '%194%' OR s LIKE '%195%' OR s LIKE '%196%' OR s LIKE '%197%' OR s LIKE '%198%' OR s LIKE '%199%' OR s LIKE '%200%' OR s LIKE '%201%' OR s LIKE '%202%' OR s LIKE '%203%' OR s LIKE '%204%' OR s LIKE '%205%' OR s LIKE '%206%' OR s LIKE '%207%'
    OR s LIKE '%208%' OR s LIKE '%209%' OR s LIKE '%210%' OR s LIKE '%211%' OR s LIKE '%212%' OR s LIKE '%213%' OR s LIKE '%214%' OR s LIKE '%215%' OR s LIKE '%216%' OR s LIKE '%217%' OR s LIKE '%218%' OR s LIKE '%219%' OR s LIKE '%220%' OR s LIKE '%221%' OR s LIKE '%222%' OR s LIKE '%223%'
    OR s LIKE '%224%' OR s LIKE '%225%' OR s LIKE '%226%' OR s LIKE '%227%' OR s LIKE '%228%' OR s LIKE '%229%' OR s LIKE '%230%' OR s LIKE '%231%' OR s LIKE '%232%' OR s LIKE '%233%' OR s LIKE '%234%' OR s LIKE '%235%' OR s LIKE '%236%' OR s LIKE '%237%' OR s LIKE '%238%' OR s LIKE '%239%'
    OR s LIKE '%240%' OR s LIKE '%241%' OR s LIKE '%242%' OR s LIKE '%243%' OR s LIKE '%244%' OR s LIKE '%245%' OR s LIKE '%246%' OR s LIKE '%247%' OR s LIKE '%248%' OR s LIKE '%249%' OR s LIKE '%250%' OR s LIKE '%251%' OR s LIKE '%252%' OR s LIKE '%253%' OR s LIKE '%254%' OR s LIKE '%255%')
    SETTINGS allow_hyperscan = 0) WHERE explain ILIKE '%function_name: multiSearchAny,%';

SELECT 'rewritten by itself';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE (s LIKE '%1%' OR s LIKE '%2%' OR s LIKE '%3%' OR s LIKE '%4%') OR (s ILIKE '%5%' OR s ILIKE '%6%' OR s ILIKE '%7%' OR s ILIKE '%8%') SETTINGS allow_hyperscan = 0) WHERE explain ILIKE '%function_name: multiSearchAny%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE (s LIKE '%1%' OR s LIKE '%2%' OR s LIKE '%3%' OR s LIKE '%4%') OR (s LIKE '5%' OR s LIKE '6%' OR s LIKE '7%' OR s LIKE '8%') SETTINGS allow_hyperscan = 1, max_hyperscan_regexp_length = 0, max_hyperscan_regexp_total_length = 0, optimize_or_like_chain_min_patterns = 4) WHERE explain ILIKE '%function_name: multi%';
SELECT count() FROM t_or_like_nested WHERE (s LIKE '%1%' OR s LIKE '%2%' OR s LIKE '%3%' OR s LIKE '%4%') OR (s LIKE '5%' OR s LIKE '6%' OR s LIKE '7%' OR s LIKE '8%') SETTINGS allow_hyperscan = 1, max_hyperscan_regexp_length = 0, max_hyperscan_regexp_total_length = 0, optimize_or_like_chain_min_patterns = 4;
SELECT count() FROM t_or_like_nested WHERE (s LIKE '%1%' OR s LIKE '%2%' OR s LIKE '%3%' OR s LIKE '%4%') OR (s LIKE '5%' OR s LIKE '6%' OR s LIKE '7%' OR s LIKE '8%') SETTINGS optimize_or_like_chain = 0;

SELECT 'own arguments';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE (s LIKE '%1%' OR s ILIKE '%9%') OR s LIKE '%2%' OR s LIKE '%3%' OR s LIKE '%4%' OR s LIKE '%5%' SETTINGS allow_hyperscan = 0) WHERE explain ILIKE '%function_name: multiSearchAny,%';

SELECT 'repeated branch';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE ((s LIKE '%1%') OR (s LIKE '%1%')) OR ((s LIKE '%1%') OR (s LIKE '%1%'))) WHERE explain ILIKE '%function_name: multiSearchAny,%';

SELECT 'empty needle';
SELECT (s LIKE '%%' OR s LIKE '%a%') OR (s LIKE '%b%' OR s LIKE '%c%'), (s ILIKE '%%' OR s ILIKE '%a%') OR (s ILIKE '%b%' OR s ILIKE '%c%') FROM (SELECT materialize('') AS s);

SELECT 'multiMatchAny';
SET allow_hyperscan = 1, max_hyperscan_regexp_length = 0, max_hyperscan_regexp_total_length = 0, optimize_or_like_chain_min_patterns = 4;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_or_like_nested WHERE ((s LIKE '1%0%') OR (s LIKE '2%0%')) OR ((s LIKE '3%0%') OR (s LIKE '4%0%'))) WHERE explain ILIKE '%function_name: multiMatchAny,%';
SELECT count() FROM t_or_like_nested WHERE ((s LIKE '1%0%') OR (s LIKE '2%0%')) OR ((s LIKE '3%0%') OR (s LIKE '4%0%'));
SELECT count() FROM t_or_like_nested WHERE ((s LIKE '1%0%') OR (s LIKE '2%0%')) OR ((s LIKE '3%0%') OR (s LIKE '4%0%')) SETTINGS optimize_or_like_chain = 0;

SELECT 'Kelvin sign';
SELECT (s ILIKE 'Key%' OR s ILIKE 'foo%') OR (s ILIKE 'bar%' OR s ILIKE 'baz%') FROM (SELECT materialize(concat(char(226, 132, 170), 'ey')) AS s);

SELECT 'long pattern';
SELECT (s LIKE concat(repeat('b', 16000), '%') OR s LIKE 'c%') OR (s LIKE 'd%' OR s LIKE 'e%') FROM (SELECT materialize('a') AS s);

DROP TABLE t_or_like_nested;
