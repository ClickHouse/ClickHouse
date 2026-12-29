-- `minmax` on a `Dynamic` column is built per type, so it gives no bounds of the column for part pruning.

-- An explicit `minmax` logs a deprecation warning.
SET send_logs_level = 'error';
SET materialize_statistics_on_insert = 1;

DROP TABLE IF EXISTS t_dynamic_minmax_implicit;
DROP TABLE IF EXISTS t_dynamic_minmax_explicit;
DROP TABLE IF EXISTS t_dynamic_basic_minmax;

CREATE TABLE t_dynamic_minmax_implicit (d Dynamic) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = 'minmax';
CREATE TABLE t_dynamic_minmax_explicit (d Dynamic STATISTICS(minmax)) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = '';
CREATE TABLE t_dynamic_basic_minmax (d Dynamic STATISTICS(basic, minmax)) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = '';

INSERT INTO t_dynamic_minmax_implicit VALUES (NULL), (5);
INSERT INTO t_dynamic_minmax_explicit VALUES (NULL), (5);
INSERT INTO t_dynamic_basic_minmax VALUES (NULL), (5);

SELECT 'implicit minmax';
SELECT count() FROM t_dynamic_minmax_implicit WHERE d IS NULL SETTINGS use_statistics_for_part_pruning = 1;
SELECT count() FROM t_dynamic_minmax_implicit WHERE d IS NULL SETTINGS use_statistics_for_part_pruning = 0;
SELECT count() FROM t_dynamic_minmax_implicit WHERE d IS NOT NULL SETTINGS use_statistics_for_part_pruning = 1;
SELECT count() FROM t_dynamic_minmax_implicit WHERE d IS NOT NULL SETTINGS use_statistics_for_part_pruning = 0;

SELECT 'explicit minmax';
SELECT count() FROM t_dynamic_minmax_explicit WHERE d IS NULL SETTINGS use_statistics_for_part_pruning = 1;
SELECT count() FROM t_dynamic_minmax_explicit WHERE d IS NULL SETTINGS use_statistics_for_part_pruning = 0;
SELECT count() FROM t_dynamic_minmax_explicit WHERE d IS NOT NULL SETTINGS use_statistics_for_part_pruning = 1;
SELECT count() FROM t_dynamic_minmax_explicit WHERE d IS NOT NULL SETTINGS use_statistics_for_part_pruning = 0;

SELECT 'explicit basic, minmax';
SELECT count() FROM t_dynamic_basic_minmax WHERE d IS NULL SETTINGS use_statistics_for_part_pruning = 1;
SELECT count() FROM t_dynamic_basic_minmax WHERE d IS NULL SETTINGS use_statistics_for_part_pruning = 0;
SELECT count() FROM t_dynamic_basic_minmax WHERE d IS NOT NULL SETTINGS use_statistics_for_part_pruning = 1;
SELECT count() FROM t_dynamic_basic_minmax WHERE d IS NOT NULL SETTINGS use_statistics_for_part_pruning = 0;

DROP TABLE t_dynamic_minmax_implicit;
DROP TABLE t_dynamic_minmax_explicit;
DROP TABLE t_dynamic_basic_minmax;
