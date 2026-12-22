SET enable_parallel_replicas = 0;
DROP TABLE IF EXISTS inline_map_evaluation;
CREATE TABLE inline_map_evaluation
(
    service String,
    checked String ALIAS toString(throwIf(service = 'api')),
    checked_map ALIAS map('checked', checked)
) ENGINE = Memory;
INSERT INTO inline_map_evaluation VALUES ('api');

SET optimize_map_alias_pushdown = 1;
SELECT map('s', service, 't', checked)['s'] FROM inline_map_evaluation; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT mapUpdate(checked_map, map('s', service))['s'] FROM inline_map_evaluation; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
DROP TABLE inline_map_evaluation;
