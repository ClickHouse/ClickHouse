-- Run in a dedicated disposable database. One immutable manifest per candidate.
CREATE TABLE agent_gate_manifest (
    candidate String,
    case_id String
) ENGINE = MergeTree ORDER BY (candidate, case_id);

CREATE TABLE agent_gate_results (
    candidate String,
    case_id String,
    variant Enum8('baseline' = 1, 'candidate' = 2),
    passed UInt8,
    CONSTRAINT binary_pass CHECK passed IN (0, 1)
) ENGINE = MergeTree ORDER BY (candidate, case_id, variant);

-- Compare only declared cases and reject missing, duplicate and unexpected rows.
CREATE VIEW agent_gate_case_status AS
SELECT candidate, case_id,
    sum(expected) AS expected_rows,
    sum(baseline_rows) AS baseline_rows,
    sum(candidate_rows) AS candidate_rows,
    sum(baseline_pass) AS baseline_pass,
    sum(candidate_pass) AS candidate_pass
FROM (
    SELECT candidate, case_id, toUInt64(1) AS expected,
        toUInt64(0) AS baseline_rows, toUInt64(0) AS candidate_rows,
        toUInt64(0) AS baseline_pass, toUInt64(0) AS candidate_pass
    FROM agent_gate_manifest
    UNION ALL
    SELECT candidate, case_id, toUInt64(0),
        countIf(variant = 'baseline'), countIf(variant = 'candidate'),
        countIf(variant = 'baseline' AND passed = 1),
        countIf(variant = 'candidate' AND passed = 1)
    FROM agent_gate_results GROUP BY candidate, case_id
) GROUP BY candidate, case_id;

CREATE VIEW agent_gate_decision AS
SELECT candidate, count() AS cases,
    countIf(expected_rows != 1 OR baseline_rows != 1 OR candidate_rows != 1) AS invalid_cases,
    countIf(baseline_pass = 1 AND candidate_pass = 0) AS regressions,
    countIf(candidate_pass = 1) AS candidate_passes,
    (invalid_cases = 0 AND regressions = 0 AND candidate_passes = cases) AS eligible
FROM agent_gate_case_status GROUP BY candidate;
