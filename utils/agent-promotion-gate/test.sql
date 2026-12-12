INSERT INTO agent_gate_manifest VALUES ('good','a'),('good','b'),('regression','a'),('missing','a'),('duplicate','a'),('unexpected','a');
INSERT INTO agent_gate_results VALUES
('good','a','baseline',1),('good','a','candidate',1),
('good','b','baseline',0),('good','b','candidate',1),
('regression','a','baseline',1),('regression','a','candidate',0),
('missing','a','baseline',1),
('duplicate','a','baseline',1),('duplicate','a','candidate',1),('duplicate','a','candidate',1),
('unexpected','a','baseline',1),('unexpected','a','candidate',1),
('unexpected','extra','baseline',1),('unexpected','extra','candidate',1),
('no_manifest','a','baseline',1),('no_manifest','a','candidate',1);
SELECT throwIf(count() != 6, 'missing decision rows') FROM agent_gate_decision;
SELECT throwIf(countIf(eligible) != 1 OR countIf(eligible AND candidate = 'good') != 1, 'invalid promotion') FROM agent_gate_decision;
SELECT throwIf(countIf(candidate = 'regression' AND regressions = 1) != 1, 'regression not detected') FROM agent_gate_decision;
SELECT throwIf(countIf(candidate IN ('missing','duplicate','unexpected','no_manifest') AND invalid_cases = 1) != 4, 'coverage errors not detected') FROM agent_gate_decision;
