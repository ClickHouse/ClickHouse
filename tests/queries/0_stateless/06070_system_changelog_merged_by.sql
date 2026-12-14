-- An entry of a pull request written by an AI agent says who merged it:
-- "[#N](...) ([Groene AI](...), merged by [Name](...), [Name](...))", and system.changelog has these people in `merged_by`.
-- The table is generated from the CHANGELOG.md committed into the repository,
-- so the test asserts invariants of the data rather than its contents.

SELECT count() > 0 FROM system.changelog WHERE notEmpty(merged_by);

-- A list of several people is split into the names.
SELECT count() > 0 FROM system.changelog WHERE length(merged_by) > 1;
SELECT countIf(arrayExists(name -> name = '' OR name LIKE '%](%' OR name LIKE '%github.com%' OR name LIKE '%merged by%', merged_by)) FROM system.changelog;

-- The citation is taken out of the description as a whole, and the people who merged are not counted as authors of an agent's pull request.
SELECT countIf(match(description, 'merged by \\[[^\\]]*\\]\\(https://github\\.com/')) FROM system.changelog;
SELECT countIf(notEmpty(merged_by) AND (empty(authors) OR empty(pull_requests))) FROM system.changelog;
SELECT count() > 0 FROM system.changelog WHERE notEmpty(merged_by) AND length(pull_requests) = 1 AND length(authors) = 1 AND NOT has(merged_by, authors[1]);

-- Neither an agent nor a robot is named.
SELECT countIf(hasAny(merged_by, ['Groene AI', 'ClickGap AI Bot', 'robot-clickhouse'])) FROM system.changelog;

SELECT name, type FROM system.columns WHERE database = 'system' AND table = 'changelog' AND name = 'merged_by';
