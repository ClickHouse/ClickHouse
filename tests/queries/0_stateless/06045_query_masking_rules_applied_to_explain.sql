-- The `query_masking_rules` of the test config hide `TOPSECRET.TOPSECRET`, in the output of `EXPLAIN` too.
SELECT countIf(explain LIKE '%TOPSECRET%'), countIf(explain LIKE '%[hidden]%') > 0 FROM (EXPLAIN PLAN actions = 1 SELECT 'TOPSECRET.TOPSECRET');
SELECT countIf(explain LIKE '%TOPSECRET%'), countIf(explain LIKE '%[hidden]%') > 0 FROM (EXPLAIN SYNTAX SELECT 'TOPSECRET.TOPSECRET');
