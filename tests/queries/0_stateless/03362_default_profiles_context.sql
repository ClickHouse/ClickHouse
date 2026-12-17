CREATE TEMPORARY TABLE t0 (c0 Int TTL defaultProfiles()) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_TTL_EXPRESSION }
CREATE TEMPORARY TABLE t0 (c0 Int TTL defaultRoles()) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_TTL_EXPRESSION }
