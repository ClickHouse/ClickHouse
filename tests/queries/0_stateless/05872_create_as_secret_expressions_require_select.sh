#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the fast test does not build the encryption functions

# An expression copied from the source can hold credentials, which `SHOW CREATE TABLE` masks, so copying it needs `SELECT` on the source.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user=$CLICKHOUSE_DATABASE

$CLICKHOUSE_CLIENT <<EOF
DROP USER IF EXISTS $user;
CREATE USER $user;
GRANT CREATE TABLE, SHOW COLUMNS ON * TO $user;
GRANT TABLE ENGINE ON MergeTree TO $user;

CREATE TABLE default_src (s String, e String DEFAULT encrypt('aes-128-ecb', s, '0123456789abcdef')) ENGINE = MergeTree ORDER BY s;
CREATE TABLE materialized_src (s String, e String MATERIALIZED encrypt('aes-128-ecb', s, '0123456789abcdef')) ENGINE = MergeTree ORDER BY s;
CREATE TABLE alias_src (s String, e String ALIAS encrypt('aes-128-ecb', s, '0123456789abcdef')) ENGINE = MergeTree ORDER BY s;
CREATE TABLE ttl_src (s String, d DateTime, e String TTL d + toIntervalSecond(length(encrypt('aes-128-ecb', s, '0123456789abcdef')))) ENGINE = MergeTree ORDER BY s;
CREATE TABLE index_src (s String, INDEX i encrypt('aes-128-ecb', s, '0123456789abcdef') TYPE minmax) ENGINE = MergeTree ORDER BY s;
CREATE TABLE projection_src (s String, PROJECTION p (SELECT s, any(encrypt('aes-128-ecb', s, '0123456789abcdef')) GROUP BY s)) ENGINE = MergeTree ORDER BY s;
CREATE TABLE constraint_src (s String, CONSTRAINT c CHECK encrypt('aes-128-ecb', s, '0123456789abcdef') != '') ENGINE = MergeTree ORDER BY s;
CREATE TABLE order_by_src (s String) ENGINE = MergeTree ORDER BY encrypt('aes-128-ecb', s, '0123456789abcdef');
CREATE TABLE partition_by_src (s String) ENGINE = MergeTree PARTITION BY encrypt('aes-128-ecb', s, '0123456789abcdef') ORDER BY s;
CREATE TABLE aliased_src (s String, e String DEFAULT encrypt('aes-128-ecb', s, '0123456789abcdef')) ENGINE = MergeTree ORDER BY s;
CREATE TABLE alias_engine_src ENGINE = Alias('aliased_src');

EXECUTE AS $user CREATE TABLE default_copy AS default_src; -- { serverError ACCESS_DENIED }
EXECUTE AS $user CREATE TABLE materialized_copy AS materialized_src; -- { serverError ACCESS_DENIED }
EXECUTE AS $user CREATE TABLE alias_copy AS alias_src; -- { serverError ACCESS_DENIED }
EXECUTE AS $user CREATE TABLE ttl_copy AS ttl_src; -- { serverError ACCESS_DENIED }
EXECUTE AS $user CREATE TABLE index_copy AS index_src; -- { serverError ACCESS_DENIED }
EXECUTE AS $user CREATE TABLE projection_copy AS projection_src; -- { serverError ACCESS_DENIED }
EXECUTE AS $user CREATE TABLE constraint_copy AS constraint_src; -- { serverError ACCESS_DENIED }
-- an explicit engine inherits no storage definition, but the keys are still copied
EXECUTE AS $user CREATE TABLE order_by_copy AS order_by_src ENGINE = MergeTree; -- { serverError ACCESS_DENIED }
EXECUTE AS $user CREATE TABLE partition_by_copy AS partition_by_src ENGINE = MergeTree; -- { serverError ACCESS_DENIED }
-- an \`Alias\` gives the metadata of its target, so the copy needs \`SELECT\` on the target
GRANT SELECT ON alias_engine_src TO $user;
EXECUTE AS $user CREATE TABLE alias_engine_copy AS alias_engine_src ENGINE = MergeTree; -- { serverError ACCESS_DENIED }

GRANT SELECT ON * TO $user;
EXECUTE AS $user CREATE TABLE default_copy AS default_src;
EXECUTE AS $user CREATE TABLE materialized_copy AS materialized_src;
EXECUTE AS $user CREATE TABLE alias_copy AS alias_src;
EXECUTE AS $user CREATE TABLE ttl_copy AS ttl_src;
EXECUTE AS $user CREATE TABLE index_copy AS index_src;
EXECUTE AS $user CREATE TABLE projection_copy AS projection_src;
EXECUTE AS $user CREATE TABLE constraint_copy AS constraint_src;
EXECUTE AS $user CREATE TABLE order_by_copy AS order_by_src ENGINE = MergeTree;
EXECUTE AS $user CREATE TABLE partition_by_copy AS partition_by_src ENGINE = MergeTree;
EXECUTE AS $user CREATE TABLE alias_engine_copy AS alias_engine_src ENGINE = MergeTree;

DROP USER $user;
EOF
