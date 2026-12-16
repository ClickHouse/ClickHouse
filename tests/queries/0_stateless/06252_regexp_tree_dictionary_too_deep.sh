#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A regexp_tree dictionary that is deeper than the thread stack allows fails with TOO_DEEP_RECURSION instead of crashing.
# The stack size is fixed, because a larger stack fits the shorter chain.
# `.*` has no literal part, so the load does not build a vectorscan database of thousands of patterns.

(ulimit -s 8192 && ${CLICKHOUSE_LOCAL} --multiquery "
CREATE TABLE regexp_deep (id UInt64, parent_id UInt64, regexp String, keys Array(String), values Array(String)) ENGINE = Memory;
INSERT INTO regexp_deep SELECT number + 1, number, '.*', ['k'], [toString(number)] FROM numbers(100000);

CREATE DICTIONARY regexp_dict_deep (regexp String, k String DEFAULT '') PRIMARY KEY regexp
SOURCE(CLICKHOUSE(TABLE 'regexp_deep' DB currentDatabase())) LIFETIME(0) LAYOUT(REGEXP_TREE);

-- The walk over the tree while loading.
SYSTEM RELOAD DICTIONARY regexp_dict_deep; -- { serverError TOO_DEEP_RECURSION }

-- A shorter chain loads on the builds with the smallest frames; then the walk towards the root in dictGet is too deep.
CREATE TABLE regexp_chain (id UInt64, parent_id UInt64, regexp String, keys Array(String), values Array(String)) ENGINE = Memory;
INSERT INTO regexp_chain SELECT number + 1, number, '.*', ['k'], [toString(number)] FROM numbers(20000);

CREATE DICTIONARY regexp_dict_chain (regexp String, k String DEFAULT '') PRIMARY KEY regexp
SOURCE(CLICKHOUSE(TABLE 'regexp_chain' DB currentDatabase())) LIFETIME(0) LAYOUT(REGEXP_TREE);

SELECT dictGet('regexp_dict_chain', 'k', 'a'); -- { serverError TOO_DEEP_RECURSION }

CREATE TABLE regexp_short (id UInt64, parent_id UInt64, regexp String, keys Array(String), values Array(String)) ENGINE = Memory;
INSERT INTO regexp_short SELECT number + 1, number, '.*', ['k'], [toString(number)] FROM numbers(3);

CREATE DICTIONARY regexp_dict_short (regexp String, k String DEFAULT '') PRIMARY KEY regexp
SOURCE(CLICKHOUSE(TABLE 'regexp_short' DB currentDatabase())) LIFETIME(0) LAYOUT(REGEXP_TREE);

SELECT dictGet('regexp_dict_short', 'k', 'a'), dictGetOrDefault('regexp_dict_short', 'k', materialize('a'), toString(number)) FROM numbers(1);
")

# A YAML alias that points back to the enclosing list makes the tree of the YAMLRegExpTree source infinite.
yaml="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.yaml"
trap 'rm -f "${yaml}"' EXIT

cat > "${yaml}" <<'YAML'
&rules
- regexp: '.*'
  k: 'x'
  children: *rules
YAML

(ulimit -s 8192 && ${CLICKHOUSE_LOCAL} --multiquery "
CREATE DICTIONARY regexp_dict_yaml (regexp String, k String DEFAULT '') PRIMARY KEY regexp
SOURCE(YAMLRegExpTree(PATH '${yaml}')) LIFETIME(0) LAYOUT(REGEXP_TREE);

SYSTEM RELOAD DICTIONARY regexp_dict_yaml; -- { serverError TOO_DEEP_RECURSION }
SELECT 'OK';
")
