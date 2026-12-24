#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The order of the attributes of a rule and the ids of the rules of several nested lists come from a hash table
# of the keys of a rule. They must stay as they were with `yaml-cpp`. So must the values of a repeated key, which
# `yaml-cpp` assigned to the node of the previous value, so its aliases read the new value.

dir="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "${dir}"

cat > "${dir}/rules.yaml" <<'YAML'
- regexp: 'top'
  z: Z
  a: A
  unknown: ignored
  m: M
  b: B
  first:
    - regexp: 'f1'
      a: F1
    - regexp: 'f2'
      b: F2
      inner:
        - regexp: 'f2i'
          z: F2I
  second:
    - regexp: 's1'
      m: S1
  third:
    - regexp: 't1'
      z: T1
- regexp: 'other'
  b: OB
  a: OA
YAML

$CLICKHOUSE_CLIENT --query "
CREATE DICTIONARY rules_06416 (regexp String, a String, b String, m String, z String)
PRIMARY KEY regexp
SOURCE(YAMLRegExpTree(PATH '${dir}/rules.yaml'))
LAYOUT(regexp_tree)
LIFETIME(0)
SETTINGS(regexp_dict_allow_hyperscan = false);
SELECT id, parent_id, regexp, keys, values FROM dictionary(rules_06416) ORDER BY id;
SELECT dictGet('rules_06416', ('a', 'b', 'm', 'z'), 'top f2 f2i s1');
DROP DICTIONARY rules_06416;
"

cat > "${dir}/repeated.yaml" <<'YAML'
- regexp: 'a'
  x: &v old
  x: new
  y: *v
- regexp: 'b'
  x: *v
  y: &w first
  y: second
  z: *w
- regexp: 'c'
  sub:
    - regexp: 'c1'
      y: &u one
      sub:
        - regexp: 'c2'
          y: *u
          y: two
          y: *u
          y: three
  z: *u
YAML

$CLICKHOUSE_CLIENT --query "
CREATE DICTIONARY repeated_06416 (regexp String, x String, y String, z String)
PRIMARY KEY regexp
SOURCE(YAMLRegExpTree(PATH '${dir}/repeated.yaml'))
LAYOUT(regexp_tree)
LIFETIME(0)
SETTINGS(regexp_dict_allow_hyperscan = false);
SELECT id, parent_id, regexp, keys, values FROM dictionary(repeated_06416) ORDER BY id;
DROP DICTIONARY repeated_06416;
"

# A node that a repeated key assigned to another node reads as that node, and not as what was assigned to it later.
cat > "${dir}/rebind.yaml" <<'YAML'
- regexp: root
  stash: {a: &a unused, b: &b [{regexp: before}]}
  tmp: *a
  tmp: *b
  tmp: [{regexp: after}]
  nested: *a
YAML

$CLICKHOUSE_CLIENT --query "
CREATE DICTIONARY rebind_06416 (regexp String, tag String)
PRIMARY KEY regexp
SOURCE(YAMLRegExpTree(PATH '${dir}/rebind.yaml'))
LAYOUT(regexp_tree)
LIFETIME(0)
SETTINGS(regexp_dict_allow_hyperscan = false);
SELECT arraySort(groupArray(regexp)) FROM dictionary(rebind_06416);
DROP DICTIONARY rebind_06416;
"

# Repeated keys that make every level read two copies of the level below expand exponentially, which is refused.
python3 -c "
n = 30
print('- regexp: root')
print('  anchors: {p0: &p0 [{regexp: leaf}], ' + ', '.join(f'p{i}: &p{i} x' for i in range(1, n + 1)) + '}')
for i in range(1, n + 1):
    print(f'  t{i}: *p{i}')
    print(f'  t{i}: [{{regexp: a{i}, s: *p{i - 1}}}, {{regexp: b{i}, s: *p{i - 1}}}]')
print(f'  nested: *p{n}')" > "${dir}/exponential.yaml"

$CLICKHOUSE_CLIENT --query "
CREATE DICTIONARY exponential_06416 (regexp String, tag String)
PRIMARY KEY regexp
SOURCE(YAMLRegExpTree(PATH '${dir}/exponential.yaml'))
LAYOUT(regexp_tree)
LIFETIME(0)
SETTINGS(regexp_dict_allow_hyperscan = false);
"
$CLICKHOUSE_CLIENT --query "SELECT count() FROM dictionary(exponential_06416)" 2>&1 | grep -o -m1 'expand into more than'
$CLICKHOUSE_CLIENT --query "DROP DICTIONARY exponential_06416"

# A repeated key can make the aliases of a short regexp read a long one, and the bytes of the regexps count too.
python3 -c "
print('- regexp: &p a')
print(\"  regexp: 'a\" + '(?:)' * (1 << 18) + \"'\")
print('- regexp: *p\n' * 70)" > "${dir}/long_regexp.yaml"

$CLICKHOUSE_CLIENT --query "
CREATE DICTIONARY long_regexp_06416 (regexp String, tag String)
PRIMARY KEY regexp
SOURCE(YAMLRegExpTree(PATH '${dir}/long_regexp.yaml'))
LAYOUT(regexp_tree)
LIFETIME(0)
SETTINGS(regexp_dict_allow_hyperscan = false);
"
$CLICKHOUSE_CLIENT --query "SELECT count() FROM dictionary(long_regexp_06416)" 2>&1 | grep -o -m1 'expand into more than'
$CLICKHOUSE_CLIENT --query "DROP DICTIONARY long_regexp_06416"
