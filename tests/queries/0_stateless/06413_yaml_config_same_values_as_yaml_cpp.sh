#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# YAML configuration files must give the same values as the earlier versions that used `yaml-cpp`, or an error:
# a tag glued to a quoted value, the spellings of merge keys, the escape `\N`, the line breaks at the end of block
# and quoted scalars. Also the limits on the length of implicit keys and on the XML that a small file converts into.

config="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.yaml"

function get()
{
    echo "$1:"
    # `sed -n l` shows the trailing spaces and the line breaks of the value.
    $CLICKHOUSE_BINARY extract-from-config --config "${config}" --key "$1" --try | sed -n l
}

function error()
{
    $CLICKHOUSE_BINARY extract-from-config --config "${config}" --key a 2>&1 | grep -o -E '(error at line .*|: the text .*|converts into .*)\([A-Z_]+\)'
}

echo "--- A tag glued to a quoted value"
cat > "${config}" <<'YAML'
users:
  u:
    password: !!str"demoPass123"
    nonspecific: !"demo"
    flow: !!str[demo]
YAML
get users.u.password
get users.u.nonspecific
get users.u.flow
echo 'verbatim: !<tag:yaml.org,2002:str>"demo"' > "${config}"
get verbatim

echo "--- Merge keys"
cat > "${config}" <<'YAML'
%TAG !e! tag:yaml.org,2002:
---
anchors:
  - &plain <<
  - &quoted "<<"
restricted: &restricted {networks: {ip: 192.0.2.1}}
users:
  verbatim_question_mark:
    !<?> "<<": *restricted
  merge_tag:
    !!merge "<<": *restricted
  handle:
    !e!merge '<<': *restricted
  plain_alias:
    *plain : *restricted
  flow: {<<: *restricted}
  quoted:
    "<<": {ip: 192.0.2.2}
  quoted_alias:
    *quoted : {ip: 192.0.2.3}
  string_tag:
    !!str <<: {ip: 192.0.2.4}
YAML
for user in verbatim_question_mark merge_tag handle plain_alias flow
do
    get "users.${user}.networks.ip"
done
# Not merge keys, as before: the mappings stay under the key `<<`.
for user in quoted quoted_alias string_tag
do
    get "users.${user}.networks.ip"
done
printf 'restricted: &restricted {networks: {ip: 192.0.2.1}}\nusers: {glued: {!<?>"<<": *restricted}}\n' > "${config}"
get users.glued.networks.ip

echo "--- Escapes and the ends of scalars"
cat > "${config}" <<'YAML'
next_line: "a\Nb"
keep: >+
  text

literal_keep: |+
  text


quoted_empty_lines: "text


  "
only_empty_lines: '

  '
# A tag at the start of a line sets the indentation that the block scalar after it is relative to.
tagged_block:
  !!str |2-
    secret
# Not after a tab, as in `yaml-cpp`: the indentation is relative to the sequence, so six spaces are left.
tab_before_tag:
  -	!!str |2-
          
YAML
get next_line
get keep
get literal_keep
get quoted_empty_lines
get only_empty_lines
get tagged_block
get tab_before_tag

echo "--- The length of implicit keys"
python3 -c "print('k' * 1024 + ': value')" > "${config}"
$CLICKHOUSE_BINARY extract-from-config --config "${config}" --key "$(python3 -c "print('k' * 1024)")"
python3 -c "print('a: 1'); print('k' * 1025 + ': value')" > "${config}"
error
python3 -c "print('a: {' + 'k' * 1025 + '}')" > "${config}"
error
printf 'a: {k\n  : v}\n' > "${config}"
error

echo "--- Refused"
# `yaml-cpp` read `'` and `*` as a part of the tag, so the value was empty.
printf "a: !!str'demo'\n" > "${config}"
error
printf 'b: &x 1\na: !!str*x\n' > "${config}"
error
printf 'a: [x?y]\n' > "${config}"
error
printf 'a:\n  -\tk: v\n' > "${config}"
error
printf 'a: {k:[v]}\n' > "${config}"
error
printf 'a: 1\n\t\nb: 2\n' > "${config}"
error
printf 'a: !!str\n  !x value\n' > "${config}"
error
# `yaml-cpp` read the lines below as a mapping with the merge key and the key `grants`.
printf 'a:\n  note:\n    &note |-\n    ? <<\n    : {networks: {ip: 192.0.2.1}}\n' > "${config}"
error
printf 'a:\n  note:\n    !!str marker\n    ? grants\n' > "${config}"
error
printf 'a: 1\r b: 2\n' > "${config}"
error

echo "--- The size of the XML"
# A key is repeated for every item of a sequence: 70 thousand items of a key of 1000 characters.
python3 -c "print('a: 1'); print('k' * 1000 + ': [' + 'x,' * 70000 + ']')" > "${config}"
error
# Aliases that expand into 100 thousand elements are converted in linear time.
cat > "${config}" <<'YAML'
a: 1
l1: &l1 [x, x, x, x, x, x, x, x, x, x]
l2: &l2 [*l1, *l1, *l1, *l1, *l1, *l1, *l1, *l1, *l1, *l1]
l3: &l3 [*l2, *l2, *l2, *l2, *l2, *l2, *l2, *l2, *l2, *l2]
l4: &l4 [*l3, *l3, *l3, *l3, *l3, *l3, *l3, *l3, *l3, *l3]
l5: [*l4, *l4, *l4, *l4, *l4, *l4, *l4, *l4, *l4, *l4]
YAML
get a
