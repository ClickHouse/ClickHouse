#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The syntax of YAML configuration files: the styles of scalars, flow collections, anchors and merge keys,
# and the errors for documents that are not supported or are malicious.

config="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.yaml"
trap 'rm -f "${config}"' EXIT

function get()
{
    echo "$1:"
    # `sed -n l` shows the trailing spaces and the line breaks of the value.
    $CLICKHOUSE_BINARY extract-from-config --config "${config}" --key "$1" | sed -n l
}

function error()
{
    $CLICKHOUSE_BINARY extract-from-config --config "${config}" --key a 2>&1 | grep -o -E 'error at line .*\([A-Z_]+\)'
}

cat > "${config}" <<'YAML'
%YAML 1.2
---
# A comment.
plain: hello world   # a comment
url: http://localhost:8123/path?x=1#fragment
single: 'it''s # not a comment'
double: "tab\tquote\" \u00e9\x41\
  joined"
multiline_plain: first
  second

  third
literal: |
  line 1
    indented
  line 3

literal_strip: |-
  text

literal_keep: |+
  text

folded: >
  folded
  text

  new paragraph
    more indented
explicit_indentation: |2
    two spaces
null_value: ~
empty_value:
tagged: !!str 123
tagged_next_line: !!str
  null
flow_sequence: [a, "b, c", 'd']
flow_mapping: {x: 1, y: [2, 3]}
"@attribute": value
...
YAML

for key in plain url single double multiline_plain literal literal_strip literal_keep folded explicit_indentation \
    null_value empty_value tagged tagged_next_line flow_sequence 'flow_sequence[1]' 'flow_sequence[2]' flow_mapping.x 'flow_mapping.y[1]'
do
    get "${key}"
done
$CLICKHOUSE_BINARY extract-from-config --config "${config}" --key '[@attribute]'

cat > "${config}" <<'YAML'
defaults: &defaults
  max_threads: 4
  max_memory_usage: 1000
other: &other
  max_threads: 6
  priority: 2
profiles:
  merged:
    <<: [*defaults, *other]
    max_threads: 8
  copy: *defaults
YAML

for key in profiles.merged.max_threads profiles.merged.max_memory_usage profiles.merged.priority profiles.copy.max_threads
do
    get "${key}"
done

echo 'Errors'

printf 'a: 1\n---\nb: 2\n' > "${config}"
error

printf '? a\n: b\n' > "${config}"
error

printf 'a: *unknown\n' > "${config}"
error

printf '&a\n- x\n- *a\n' > "${config}"
error

printf 'a: &a [x, x, x, x, x, x, x, x, x, x]\n' > "${config}"
for name in b c d e f g; do
    printf '%s: &%s [*%s, *%s, *%s, *%s, *%s, *%s, *%s, *%s, *%s, *%s]\n' "${name}" "${name}" $(printf "${previous:-a} %.0s" {1..10}) >> "${config}"
    previous=${name}
done
error

printf 'a: %s%s\n' "$(printf '[%.0s' {1..1000})" "$(printf ']%.0s' {1..1000})" > "${config}"
error

# `yaml-cpp` refused a node at the depth 500: here the scalar in 498 sequences in the root mapping.
printf 'a: %sx%s\n' "$(printf '[%.0s' {1..498})" "$(printf ']%.0s' {1..498})" > "${config}"
error

printf 'a:\n\tb: 1\n' > "${config}"
error

printf 'a: "\\q"\n' > "${config}"
error

# The aliases add more than 64 MiB of scalars.
printf 'a: &a %s\nb: [%s]\n' "$(head -c 1048576 /dev/zero | tr '\0' 'x')" "$(printf '*a, %.0s' {1..70})" > "${config}"
error

# The same limit with an alias: the scalar is at the depth 500 after the alias is expanded, and at the depth 499 with one sequence less.
printf 'b: &b [x]\na: %s*b%s\n' "$(printf '[%.0s' {1..497})" "$(printf ']%.0s' {1..497})" > "${config}"
error
printf 'b: &b [x]\na: %s*b%s\nc: accepted\n' "$(printf '[%.0s' {1..496})" "$(printf ']%.0s' {1..496})" > "${config}"
get c

# Each anchor nests the previous one 100 levels deeper, so the expanded depth is more than 500.
printf 'a0: &a0 x\n' > "${config}"
for i in {1..6}; do
    printf 'a%s: &a%s %s*a%s%s\n' "${i}" "${i}" "$(printf '[%.0s' {1..100})" "$((i - 1))" "$(printf ']%.0s' {1..100})" >> "${config}"
done
error

# Nested merges copy more than 1 million pairs.
printf 'a: {%s%s%s}\n' "$(printf '<<: {%.0s' {1..300})" "$(seq -s ', ' -f 'k%g: x' 1 5000)" "$(printf '}%.0s' {1..300})" > "${config}"
error

printf '%%TAG !e! tag:example.com,2000:\n%%TAG !e! tag:yaml.org,2002:\n---\na: 1\n' > "${config}"
error

# The properties on the lines before a node belong to that node, also across several lines.
printf 'a: &x\n  !!str\n  &y\nb: *y\n' > "${config}"
error

# A `%TAG` directive without arguments, and a minor version that does not fit in `int`, were refused by `yaml-cpp`.
for directive in '%%TAG' '%%YAML 1.99999999999'; do
    printf "${directive}\n---\na: !r!merge <<\n" > "${config}"
    error
done

# `yaml-cpp` ended the text at the byte 0x04 in some places, and at the byte 0x1A on Windows, where it read in the text mode.
for byte in '\x04' '\x1A'; do
    printf "a: before${byte}after\n" > "${config}"
    $CLICKHOUSE_BINARY extract-from-config --config "${config}" --key a 2>&1 | grep -o -E 'the text has the byte 0x[0-9A-F]+'
done
