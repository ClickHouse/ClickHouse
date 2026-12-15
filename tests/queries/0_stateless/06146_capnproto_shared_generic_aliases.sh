#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A type can refer to another type many times. Every alias below refers to the previous one twice, so the last type,
# written in full, is a tree of 2^60 types, while there are only 61 different types. A schema like this has to be
# processed in a time that depends on the number of different types: if a type is visited once for every reference
# to it, this test does not finish.

DEPTH=60

TOP_ALIASES="using T0 = Text;"
SCOPE_ALIASES="using U0 = X;"
for i in $(seq 1 $DEPTH)
do
    TOP_ALIASES+=" using T${i} = Pair(T$((i - 1)), T$((i - 1)));"
    SCOPE_ALIASES+=" using U${i} = Pair(U$((i - 1)), U$((i - 1)));"
done

# The aliases in `Scope` refer to its parameter, so they are different types for different values of it.
SCHEMA="@0x844f048b15c12dab;
struct Pair(A, B) { n @0 :UInt32; a @1 :A; b @2 :B; }
${TOP_ALIASES}
struct Scope(X) { ${SCOPE_ALIASES} struct Inner { n @0 :UInt32; y @1 :U${DEPTH}; } }
struct Message { v @0 :UInt8; x @1 :T${DEPTH}; inner @2 :Scope(Text).Inner; alias @3 :Scope(Data).U${DEPTH}; list @4 :List(Scope(T${DEPTH}).U${DEPTH}); }"

FILE="${CLICKHOUSE_DATABASE}_06146.capnp"
STRUCTURE="v UInt8, x Tuple(n UInt32, a Tuple(n UInt32, b Tuple(n UInt32))), inner Tuple(n UInt32, y Tuple(n UInt32, b Tuple(n UInt32))), alias Tuple(n UInt32, a Tuple(n UInt32)), list Array(Tuple(n UInt32, b Tuple(a Tuple(n UInt32))))"

${CLICKHOUSE_CLIENT} --query "
SET format_schema_source = 'string', format_schema_message_name = 'Message', format_schema = '${SCHEMA}';
SET engine_file_truncate_on_insert = 1;

SELECT 'a message without these fields';
SELECT v FROM format(CapnProto, 'v UInt8', unhex('000000000200000000000000010000002A00000000000000'));
SELECT * FROM format(CapnProto, '${STRUCTURE}', unhex('000000000200000000000000010000002A00000000000000'));

SELECT 'the first levels of the fields';
INSERT INTO FUNCTION file('${FILE}', CapnProto, '${STRUCTURE}') VALUES (1, (2, (3, (4))), (5, (6, (7))), (8, (9)), [(10, ((11))), (12, ((13)))]), (14, (0, (0, (0))), (0, (0, (0))), (0, (0)), []);
SELECT * FROM file('${FILE}', CapnProto, '${STRUCTURE}') ORDER BY v;

SELECT 'a part of them';
SELECT * FROM file('${FILE}', CapnProto, 'v UInt8') ORDER BY v;
SELECT * FROM file('${FILE}', CapnProto, '\`x.a.b.n\` UInt32, \`inner.y.b.n\` UInt32, \`alias.a.n\` UInt32, v UInt8') ORDER BY v;
"
