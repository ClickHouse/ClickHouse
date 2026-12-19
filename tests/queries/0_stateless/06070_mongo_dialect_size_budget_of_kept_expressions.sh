#!/usr/bin/env bash
# The translations of the Mongo dialect that are kept together are bounded together: many copies of
# a short expression that translates into a large one each pass the bound of one expression, and
# together are refused with `TOO_BIG_AST` before the whole translation is built. That holds for the
# operands of an operator, the elements of an array, the branches of `$switch`, the fields of a
# stage (also nested ones), the computed fields of a `find` projection, the stages of a pipeline
# (also `$sortByCount`, which keeps its key twice) and the conditions of a filter combined by `$and`,
# `$or` and `$nor`.
#
# Each rejected query runs on its own rather than in a `.sql` file with `-- { clientError ... }`
# hints: a comment is part of the query text in the Mongo dialect.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS mongo_budget_t;
    CREATE TABLE mongo_budget_t (id Int64, a Int64) ENGINE = MergeTree ORDER BY id;
    INSERT INTO mongo_budget_t VALUES (1, 1546300800000);
"

MONGO_CLIENT="${CLICKHOUSE_CLIENT} --dialect mongo --enable_mongo_dialect 1"

run() {
    ${MONGO_CLIENT} "$@" 2>&1 >/dev/null \
        | head -1 | grep -o -m1 "kept together\|([A-Z_]*)"
}

# Each level of `$toDate` refers to its argument several times, so a few of them are a large
# expression that is still under the bound of one expression.
expression='"$a"'
for _ in $(seq 1 4); do expression="{\$toDate: $expression}"; done
copies="$expression"
for _ in $(seq 2 64); do copies="$copies, $expression"; done
fields="f1: $expression"
for i in $(seq 2 64); do fields="$fields, f$i: $expression"; done
branches="{case: true, then: $expression}"
for _ in $(seq 2 32); do branches="$branches, {case: true, then: $expression}"; done
stages="{\$set: {x: $expression}}"
for _ in $(seq 2 64); do stages="$stages, {\$set: {x: $expression}}"; done
sort_stages="{\$sortByCount: $expression}"
for _ in $(seq 2 12); do sort_stages="$sort_stages, {\$sortByCount: $expression}"; done
conditions="{\$expr: $expression}"
for _ in $(seq 2 64); do conditions="$conditions, {\$expr: $expression}"; done

echo '-- one copy is fine'
${MONGO_CLIENT} --query "db.mongo_budget_t.aggregate([{\$project: {_id: 0, x: $expression}}])" --format Null && echo ok
${MONGO_CLIENT} --query "db.mongo_budget_t.aggregate([{\$set: {x: [$expression, $expression]}}, {\$set: {y: $expression}}])" --format Null && echo ok
${MONGO_CLIENT} --query "db.mongo_budget_t.aggregate([{\$sortByCount: $expression}])" --format Null && echo ok

echo '-- the operands of an operator'
run --query "db.mongo_budget_t.aggregate([{\$project: {_id: 0, x: {\$concat: [$copies]}}}])"
echo '-- the elements of an array'
run --query "db.mongo_budget_t.aggregate([{\$project: {_id: 0, x: [$copies]}}])"
echo '-- the branches of $switch'
run --query "db.mongo_budget_t.aggregate([{\$project: {_id: 0, x: {\$switch: {branches: [$branches], default: 0}}}}])"
echo '-- the fields of $project, $set and $replaceRoot'
run --query "db.mongo_budget_t.aggregate([{\$project: {_id: 0, $fields}}])"
run --query "db.mongo_budget_t.aggregate([{\$project: {_id: 0, doc: {$fields}}}])"
run --query "db.mongo_budget_t.aggregate([{\$set: {$fields}}])"
run --query "db.mongo_budget_t.aggregate([{\$replaceRoot: {newRoot: {$fields}}}])"
echo '-- the accumulators of $group'
run --query "db.mongo_budget_t.aggregate([{\$group: {_id: null, $(echo "$fields" | sed -E "s/(f[0-9]+): /\1: {\$max: /g; s/, f/}, f/g")}}}])"
echo '-- the computed fields of a find projection'
run --query "db.mongo_budget_t.find({}, {_id: 0, $fields})"
echo '-- the stages of a pipeline'
run --query "db.mongo_budget_t.aggregate([$stages])"
run --query "db.mongo_budget_t.aggregate([$sort_stages])"
echo '-- the conditions of a filter'
${MONGO_CLIENT} --query "db.mongo_budget_t.find({\$and: [{\$expr: $expression}, {a: {\$gt: 0}}]})" --format Null && echo ok
run --query "db.mongo_budget_t.aggregate([{\$match: {\$and: [$conditions]}}])"
run --query "db.mongo_budget_t.find({\$or: [$conditions]})"
run --query "db.mongo_budget_t.find({\$nor: [$conditions]})"

${CLICKHOUSE_CLIENT} --query "DROP TABLE mongo_budget_t"
