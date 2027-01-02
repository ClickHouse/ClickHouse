#!/usr/bin/env bash
# - `$mod` truncates its divisor and remainder toward zero, as Mongo does: a divisor of 4.5 is 4.
# - `$not` refuses a scalar operand before `deleteMany` mutates anything.
# - A BSON regular expression under `$regex` takes the options of a sibling `$options`.
# - A negative start of `$substr` gives an empty string, and `$substrCP` refuses it.
# - A field name holding a zero byte is refused rather than cut at that byte.
# - A computed field of a stage reads the input, never a sibling field the same stage computes.
# - A projection of a field with a non-ASCII name selects it.
#
# The refused queries run on their own rather than in a `.sql` file with `-- { clientError ... }`
# hints: a comment is part of the query text in the Mongo dialect.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS mongo_06580;
    CREATE TABLE mongo_06580 (a Int64, s String, x Int64, \`é\` Int64) ENGINE = MergeTree ORDER BY a;
    INSERT INTO mongo_06580 VALUES (4, 'ABC', 1, 10), (9, 'abc', 1, 20);
"

# Prints the error of a query without the error name and the stack trace. The `DB::Exception: `
# prefix is dropped, because the test runner rejects the word `Exception` in the standard output.
run() {
    ${CLICKHOUSE_CLIENT} --dialect mongo --enable_mongo_dialect 1 --mutations_sync 1 --query "$1" 2>&1 >/dev/null \
        | head -1 | sed -e 's/^Received exception.*//' -e 's/ (version .*//' -e 's/\. ([A-Z_]*)$//' -e 's/DB::Exception: //'
}

mongo() {
    ${CLICKHOUSE_CLIENT} --dialect mongo --enable_mongo_dialect 1 --mutations_sync 1 --query "$1"
}

count() {
    ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM mongo_06580"
}

echo '-- $mod'
mongo 'db.mongo_06580.find({"a": {"$mod": [4.5, 0]}}, {"_id": 0, "a": 1});'
mongo 'db.mongo_06580.find({"a": {"$mod": [{"$numberLong": "4"}, 1.9]}}, {"_id": 0, "a": 1});'
run 'db.mongo_06580.find({"a": {"$mod": [0.5, 0]}});'
run 'db.mongo_06580.find({"a": {"$mod": [1e30, 0]}});'
run 'db.mongo_06580.find({"a": {"$mod": ["4", 0]}});'

echo '-- $not'
run 'db.mongo_06580.deleteMany({"a": {"$not": 4}});'
run 'db.mongo_06580.deleteMany({"a": {"$not": {"$numberLong": "4"}}});'
count
mongo 'db.mongo_06580.find({"a": {"$not": {"$gt": 5}}}, {"_id": 0, "a": 1});'
mongo 'db.mongo_06580.find({"s": {"$not": {"$regex": "^a"}}}, {"_id": 0, "s": 1});'

echo '-- $regex with $options'
mongo 'db.mongo_06580.find({"s": {"$regex": {"$regularExpression": {"pattern": "^abc$", "options": ""}}, "$options": "i"}}, {"_id": 0, "s": 1}).sort({"s": 1});'
run 'db.mongo_06580.find({"s": {"$regex": {"$regularExpression": {"pattern": "^abc$", "options": "i"}}, "$options": "i"}});'
run 'db.mongo_06580.find({"s": {"$regex": "^abc$", "$options": 1}});'
mongo 'db.mongo_06580.deleteMany({"s": {"$not": {"$regex": {"$regularExpression": {"pattern": "^abc$", "options": ""}}, "$options": "i"}}});'
count

echo '-- $substr'
mongo 'db.mongo_06580.aggregate([{"$sort": {"a": 1}}, {"$project": {"_id": 0, "literal": {"$substr": ["abcdef", -2, 2]}, "field": {"$substrBytes": ["abcdef", {"$subtract": ["$x", 3]}, 2]}, "positive": {"$substr": ["abcdef", "$x", 2]}}}]);'
mongo 'db.mongo_06580.find({"$expr": {"$eq": [{"$substr": ["abcdef", -2, 2]}, "f"]}});'
run 'db.mongo_06580.aggregate([{"$project": {"_id": 0, "v": {"$substrCP": ["abcdef", -2, 2]}}}]);'
# A computed start is checked by the server, so the error is not on the first line `run` keeps.
mongo 'db.mongo_06580.aggregate([{"$project": {"_id": 0, "v": {"$substrCP": ["abcdef", {"$subtract": ["$x", 3]}, 2]}}}]);' 2>&1 \
    | grep -o -m1 "The starting index of '\$substrCP' must not be negative"

echo '-- a zero byte in a field name'
run 'db.mongo_06580.find({"a\u0000junk": 4});'
run 'db.mongo_06580.deleteMany({"a\u0000junk": 4});'
count

echo '-- sibling fields'
# The input has no `q`: the reference is refused rather than answered with the sibling `q`.
mongo 'db.mongo_06580.aggregate([{"$project": {"_id": 0, "q": {"$literal": 2}, "b": {"$ifNull": ["$q", 99]}}}]);' 2>&1 \
    | grep -o -m1 "Identifier '__mongo_input.q' cannot be resolved"
mongo 'db.mongo_06580.aggregate([{"$set": {"q": 5, "r": "$q"}}]);' 2>&1 \
    | grep -o -m1 "Identifier '__mongo_input.q' cannot be resolved"
# The input has these fields, which the stage reads before it replaces them.
mongo 'db.mongo_06580.aggregate([{"$sort": {"a": 1}}, {"$project": {"_id": 0, "a": {"$literal": 2}, "b": {"$add": ["$a", 100]}}}]);'
mongo 'db.mongo_06580.aggregate([{"$sort": {"a": 1}}, {"$set": {"a": "$x", "x": "$a"}}, {"$project": {"_id": 0, "a": 1, "x": 1}}]);'
mongo 'db.mongo_06580.aggregate([{"$sort": {"a": 1}}, {"$replaceRoot": {"newRoot": {"x": "$a", "y": "$x"}}}]);'
# A field of an earlier stage is seen by the next one.
mongo 'db.mongo_06580.aggregate([{"$set": {"q": 5}}, {"$set": {"r": {"$add": ["$q", 1]}}}, {"$project": {"_id": 0, "q": 1, "r": 1}}]);'

echo '-- a non-ASCII field name'
mongo 'db.mongo_06580.find({}, {"_id": 0, "é": 1}).sort({"é": 1});'
mongo 'db.mongo_06580.find({}, {"_id": 0, "é": 0, "s": 0, "x": 0}).sort({"a": 1});'
mongo 'db.mongo_06580.aggregate([{"$sort": {"é": 1}}, {"$project": {"_id": 0, "é": 1}}]);'

${CLICKHOUSE_CLIENT} --query "DROP TABLE mongo_06580"
