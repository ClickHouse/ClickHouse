#pragma once

#include <string>
#include <vector>

#include <rapidjson/document.h>

#include <Parsers/IAST_fwd.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

namespace Mongo
{

/** Translates an expression of the Mongo aggregation language into a ClickHouse expression.
  *
  * An expression is a field path (`"$Referer"`, `"$_id.RegionID"`), a constant, an array, or an
  * operator document (`{"$toString": "$SearchEngineID"}`). A field path names the column of the
  * same name: the Mongo dialect maps a nested document field onto a column whose name contains
  * the dot, so `"$a.b"` is the column `a.b`.
  *
  * Throws when the expression uses an operator the dialect does not support - a silently dropped
  * operator would return a wrong result instead of an error.
  */
ASTPtr parseMongoAggregateExpression(const rapidjson::Value & value);

/** `parseMongoAggregateExpression` for a value that leaves the expression: a projected field, a group
  * key. A computed boolean, such as a comparison, is a `Bool` rather than the `UInt8` `0` or `1` of
  * ClickHouse, so that a later stage and the encoding of a document take it as a boolean, not a number.
  */
ASTPtr parseMongoAggregateOutput(const rapidjson::Value & value);

/** Translates an expression of the Mongo aggregation language that is used as a condition, the
  * one of `$expr`, into its Mongo truth value: `null`, a missing field, `false` and a zero are
  * false, while every other value - a string, including the empty one, an array, a date - is true.
  */
ASTPtr parseMongoAggregateCondition(const rapidjson::Value & value);

/** `key` as a key to group documents by. Mongo groups numbers by value whatever their types, while
  * the values of a `Dynamic` - the type of a field whose first value was `null` - of different types
  * are different keys, so the number a `Dynamic` holds is converted to one type for each value, see
  * `makeCanonicalDynamicNumber`: the `Int64` `7` and the `Float64` `7` are one group. A key of any
  * other type is kept as it is.
  */
ASTPtr makeMongoGroupKey(const ASTPtr & key);

/** The elements of `field` as an `Array(Dynamic)`, for a `Dynamic` field: the elements of an array
  * it holds, and the value itself otherwise. The expression analyzes for a field of any type, where
  * it is the one element array of the field.
  */
ASTPtr makeMongoDynamicFieldElements(const std::string & field);

/** The condition of a filter on `field` that matches when one of its elements - the field itself,
  * or its elements when it is an array - equals one of `candidates`, for a field whose elements are
  * `Dynamic`: a `Dynamic` field, which a wire insert infers for a field that starts with `null`, and
  * an `Array(Dynamic)` one. The elements of an array a `Dynamic` field holds are compared one by one,
  * as for an array column; an array held in an array is not flattened. When the candidates are
  * `numbers`, they are compared by value with the numbers of any type, decimals of any scale too, as
  * Mongo does: by their shortest text, see `makeCanonicalDynamicNumber`. For a field of any other type, the condition is `static_condition`.
  */
ASTPtr makeMongoDynamicFieldMembership(const std::string & field, const ASTs & candidates, bool numbers, ASTPtr static_condition);

/** Whether `lhs` and `rhs` are the same value, a `NULL` being the same as a `NULL`. When either is a
  * `Dynamic`, numbers are compared by value whatever their types, as Mongo does, see
  * `makeCanonicalDynamicNumber`: the `Int64` `7` an element of an `Array(Dynamic)` holds is the
  * `UInt8` `7` of a literal.
  */
ASTPtr makeMongoValuesNotDistinct(const ASTPtr & lhs, const ASTPtr & rhs);

/// Whether `array` holds `element`, comparing numbers by value when either holds a `Dynamic`, the
/// same way as `makeMongoValuesNotDistinct`.
ASTPtr makeMongoArrayHas(const ASTPtr & array, const ASTPtr & element);

/** The order of the documents a `$group` stage consumes, when a preceding `$sort` established one.
  *
  * Mongo defines the value of the accumulators `$first`, `$last`, `$push`, `$firstN` and `$lastN`
  * by the order of the documents of the group, so a `$sort` right before a `$group` is how a
  * pipeline asks for the earliest or the latest document of each key. A ClickHouse aggregate
  * function reads its input in whatever order the query happens to produce it in, so those
  * accumulators are lowered through the sort keys instead - `any` would answer with an arbitrary
  * row of the group.
  */
struct MongoGroupOrder
{
    /// The keys of the most recent `$sort`, in order, each with its direction: 1 or -1.
    VectorWithMemoryTracking<std::pair<ASTPtr, int>> keys;

    /** Whether those keys are still columns of the stream the `$group` reads. A stage that builds
      * new documents - a `$project`, a `$group` - may leave the key out of them, and then the
      * order of the stream, which Mongo keeps, cannot be named in the translated query.
      */
    bool keys_in_scope = true;

    [[nodiscard]] bool empty() const { return keys.empty(); }
};

/** Translates an accumulator of a `$group` stage: `{"$sum": 1}`, `{"$avg": "$ResolutionWidth"}`,
  * `{"$addToSet": "$UserID"}` and so on. `order` is the order of the documents of the group, which
  * the order-sensitive accumulators are lowered through.
  */
ASTPtr parseMongoAccumulator(const rapidjson::Value & value, const MongoGroupOrder & order = {});

/** A field of a document produced by a stage: the expression and the name of the column it is
  * aliased to. One member of a `$project`, `$set` or `$group` document can expand into several
  * of these when its value is a nested document, because the dialect flattens a nested document
  * into columns whose names contain the dot.
  */
struct MongoProjectedField
{
    std::string name;
    ASTPtr expression;
};

/** Expands one member of a `$project` or `$set` document into the columns it produces.
  *
  * A nested document becomes one column per leaf (`{"a": {"b": "$X"}}` produces the column `a.b`),
  * and `$regexFind` becomes the `match`, `idx` and `captures` fields of its result document.
  */
void expandMongoProjectedField(const std::string & name, const rapidjson::Value & value, VectorWithMemoryTracking<MongoProjectedField> & result);

}

}
