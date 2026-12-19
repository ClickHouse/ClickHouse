#pragma once

#include <string>

#include <rapidjson/document.h>

#include <Common/VectorWithMemoryTracking.h>
#include <Parsers/IAST_fwd.h>

namespace DB
{

namespace Mongo
{

/** A running total of the sizes of translations that are kept together: the operands of one
  * operator, the fields of one stage, the stages of one pipeline.
  *
  * Each translated expression is bounded on its own (see `parseMongoAggregateExpression`), but a
  * short expression can still translate into a large one, because some operators refer to their
  * argument several times. Many copies of such an expression next to each other - the operands of
  * one `$add`, the fields of one `$project` - would each pass that bound and together make a
  * translation many times larger than it before anything rejects it. So every expression is
  * charged here as soon as it is translated, and the total is refused with `TOO_BIG_AST` before
  * the next one is built.
  */
class MongoExpressionSizeBudget
{
public:
    void charge(size_t size);
    void charge(const ASTPtr & expression);

private:
    size_t total = 0;
};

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

/** An aggregation expression as a condition, as `$expr` uses it in a filter: its value is converted
  * to a boolean the way Mongo converts it - a string, an array and a date are true, `null`, `false`
  * and a zero are false - rather than having to be a boolean already.
  */
ASTPtr parseMongoAggregateCondition(const rapidjson::Value & value);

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
  * Every column is charged to `budget` as soon as it is translated, so that the fields of a stage
  * are bounded together, and not only one by one.
  */
void expandMongoProjectedField(
    const std::string & name,
    const rapidjson::Value & value,
    VectorWithMemoryTracking<MongoProjectedField> & result,
    MongoExpressionSizeBudget & budget);

}

}
