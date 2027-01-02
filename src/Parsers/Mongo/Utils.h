#pragma once

#include <optional>
#include <string_view>
#include <vector>

#include <rapidjson/document.h>

#include <base/types.h>
#include <Parsers/IAST_fwd.h>
#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
}

namespace Mongo
{

template <char token>
const char * findKth(const char * begin, const char * end, size_t k)
{
    const char * iter = begin;
    for (size_t i = 0; i < k; ++i)
    {
        if (i != 0 && iter != end)
        {
            iter++;
        }
        while (iter < end && iter[0] != token)
        {
            iter++;
        }
        if (iter == end)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid query: there is less than {} tokens {}", k, token);
        }
    }
    return iter;
}

std::pair<const char *, const char *> getMetadataSubstring(const char * begin, const char * end);

std::pair<const char *, const char *> getSettingsSubstring(const char * begin, const char * end);

/** Finds the parenthesis that closes the one at `begin`, skipping string literals and nested
  * parentheses, and throws when the input ends before it. `begin` must point at a `(`.
  */
const char * findMatchingParenthesis(const char * begin, const char * end);

/** Finds the `;` that terminates the statement starting at `begin`, skipping string literals: a
  * `;` inside a value such as `{"name": "a;b"}` is data, not a terminator. Returns `end` when the
  * statement is the last one of the input and carries no terminator, which is how a single query
  * arrives over `--query` or the wire.
  */
const char * findStatementEnd(const char * begin, const char * end);

/** The absolute value of a signed number, which Mongo takes of a negative `limit`. The magnitude
  * of the smallest `Int64` is one larger than the largest `Int64`, so `value + 1`, which always
  * fits, is negated, and the one is added back in the unsigned domain. Negating the unsigned
  * value itself gives the same result, but it wraps around, and the build with UBSan
  * (`-fsanitize=unsigned-integer-overflow`) reports that.
  */
inline UInt64 magnitudeOf(Int64 value)
{
    return value < 0 ? static_cast<UInt64>(-(value + 1)) + 1 : static_cast<UInt64>(value);
}

/** The scale of the `Decimal128` column that holds a Mongo `$numberDecimal` value exactly, or
  * nothing when no such scale exists. Mongo's `Decimal128` is a 34 digit decimal floating point
  * number with an exponent of its own, so a single fixed scale cannot hold all of them: the scale
  * is derived from the value, and a value whose digits do not fit (or that is not a decimal
  * number at all, such as `NaN`) is rejected by the caller rather than silently rounded.
  * Trailing fractional zeros count: `1.50` keeps scale 2, because to Mongo it is a different
  * member of the cohort of `1.5`.
  */
std::optional<UInt32> decimalScaleOfNumberDecimal(std::string_view text);

/** Copies a value into `allocator`, which must outlive the returned value. The allocator is
  * always the one owned by the `QueryMetadata` of the query being parsed - a process wide
  * allocator would both race between concurrent queries and never release its memory.
  */
template <typename T>
rapidjson::Value copyValue(const T & value, rapidjson::Document::AllocatorType & allocator)
{
    rapidjson::Value result;
    result.CopyFrom(value, allocator);
    return result;
}

/** A nested document is stored as one column per leaf, named by its dotted path, so a field path
  * stands for the column of that name and for every column under it: `profile` is `profile`,
  * `profile.name` and `profile.age`, but not `profiles`. Whether `column` is one of the columns
  * `path` stands for.
  */
bool isInFieldSubtree(std::string_view column, std::string_view path);

/** The regular expression of a `COLUMNS` matcher or an `EXCEPT` transformer that matches every
  * column one of `paths` stands for, see `isInFieldSubtree`. A projection, an exclusion or a
  * replacement of a parent path thus covers the whole subtree without knowing the columns of the
  * collection, while a leaf path matches just its own column.
  */
String makeFieldSubtreePattern(const VectorWithMemoryTracking<String> & paths);

std::optional<rapidjson::Value>
findField(const rapidjson::Value & value, const std::string & key, rapidjson::Document::AllocatorType & allocator);

/** A key of a Mongo sort. Mongo sorts an array by its smallest element in an ascending sort and
  * by its largest one in a descending sort, while ClickHouse compares arrays lexicographically, so
  * a sort on an array is rejected rather than answered in a different order. The rejection is a
  * `throwIf` on the type name of the key, which is a constant, so it fails when the query is
  * analyzed, and otherwise the condition folds away and leaves the key itself.
  */
ASTPtr makeMongoSortKey(ASTPtr key);

/** What a Mongo sort compares before `makeMongoSortKey` of a `Dynamic` or `Variant` key: a tuple of the place
  * of the type of its value in the BSON order and of its number, if it holds one. A `Dynamic`
  * compares values of different types by the names of the types, so `Float64` `100` would come
  * before `Int64` `1`, while Mongo compares numbers by value and orders the types of the other
  * values in a fixed way. A `Variant` compares values of different types by the order of the types
  * in it. For a key of any other type the prefix is a constant.
  */
ASTPtr makeMongoSortPrefix(const ASTPtr & key);

/** The elements of the `ORDER BY` of a Mongo sort on `key`: `makeMongoSortPrefix` and
  * `makeMongoSortKey`. Mongo orders `null` below every other value, so it comes first in an
  * ascending sort and last in a descending one. The placement is marked as given explicitly, so
  * that it survives formatting the query as text.
  */
ASTs makeMongoOrderByElements(ASTPtr key, int direction);

/** Whether `value` is an array in each row: by the type of its value for a `Dynamic` - a document
  * whose first value of a field is `null` stores the field as `Dynamic`, which holds an array in
  * some rows only - and by its own type, a constant, otherwise.
  */
ASTPtr makeIsRuntimeArray(ASTPtr value);

/** Whether `value` is a string in each row, in the same sense as `makeIsRuntimeArray`: by the type
  * of its value for a `Dynamic` and by its own type, a constant, otherwise. `String`, `FixedString`
  * and their `Nullable` and `LowCardinality` forms are strings.
  */
ASTPtr makeIsRuntimeString(ASTPtr value);

/** The number of elements of `value` in each row, for a value that `makeIsRuntimeArray` tells is
  * an array. For a `Dynamic` it is taken from the JSON text of the value, `NULL` when that is not an
  * array: `length` of a `Dynamic` throws for a row that holds a number. For any other type it is
  * `length` of the value. The type of the result is `Nullable(UInt64)`.
  */
ASTPtr makeRuntimeArraySize(ASTPtr value);

/** A constant converted to the type `type` - an expression that folds to the name of the type of
  * the column the value goes to - with `accurateCast`, which rejects a value the type cannot
  * represent - a number out of its range, a fraction for an integer - instead of storing it
  * wrapped around or truncated the way the ordinary conversion to the column type would. A decimal
  * or a double also has to come back unchanged from the conversion, otherwise the query fails with
  * `message`. The conversion of a constant is folded when the query is analyzed, so the error is
  * raised before anything is written or a mutation is submitted. Anything that is not a constant
  * is returned as it is: a conversion that fails while a mutation runs would leave a failed
  * mutation behind, retried with every merge and blocking the later ones.
  */
ASTPtr makeRepresentableConstant(ASTPtr value, ASTPtr type, const String & message);

/** `value`, with a check that fails with `message` when `failed` - a condition that the analyzer
  * folds into a constant, such as one on the name of a type - is true. `throwIf` is not folded
  * while a mutation is validated, so the error is raised by a conversion that fails instead: the
  * `CAST` of the message to an enumeration without it. It is raised before anything is written or
  * a mutation is submitted.
  */
ASTPtr withFoldedCheck(ASTPtr value, ASTPtr failed, const String & message);

/** The BSON type categories of the booleans and the numbers a type named by `type_name` holds, as
  * far as `$unionWith` and `$rename` care: a string with `Bool` for every `Bool` and `Number` for
  * every number the name of the type mentions, in order, and nothing for the other types. A SQL `UNION ALL` converts the
  * values of a column to a common type of its branches, which turns a boolean into a number when
  * the other branch holds a number, while `$unionWith` appends the documents as they are. The
  * common type of two composite types is found element by element, so a boolean inside a `Tuple`,
  * a `Map` or an array of them is converted the same way: `Tuple(flag Bool)` and
  * `Tuple(flag Int32)` have `Bool` and `Number`. A `Dynamic` holds the values of the other branch as
  * they are, so the category of a type that is a `Dynamic` itself starts with `Dynamic`, which
  * matches anything.
  */
ASTPtr makeMongoTypeCategory(const ASTPtr & type_name);

/** Whether a field of the categories `ours` (see `makeMongoTypeCategory`) may have a boolean converted
  * into a number, or the other way around, when its values are converted to the common type with a
  * field of the categories `theirs`: the two differ, neither is a `Dynamic`, and one of them holds a
  * boolean. The common type may convert the boolean at any position, also when the two types hold
  * different numbers of booleans and numbers: the common type of `Tuple(flag Bool, other Bool)` and
  * `Tuple(flag Int32, other Dynamic)`, with `BoolBool` and `Number`, holds the `flag` as an `Int32`. This
  * rejects some conversions that would keep the booleans, such as the one of a `Map(String, Bool)`
  * into a `Map(String, Dynamic)`, rather than let one of them be lost.
  */
ASTPtr makeMongoCategoriesConvertBoolean(const ASTPtr & ours, const ASTPtr & theirs);

/** The array expression `array` of an aggregation, such that it keeps its booleans next to numbers.
  * The common type of the elements of a ClickHouse `array` converts them: `[true, 2]` is an
  * `Array(Bool)` `[true, true]`, while Mongo keeps the elements as they are. So when one element is a
  * boolean and another one a number, the elements are converted to `Dynamic`: statically when all of
  * them, also in nested arrays, are literals, and otherwise, when every element is a literal or a
  * field, by a choice that the query folds when it is analyzed, from the types of the elements.
  * An element `toBool(...)`, which the parser makes of an operator that answers a boolean, such as
  * `{"$eq": [1, 1]}`, counts as a boolean: unless all elements are booleans, they are converted to
  * `Dynamic` statically. Another array is kept as it is.
  */
ASTPtr makeMongoArrayKeepingBooleans(ASTPtr array);

/** The names of the elements of the named tuples that a type named by `type_name` mentions, in order,
  * as an `Array(String)`. A named tuple is a document, and the names of its elements are names of
  * fields, while an unnamed tuple is an array. An element name follows the `(` of a `Tuple` or a `,`
  * and white space - `toTypeName` puts each element of a named tuple on a line of its own - and is
  * followed by a space and its type, which no argument of another type is.
  */
ASTPtr makeMongoTupleElementNames(const ASTPtr & type_name);

/** Whether converting the values of a field of the type named by `ours` and of one of the type named
  * by `theirs` to their common type, or to `theirs`, may lose the names of the fields of a document:
  * both types mention a `Tuple`, and the names of their tuple elements differ. The common type of
  * `Tuple(x Int32)` and `Tuple(y Int32)` or `Tuple(Int64)` is an unnamed tuple, which is an array
  * rather than a document. A `Dynamic` holds a tuple with its names, so a type without a `Tuple` keeps
  * them. This rejects some conversions that would keep the names, such as the one of a
  * `Tuple(a Tuple(x Int32))` into a `Tuple(a Dynamic)`, rather than let one of them lose them.
  */
ASTPtr makeMongoTupleNamesDiffer(const ASTPtr & ours, const ASTPtr & theirs);

/** Whether converting the values of a field of the type named by `ours` and of one of the type named
  * by `theirs` to their common type, or to `theirs`, may change the instant of a date: one of the types
  * mentions a `Date` or a `Date32`, and the other a `DateTime` or a `DateTime64` in a time zone other
  * than `UTC`. A date is the midnight of its day in `UTC` as a BSON date, while its conversion to a
  * timestamp is the midnight in the time zone of the timestamp, hours away from it. This rejects some
  * conversions that would keep the instants, such as the ones in a server whose time zone is `UTC`,
  * rather than let one of them change.
  * The common type of a `Date32` and a `DateTime` is a `DateTime64(0)` without a time zone, which
  * converts the date in the time zone of the session, so a `Date32` with a `DateTime` in any time zone,
  * also `UTC`, may change the instant too.
  */
ASTPtr makeMongoDatesShift(const ASTPtr & ours, const ASTPtr & theirs);

/** The most operands an arithmetic operator such as `$add` takes. ClickHouse has only the binary
  * operations, so the operands of one operator become a tree of them. The tree is balanced, so its
  * depth is only the logarithm of the number of operands, but each operand is still repeated in
  * the check of the result for an overflow, so a flat, small JSON text is not allowed to make an
  * arbitrarily large AST. The bound is the default of `max_parser_depth` and `max_ast_depth`.
  */
static constexpr size_t max_folded_operands = 1000;

/** The translation of a Mongo query generates identifiers of its own: the parameters of the lambdas
  * of `$map` and `$filter` (`$$x` becomes `__mongo_variable_x`), of an operand that is evaluated
  * once (`__mongo_value_1`), of an array element (`__mongo_element`), and the columns of `$unwind`.
  * A lambda parameter hides a column of the same name, so a field of such a name, referred to
  * inside the lambda, would silently read the parameter instead of the document. The prefix is
  * therefore reserved: a query cannot name a field that starts with it, so the generated names
  * are disjoint from every field a query refers to. A user variable only ever becomes
  * `__mongo_variable_<name>`, which no other generated name starts with.
  */
static constexpr std::string_view reserved_name_prefix = "__mongo_";

/// Throws when `name`, the name of a field or a field path, starts with `reserved_name_prefix`.
void checkNameIsNotReserved(std::string_view name);

/** Parses the JSON text of a query. A nesting deeper than `max_depth` - the `max_parser_depth` of
  * the query, zero for no limit - is rejected before anything recursive walks the value.
  */
rapidjson::Value parseData(
    const char * begin, const char * end, rapidjson::Document::AllocatorType & allocator, size_t max_depth, bool wrap_into_array = true);


class MongoQueryKeyNameExtractor
{
public:
    explicit MongoQueryKeyNameExtractor(const std::string & pattern_) : pattern(pattern_) { }

    std::optional<Int64> extractInt(const char * begin, const char * end);

    std::optional<std::string> extractString(const char * begin, const char * end);

private:
    std::optional<size_t> findPosition(const char * begin, const char * end);

    std::string pattern;
};

}

}
