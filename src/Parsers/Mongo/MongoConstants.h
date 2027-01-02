#pragma once

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <rapidjson/document.h>

#include <Parsers/IAST_fwd.h>

namespace DB
{

namespace Mongo
{

/// The BSON type category of a constant, as far as the type bracketing of `withTypeBracket` cares.
enum class ConstantCategory : uint8_t
{
    Boolean,
    Number,
    String,
    Date,
    Other,
};

ConstantCategory constantCategory(const rapidjson::Value & value);

/** Mongo compares values of different BSON type categories as unequal, and a range predicate only
  * selects values of the category of its constant ("type bracketing"), while ClickHouse stores a
  * `Bool` as a number and compares it with numbers by value, and converts a string constant to the
  * type of the column it is compared with: `{"active": 1}` would select a document with
  * `"active": true`, and `{"x": {"$gt": "0"}}` a document with `"x": 1`. So a condition with a
  * boolean constant is restricted to a field of type `Bool` - or an array of, or a nullable `Bool` -
  * and one with a number, a string or a date to a field that is not of a type of another of these
  * categories. The type of the field is a constant, so the restriction folds away when the query is
  * analyzed. A field whose type does not name the category of its values, such as `Dynamic`, is not
  * restricted. A constant of another category - `null` - is not restricted either.
  */
ASTPtr withTypeBracket(const std::string & field, ConstantCategory category, ASTPtr condition);

/** Whether the field is of a type of another category than `category`, in the sense of
  * `withTypeBracket`: a condition that the analyzer folds into a constant, or `nullptr` for the
  * category `Other`, which is not restricted.
  */
ASTPtr makeFieldOfAnotherCategory(const std::string & field, ConstantCategory category);

/** The representations of a number constant to look for in `field`: the constant itself, and, for a
  * `Dynamic` field, the constant as an `Int64` and as a `Float64`, the types a `Dynamic` stores the
  * numbers of a document inserted as JSON with. Membership in an array of `Dynamic` (`has`,
  * `hasAny`) compares the type of the value as well, and a literal such as `7` is a `UInt8`, so it
  * would never be found in a `Dynamic` holding the `Int64` `7`. For a field of another type, the
  * other two representations are the constant itself as well, because mixing an `Int64` or a
  * `Float64` into the comparison would fail for a `Decimal`, a `UInt64` or a `Float32` column; the
  * type of the field is a constant, so the choice folds when the query is analyzed. The result is
  * in this order; a representation that would not hold exactly the same value, and both of them
  * for a constant that is not a number literal, are `nullptr`.
  */
std::array<ASTPtr, 3> makeNumericConstantRepresentations(const std::string & field, const ASTPtr & constant);

/** The array of the number constants `constants` to look for in `field` as one of the other two
  * representations of `makeNumericConstantRepresentations`: as an array of `dynamic_type` (`Int64`
  * or `Float64`) for a `Dynamic` field, and as the array of the constants themselves otherwise. It
  * is what an array of the representations of each constant holds, but the condition on the type
  * of the field is written once for the whole array rather than once for every element, so that a
  * long `$in` list stays within `max_query_size`. Every constant must be one for which
  * `makeNumericConstantRepresentations` returns that representation.
  */
ASTPtr makeNumericArrayRepresentation(const std::string & field, ASTs constants, const char * dynamic_type);

/** Translates a Mongo constant into a ClickHouse expression.
  *
  * A constant is either a plain JSON scalar or an Extended JSON wrapper such as
  * `{"$numberLong": "435090932899640449"}` or `{"$date": "2013-07-01"}`, which the Mongo drivers
  * and `mongosh` emit for the types JSON cannot represent. Returns `nullptr` when the value is
  * not a constant - an operator document, an array, or a nested document.
  */
ASTPtr tryParseMongoConstant(const rapidjson::Value & value);

/** The pattern of a Mongo regular expression, already translated into the RE2 syntax
  * ClickHouse uses: the Extended JSON form `{"$regularExpression": {"pattern": ..., "options": ...}}`
  * and the query form `{"$regex": ..., "$options": ...}` are both accepted, and the options
  * become the inline flags RE2 understands. Returns nullopt when the value is not a regular
  * expression.
  */
std::optional<std::string> tryParseMongoRegularExpression(const rapidjson::Value & value);

/** `pattern` with the Mongo regular expression `options` applied to it as the inline flags RE2
  * understands, e.g. `^a` and `i` become `(?i)^a`. An option RE2 has no counterpart for is an
  * error rather than a silently different match.
  */
std::string applyMongoRegularExpressionOptions(std::string_view pattern, std::string_view options);

/** Tells whether an object is an Extended JSON scalar wrapper, such as `{"$date": ...}` or
  * `{"$oid": "..."}`: the serialization of a BSON-only type, which is a value rather than a
  * subdocument. Mongo forbids `$` at the start of a stored field name, so no real subdocument
  * looks like this.
  */
bool isMongoExtendedJSONWrapper(const rapidjson::Value & value);

/** Converts an Extended JSON scalar wrapper into the type of the column that holds it and the
  * value to store there. A wrapper of a BSON type that has no ClickHouse counterpart is rejected
  * rather than descended into, which would turn the field into bogus `<field>.$<wrapper>` columns.
  * `field_name` only names the field in the error message and may be empty.
  */
std::pair<std::string, rapidjson::Value> convertMongoExtendedJSONWrapper(
    const rapidjson::Value & wrapper, std::string_view field_name, rapidjson::Document::AllocatorType & allocator);

/** Replaces every Extended JSON wrapper inside a value with the value it wraps, so that a wrapper
  * never reaches a stored document as a field whose name starts with `$`. The type the wrapper
  * named is dropped: a value this deep lands in a `JSON` or a `Dynamic` column, which keeps the
  * serialized form. A date is written with the `Z` suffix, so that the instant does not depend on
  * the time zone of whoever infers a `DateTime64` from the text.
  */
rapidjson::Value convertMongoExtendedJSONWrappersDeep(
    const rapidjson::Value & value, std::string_view field_name, rapidjson::Document::AllocatorType & allocator);

/** An embedded document as a value of the `JSON` type: `CAST('{...}', 'JSON')`. This is how an
  * embedded document that is a value rather than a set of paths - an element of an array, or the
  * document `$push` appends - is written, and it matches the `JSON` column the wire insert path
  * infers for the same shape. The nested Extended JSON wrappers are converted the way the wire
  * path converts them, so that both surfaces store one and the same document.
  */
ASTPtr makeMongoJSONValue(const rapidjson::Value & value, std::string_view field_name = {});

}

}
