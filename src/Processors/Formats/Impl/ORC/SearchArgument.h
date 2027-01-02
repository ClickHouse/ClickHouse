#pragma once

#include <Processors/Formats/Impl/ORC/Proto.h>
#include <Common/VectorWithMemoryTracking.h>

#include <memory>
#include <string>

/// Predicates for skipping stripes and row groups by the column statistics and the bloom filters.
/// The semantics (the truth values, the normalization of the expression, the evaluation of each
/// predicate against the statistics) are the same as in the reference implementation.

namespace DB::ORC
{

/// From the reference implementation: the writer version that fixed the timestamp statistics.
inline constexpr UInt32 WRITER_VERSION_ORC_135 = 6;

/// The possible outcomes of a predicate over a set of rows: whether any row can satisfy it (YES),
/// fail it (NO), or evaluate it to NULL.
enum class TruthValue : UInt8
{
    YES,
    NO,
    IS_NULL,
    YES_NULL,
    NO_NULL,
    YES_NO,
    YES_NO_NULL,
};

TruthValue operator||(TruthValue left, TruthValue right);
TruthValue operator&&(TruthValue left, TruthValue right);
TruthValue operator!(TruthValue value);
/// Whether the rows have to be read.
bool isNeeded(TruthValue value);

enum class PredicateDataType : UInt8
{
    LONG,
    FLOAT,
    STRING,
    DATE,
    DECIMAL,
    TIMESTAMP,
    BOOLEAN,
};

class Literal
{
public:
    struct Timestamp
    {
        Int64 second = 0;
        Int32 nanos = 0;

        /// Rounded down, as the nanoseconds are not negative.
        [[nodiscard]] Int64 getMillis() const { return second * 1000 + nanos / 1000000; }
        auto operator<=>(const Timestamp &) const = default;
    };

    struct Decimal
    {
        Int128 value = 0;
        Int32 scale = 0;

        /// Parses a decimal number like `-123.45`. Returns false if it is malformed.
        bool parse(std::string_view s);
        /// Without the trailing zeros in the fraction, as in the bloom filters.
        [[nodiscard]] std::string toString() const;
    };

    explicit Literal(bool value);
    explicit Literal(Int64 value);
    explicit Literal(double value);
    Literal(const char * data, size_t size);
    /// Only for DATE: the number of days since the epoch.
    Literal(PredicateDataType type, Int64 value);
    /// TIMESTAMP: the seconds since the epoch in UTC and the nanoseconds.
    Literal(Int64 second, Int32 nanos);
    Literal(Int128 value, Int32 precision, Int32 scale);

    [[nodiscard]] PredicateDataType getType() const { return type; }
    [[nodiscard]] bool isNull() const { return is_null; }

    [[nodiscard]] bool getBool() const { return int_value != 0; }
    [[nodiscard]] Int64 getLong() const { return int_value; }
    [[nodiscard]] Int64 getDate() const { return int_value; }
    [[nodiscard]] double getFloat() const { return float_value; }
    [[nodiscard]] const std::string & getString() const { return string_value; }
    [[nodiscard]] Timestamp getTimestamp() const { return timestamp_value; }
    [[nodiscard]] Decimal getDecimal() const { return decimal_value; }

private:
    PredicateDataType type;
    bool is_null = false;
    Int64 int_value = 0;
    double float_value = 0;
    std::string string_value;
    Timestamp timestamp_value;
    Decimal decimal_value;
};

class BloomFilter;

class PredicateLeaf
{
public:
    enum class Operator : UInt8
    {
        EQUALS,
        NULL_SAFE_EQUALS,
        LESS_THAN,
        LESS_THAN_EQUALS,
        IN,
        BETWEEN,
        IS_NULL,
    };

    PredicateLeaf(
        Operator op_, PredicateDataType type_, UInt64 column_id_, VectorWithMemoryTracking<Literal> literals_, bool skip_bloom_filter_ = false)
        : op(op_), type(type_), skip_bloom_filter(skip_bloom_filter_), column_id(column_id_), literals(std::move(literals_)) {}

    [[nodiscard]] UInt64 getColumnId() const { return column_id; }
    [[nodiscard]] PredicateDataType getType() const { return type; }

    /// `writer_version` is from the postscript of the file. `bloom_filter` can be nullptr.
    /// `timestamps_shifted` means the `TIMESTAMP` values read are not the UTC instants of the statistics
    /// and the literals (a writer or reader time zone is not UTC), so they cannot be compared.
    TruthValue evaluate(
        UInt32 writer_version, const Proto::ColumnStatistics & stats, const BloomFilter * bloom_filter, bool timestamps_shifted) const;

private:
    [[nodiscard]] TruthValue evaluatePredicateMinMax(const Proto::ColumnStatistics & stats) const;
    [[nodiscard]] TruthValue evaluatePredicateBloomFilter(const BloomFilter & bloom_filter, bool has_null) const;

    Operator op;
    PredicateDataType type;
    bool skip_bloom_filter;
    UInt64 column_id;
    VectorWithMemoryTracking<Literal> literals;
};

class ExpressionTree;
using ExpressionTreePtr = std::shared_ptr<ExpressionTree>;

class SearchArgument
{
public:
    SearchArgument(ExpressionTreePtr root_, VectorWithMemoryTracking<PredicateLeaf> leaves_);

    [[nodiscard]] const VectorWithMemoryTracking<PredicateLeaf> & getLeaves() const { return leaves; }
    [[nodiscard]] TruthValue evaluate(const VectorWithMemoryTracking<TruthValue> & leaf_values) const;

private:
    ExpressionTreePtr root;
    VectorWithMemoryTracking<PredicateLeaf> leaves;
};

class SearchArgumentBuilder
{
public:
    SearchArgumentBuilder();

    SearchArgumentBuilder & startOr();
    SearchArgumentBuilder & startAnd();
    SearchArgumentBuilder & startNot();
    SearchArgumentBuilder & end();

    SearchArgumentBuilder & literal(TruthValue value);
    SearchArgumentBuilder & lessThan(UInt64 column_id, PredicateDataType type, Literal value);
    SearchArgumentBuilder & lessThanEquals(UInt64 column_id, PredicateDataType type, Literal value);
    SearchArgumentBuilder & equals(UInt64 column_id, PredicateDataType type, Literal value, bool skip_bloom_filter = false);
    SearchArgumentBuilder & nullSafeEquals(UInt64 column_id, PredicateDataType type, Literal value);
    SearchArgumentBuilder & in(
        UInt64 column_id, PredicateDataType type, const VectorWithMemoryTracking<Literal> & values, bool skip_bloom_filter = false);
    SearchArgumentBuilder & isNull(UInt64 column_id, PredicateDataType type);
    SearchArgumentBuilder & between(UInt64 column_id, PredicateDataType type, Literal lower, Literal upper);

    std::unique_ptr<SearchArgument> build();

private:
    SearchArgumentBuilder & start(UInt8 op);
    SearchArgumentBuilder & addLeaf(PredicateLeaf leaf);

    VectorWithMemoryTracking<ExpressionTreePtr> stack;
    ExpressionTreePtr root;
    VectorWithMemoryTracking<PredicateLeaf> leaves;
};

/// A bloom filter of a row group (or a stripe), from the BLOOM_FILTER_UTF8 stream.
class BloomFilter
{
public:
    explicit BloomFilter(const Proto::BloomFilter & proto);

    [[nodiscard]] bool testLong(Int64 value) const;
    [[nodiscard]] bool testDouble(double value) const;
    bool testBytes(const char * data, size_t size) const;

private:
    [[nodiscard]] bool testHash(Int64 hash) const;

    UInt32 num_hash_functions;
    VectorWithMemoryTracking<UInt64> bits;
};

}
