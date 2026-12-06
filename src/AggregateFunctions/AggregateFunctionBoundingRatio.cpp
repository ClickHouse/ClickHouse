#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/FactoryHelpers.h>

#include <DataTypes/DataTypesNumber.h>
#include <Columns/ColumnsNumber.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <Common/transformEndianness.h>


namespace DB
{
struct Settings;

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int BAD_ARGUMENTS;
}

namespace
{

/** Tracks the leftmost and rightmost (x, y) data points.
  */
struct AggregateFunctionBoundingRatioData
{
    struct Point
    {
        Float64 x;
        Float64 y;
    };

    bool empty = true;
    Point left{};
    Point right{};

    void add(Float64 x, Float64 y)
    {
        Point point{x, y};

        if (empty)
        {
            left = point;
            right = point;
            empty = false;
        }
        else if (point.x < left.x)
        {
            left = point;
        }
        else if (point.x > right.x)
        {
            right = point;
        }
    }

    void merge(const AggregateFunctionBoundingRatioData & other)
    {
        if (empty)
        {
            *this = other;
        }
        else if (other.empty)
        {
            // if other.empty = true, other.x/other.y may be uninitialized values,
            // so don't use them to update this->state
        }
        else
        {
            if (other.left.x < left.x)
                left = other.left;
            if (other.right.x > right.x)
                right = other.right;
        }
    }

    void serialize(WriteBuffer & buf) const;
    void deserialize(ReadBuffer & buf);
};

template <std::endian endian>
inline void transformEndianness(AggregateFunctionBoundingRatioData::Point & p)
{
    DB::transformEndianness<endian>(p.x);
    DB::transformEndianness<endian>(p.y);
}

void AggregateFunctionBoundingRatioData::serialize(WriteBuffer & buf) const
{
    writeBinaryLittleEndian(empty, buf);

    if (!empty)
    {
        writeBinaryLittleEndian(left, buf);
        writeBinaryLittleEndian(right, buf);
    }
}

void AggregateFunctionBoundingRatioData::deserialize(ReadBuffer & buf)
{
    readBinaryLittleEndian(empty, buf);

    if (!empty)
    {
        readBinaryLittleEndian(left, buf);
        readBinaryLittleEndian(right, buf);
    }
}

inline void writeBinary(const AggregateFunctionBoundingRatioData::Point & p, WriteBuffer & buf)
{
    writePODBinary(p, buf);
}

inline void readBinary(AggregateFunctionBoundingRatioData::Point & p, ReadBuffer & buf)
{
    readPODBinary(p, buf);
}


class AggregateFunctionBoundingRatio final : public IAggregateFunctionDataHelper<AggregateFunctionBoundingRatioData, AggregateFunctionBoundingRatio>
{
private:
    /** Calculates the slope of a line between leftmost and rightmost data points.
      * (y2 - y1) / (x2 - x1)
      */
    static Float64 NO_SANITIZE_UNDEFINED getBoundingRatio(const AggregateFunctionBoundingRatioData & data)
    {
        if (data.empty)
            return std::numeric_limits<Float64>::quiet_NaN();

        return (data.right.y - data.left.y) / (data.right.x - data.left.x);
    }

public:
    String getName() const override
    {
        return "boundingRatio";
    }

    explicit AggregateFunctionBoundingRatio(const DataTypes & arguments)
        : IAggregateFunctionDataHelper<AggregateFunctionBoundingRatioData, AggregateFunctionBoundingRatio>(arguments, {}, std::make_shared<DataTypeFloat64>())
    {
        const auto * x_arg = arguments.at(0).get();
        const auto * y_arg = arguments.at(1).get();

        if (!x_arg->isValueRepresentedByNumber() || !y_arg->isValueRepresentedByNumber())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Illegal types of arguments of aggregate function {}, must have number representation.",
                            getName());
    }

    bool allocatesMemoryInArena() const override { return false; }

    AggregateFunctionRowSelection getRowSelection() const override
    {
        return {.kind = AggregateFunctionRowSelection::Kind::DistinctRows};
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, const size_t row_num, Arena *) const override
    {
        /// NOTE Slightly inefficient.
        const auto x = columns[0]->getFloat64(row_num);
        const auto y = columns[1]->getFloat64(row_num);
        data(place).add(x, y);
    }

    /// `add` makes two virtual calls per row. Instead, convert the arguments to Float64 in chunks,
    /// dispatching on the column type once per chunk.
    void addBatchSinglePlace(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** __restrict columns,
        Arena * arena,
        ssize_t if_argument_pos) const override
    {
        if (if_argument_pos >= 0)
        {
            IAggregateFunctionDataHelper::addBatchSinglePlace(row_begin, row_end, place, columns, arena, if_argument_pos);
            return;
        }

        constexpr size_t chunk_size = 256;
        Float64 xs[chunk_size];
        Float64 ys[chunk_size];
        /// A local copy, which the compiler can keep in registers: it can't prove that `place` doesn't alias the buffers.
        AggregateFunctionBoundingRatioData state = data(place);
        for (size_t chunk_begin = row_begin; chunk_begin < row_end; chunk_begin += chunk_size)
        {
            const size_t chunk_end = std::min(chunk_begin + chunk_size, row_end);
            convertToFloat64(*columns[0], chunk_begin, chunk_end, xs);
            convertToFloat64(*columns[1], chunk_begin, chunk_end, ys);
            for (size_t i = 0; i < chunk_end - chunk_begin; ++i)
                state.add(xs[i], ys[i]);
        }
        data(place) = state;
    }

    /// The same values as `IColumn::getFloat64`.
    static void convertToFloat64(const IColumn & column, size_t begin, size_t end, Float64 * out)
    {
        auto try_convert = [&]<typename T>(std::type_identity<T>)
        {
            const auto * typed = typeid_cast<const ColumnVector<T> *>(&column);
            if (!typed)
                return false;
            const auto & values = typed->getData();
            for (size_t i = begin; i < end; ++i)
                out[i - begin] = static_cast<Float64>(values[i]);
            return true;
        };

        if (try_convert(std::type_identity<UInt8>{}) || try_convert(std::type_identity<UInt16>{})
            || try_convert(std::type_identity<UInt32>{}) || try_convert(std::type_identity<UInt64>{})
            || try_convert(std::type_identity<Int8>{}) || try_convert(std::type_identity<Int16>{})
            || try_convert(std::type_identity<Int32>{}) || try_convert(std::type_identity<Int64>{})
            || try_convert(std::type_identity<Float32>{}) || try_convert(std::type_identity<Float64>{}))
            return;

        for (size_t i = begin; i < end; ++i)
            out[i - begin] = column.getFloat64(i);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        data(place).merge(data(rhs));
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        data(place).serialize(buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena *) const override
    {
        data(place).deserialize(buf);
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        assert_cast<ColumnFloat64 &>(to).getData().push_back(getBoundingRatio(data(place)));
    }
};


AggregateFunctionPtr createAggregateFunctionRate(const std::string & name, const DataTypes & argument_types, const Array & parameters, const Settings *)
{
    assertNoParameters(name, parameters);
    assertBinary(name, argument_types);

    if (argument_types.size() < 2)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                        "Aggregate function {} requires at least two arguments",
                        name);

    return std::make_shared<AggregateFunctionBoundingRatio>(argument_types);
}

}

void registerAggregateFunctionRate(AggregateFunctionFactory & factory);
void registerAggregateFunctionRate(AggregateFunctionFactory & factory)
{
    FunctionDocumentation::Description description = R"(
Calculates the slope between the leftmost and rightmost points across a group of values.
    )";
    FunctionDocumentation::Syntax syntax = "boundingRatio(x, y)";
    FunctionDocumentation::Arguments arguments = {
        {"x", "X-coordinate values.", {"(U)Int*", "Float*", "Decimal"}},
        {"y", "Y-coordinate values.", {"(U)Int*", "Float*", "Decimal"}}
    };
    FunctionDocumentation::Parameters parameters = {};
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the slope of the line between the leftmost and rightmost points, otherwise returns `NaN` if the data is empty.", {"Float64"}};
    FunctionDocumentation::Examples examples = {
    {
        "Sample data",
        R"(
SELECT
    number,
    number * 1.5
FROM numbers(10)
        )",
        R"(
┌─number─┬─multiply(number, 1.5)─┐
│      0 │                     0 │
│      1 │                   1.5 │
│      2 │                     3 │
│      3 │                   4.5 │
│      4 │                     6 │
│      5 │                   7.5 │
│      6 │                     9 │
│      7 │                  10.5 │
│      8 │                    12 │
│      9 │                  13.5 │
└────────┴───────────────────────┘
        )"
    },
    {
        "Usage example",
        R"(
SELECT boundingRatio(number, number * 1.5)
FROM numbers(10)
        )",
        R"(
┌─boundingRatio(number, multiply(number, 1.5))─┐
│                                          1.5 │
└──────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::Category category = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
    FunctionDocumentation documentation = {description, syntax, arguments, parameters, returned_value, examples, introduced_in, category};
    factory.registerFunction("boundingRatio", {createAggregateFunctionRate, documentation});
}

}
