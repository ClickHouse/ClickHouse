#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionsRandom.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int TOO_LARGE_STRING_SIZE;
}

namespace
{

/* Generate random string of specified length with fully random bytes (including zero). */
class FunctionRandomString : public IFunction
{
public:
    static constexpr auto name = "randomString";

    static FunctionPtr create(ContextPtr)
    {
        return std::make_shared<FunctionRandomString>();
    }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool isVariadic() const override { return true; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(Number, [Any]) -> String";
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return std::make_shared<DataTypeString>();
    }

    [[nodiscard]] bool isDeterministic() const override { return false; }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return false; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        auto col_to = ColumnString::create();
        ColumnString::Chars & data_to = col_to->getChars();
        ColumnString::Offsets & offsets_to = col_to->getOffsets();

        if (input_rows_count == 0)
            return col_to;

        /// Fill offsets.
        offsets_to.resize(input_rows_count);
        const IColumn & length_column = *arguments[0].column;

        IColumn::Offset offset = 0;
        if (isColumnConst(length_column))
        {
            /// Avoid the two virtual calls per row of `ColumnConst::getUInt`.
            const size_t length = length_column.getUInt(0);
            if (length > (1 << 30))
                throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too large string size in function {}", getName());

            for (size_t row_num = 0; row_num < input_rows_count; ++row_num)
            {
                offset += length;
                offsets_to[row_num] = offset;
            }
        }
        else
        {
            /// The loop over the lengths is a few instructions per row, so for the usual types of the lengths
            /// they are read from the column directly: `IColumn::getUInt` is a virtual call per row.
            switch (length_column.getDataType())
            {
                case TypeIndex::UInt8: fillOffsets<UInt8>(length_column, offsets_to); break;
                case TypeIndex::UInt16: fillOffsets<UInt16>(length_column, offsets_to); break;
                case TypeIndex::UInt32: fillOffsets<UInt32>(length_column, offsets_to); break;
                case TypeIndex::UInt64: fillOffsets<UInt64>(length_column, offsets_to); break;
                case TypeIndex::Int8: fillOffsets<Int8>(length_column, offsets_to); break;
                case TypeIndex::Int16: fillOffsets<Int16>(length_column, offsets_to); break;
                case TypeIndex::Int32: fillOffsets<Int32>(length_column, offsets_to); break;
                case TypeIndex::Int64: fillOffsets<Int64>(length_column, offsets_to); break;
                default:
                {
                    for (size_t row_num = 0; row_num < input_rows_count; ++row_num)
                    {
                        size_t length = length_column.getUInt(row_num);
                        if (length > (1 << 30))
                            throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too large string size in function {}", getName());

                        offset += length;
                        offsets_to[row_num] = offset;
                    }
                }
            }
        }

        /// Fill random bytes.
        data_to.resize(offsets_to.back());
        RandImpl::execute(reinterpret_cast<char *>(data_to.data()), data_to.size());
        return col_to;
    }

private:
    /// The lengths are in a column of numbers of the type `T`.
    template <typename T>
    static void fillOffsets(const IColumn & length_column, ColumnString::Offsets & offsets_to)
    {
        const auto & lengths = assert_cast<const ColumnVector<T> &>(length_column).getData();
        const size_t rows = offsets_to.size();

        IColumn::Offset offset = 0;
        for (size_t row_num = 0; row_num < rows; ++row_num)
        {
            /// The same conversion as in `ColumnVector::getUInt`: a negative length becomes a too large one.
            const size_t length = static_cast<UInt64>(lengths[row_num]);
            if (length > (1 << 30))
                throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too large string size in function {}", name);

            offset += length;
            offsets_to[row_num] = offset;
        }
    }
};

}

REGISTER_FUNCTION(RandomString)
{
    FunctionDocumentation::Description description = R"(
Generates a random string with the specified number of characters.
The returned characters are not necessarily ASCII characters, i.e. they may not be printable.
    )";
    FunctionDocumentation::Syntax syntax = "randomString(length[, x])";
    FunctionDocumentation::Arguments arguments = {
        {"length", "Length of the string in bytes.", {"(U)Int*"}},
        {"x", "Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a string filled with random bytes.", {"String"}};
    FunctionDocumentation::Examples examples = {
        {"Usage example", "SELECT randomString(5) AS str FROM numbers(2)", R"(
���
�v6B�
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {20, 5};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::RandomNumber;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionRandomString>(documentation);
}

}
