#pragma once

#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/getLeastSupertype.h>
#include <Core/Settings.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionResultSetting.h>
#include <Functions/GatherUtils/GatherUtils.h>
#include <Functions/GatherUtils/Sources.h>
#include <Functions/IFunction.h>
#include <Interpreters/castColumn.h>
#include <Common/StringSearcher.h>
#include <Common/UTF8Helpers.h>

#include <optional>
#include <ranges>

namespace DB
{
namespace Setting
{
    extern const SettingsTimezone session_timezone;
}

using namespace GatherUtils;

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int LOGICAL_ERROR;
}

struct NameStartsWith
{
    static constexpr auto name = "startsWith";
    static constexpr auto is_utf8 = false;
    static constexpr auto is_case_insensitive = false;
    static constexpr auto is_starts_with = true;
};
struct NameStartsWithCaseInsensitive
{
    static constexpr auto name = "startsWithCaseInsensitive";
    static constexpr auto is_utf8 = false;
    static constexpr auto is_case_insensitive = true;
    static constexpr auto is_starts_with = true;
};
struct NameEndsWith
{
    static constexpr auto name = "endsWith";
    static constexpr auto is_utf8 = false;
    static constexpr auto is_case_insensitive = false;
    static constexpr auto is_starts_with = false;
};
struct NameEndsWithCaseInsensitive
{
    static constexpr auto name = "endsWithCaseInsensitive";
    static constexpr auto is_utf8 = false;
    static constexpr auto is_case_insensitive = true;
    static constexpr auto is_starts_with = false;
};

struct NameStartsWithUTF8
{
    static constexpr auto name = "startsWithUTF8";
    static constexpr auto is_utf8 = true;
    static constexpr auto is_case_insensitive = false;
    static constexpr auto is_starts_with = true;
};
struct NameStartsWithCaseInsensitiveUTF8
{
    static constexpr auto name = "startsWithCaseInsensitiveUTF8";
    static constexpr auto is_utf8 = true;
    static constexpr auto is_case_insensitive = true;
    static constexpr auto is_starts_with = true;
};

struct NameEndsWithUTF8
{
    static constexpr auto name = "endsWithUTF8";
    static constexpr auto is_utf8 = true;
    static constexpr auto is_case_insensitive = false;
    static constexpr auto is_starts_with = false;
};
struct NameEndsWithCaseInsensitiveUTF8
{
    static constexpr auto name = "endsWithCaseInsensitiveUTF8";
    static constexpr auto is_utf8 = true;
    static constexpr auto is_case_insensitive = true;
    static constexpr auto is_starts_with = false;
};

template <typename Name>
class FunctionStartsEndsWith final : public IFunction
{
public:
    static constexpr auto name = Name::name;
    /// `session_timezone`: arrays are compared as their common type, e.g. a `DateTime64` of a `Date32` and a `DateTime`.
    static constexpr FunctionResultSetting result_settings[] = {Setting::session_timezone};

    [[nodiscard]] bool resultDependsOnSetting(
        const FunctionResultSetting & setting, const DataTypes & arguments, const DataTypePtr & /*result_type*/) const override
    {
        if (arguments.size() != 2 || !isArray(arguments[0]))
            return false;
        auto common_type = tryGetLeastSupertype(arguments);
        return !common_type || commonTypeResultDependsOnSetting(setting, arguments, common_type);
    }
    static constexpr auto is_utf8 = Name::is_utf8;
    static constexpr bool is_case_insensitive = Name::is_case_insensitive;

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionStartsEndsWith<Name>>(); }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override
    {
        return true;
    }

    [[nodiscard]] bool isBooleanValued() const override { return true; }

    /// Comparing strings cannot throw, while the `Array` form converts both arguments to a common type, which can.
    [[nodiscard]] std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & arguments) const override
    {
        if (arguments.size() == 2 && isStringOrFixedString(removeLowCardinalityAndNullable(arguments[0].type))
            && isStringOrFixedString(removeLowCardinalityAndNullable(arguments[1].type)))
            return false;
        return {};
    }

    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        return 2;
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override
    {
        return true;
    }

    [[nodiscard]] String getSignatureString() const override
    {
        if constexpr (is_utf8)
            return
                "(String, String) -> UInt8"
                " OR (Array, Array) -> UInt8";
        else
            return
                "(StringOrFixedString, StringOrFixedString) -> UInt8"
                " OR (Array, Array) -> UInt8";
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeUInt8>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        auto data_type = arguments[0].type;

        if (!is_utf8 && isStringOrFixedString(*data_type))
            return executeImplString(arguments, {}, input_rows_count);
        if (is_utf8 && isString(*data_type))
            return executeImplStringUTF8(arguments, {}, input_rows_count);
        if (isArray(data_type))
            return executeImplArray(arguments, {}, input_rows_count);
        return {};
    }

private:
    [[nodiscard]] ColumnPtr executeImplArray(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const
    {
        DataTypePtr common_type
            = getLeastSupertype(DataTypes{std::from_range_t{}, arguments | std::views::transform([](auto & arg) { return arg.type; })});

        Columns preprocessed_columns(2);
        for (size_t i = 0; i < 2; ++i)
            preprocessed_columns[i] = castColumn(arguments[i], common_type);

        VectorWithMemoryTracking<std::unique_ptr<GatherUtils::IArraySource>> sources;
        for (auto & argument_column : preprocessed_columns)
        {
            bool is_const = false;

            if (const auto * argument_column_const = typeid_cast<const ColumnConst *>(argument_column.get()))
            {
                is_const = true;
                argument_column = argument_column_const->getDataColumnPtr();
            }

            if (const auto * argument_column_array = typeid_cast<const ColumnArray *>(argument_column.get()))
                sources.emplace_back(GatherUtils::createArraySource(*argument_column_array, is_const, input_rows_count));
            else
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Arguments for function {} must be arrays.", getName());
        }

        auto result_column = ColumnUInt8::create(input_rows_count);
        auto * result_column_ptr = typeid_cast<ColumnUInt8 *>(result_column.get());

        if constexpr (Name::is_starts_with)
            GatherUtils::sliceHas(*sources[0], *sources[1], GatherUtils::ArraySearchType::StartsWith, *result_column_ptr);
        else
            GatherUtils::sliceHas(*sources[0], *sources[1], GatherUtils::ArraySearchType::EndsWith, *result_column_ptr);

        return result_column;
    }

    [[nodiscard]] ColumnPtr executeImplString(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const
    {
        const IColumn * haystack_column = arguments[0].column.get();
        const IColumn * needle_column = arguments[1].column.get();

        auto col_res = ColumnVector<UInt8>::create();
        typename ColumnVector<UInt8>::Container & vec_res = col_res->getData();

        vec_res.resize(input_rows_count);
        if (const ColumnString * haystack = checkAndGetColumn<ColumnString>(haystack_column))
            dispatch<StringSource>(StringSource(*haystack), needle_column, vec_res);
        else if (const ColumnFixedString * haystack_fixed = checkAndGetColumn<ColumnFixedString>(haystack_column))
            dispatch<FixedStringSource>(FixedStringSource(*haystack_fixed), needle_column, vec_res);
        else if (const ColumnConst * haystack_const = checkAndGetColumnConst<ColumnString>(haystack_column))
            dispatch<ConstSource<StringSource>>(ConstSource<StringSource>(*haystack_const), needle_column, vec_res);
        else if (const ColumnConst * haystack_const_fixed = checkAndGetColumnConst<ColumnFixedString>(haystack_column))
            dispatch<ConstSource<FixedStringSource>>(ConstSource<FixedStringSource>(*haystack_const_fixed), needle_column, vec_res);
        else
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal combination of columns as arguments of function {}", getName());

        return col_res;
    }

    [[nodiscard]] ColumnPtr executeImplStringUTF8(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const
    {
        const IColumn * haystack_column = arguments[0].column.get();
        const IColumn * needle_column = arguments[1].column.get();

        auto col_res = ColumnVector<UInt8>::create();
        typename ColumnVector<UInt8>::Container & vec_res = col_res->getData();

        vec_res.resize(input_rows_count);
        if (const ColumnString * haystack = checkAndGetColumn<ColumnString>(haystack_column))
            dispatchUTF8<UTF8StringSource>(UTF8StringSource(*haystack), needle_column, vec_res);
        else if (const ColumnConst * haystack_const = checkAndGetColumnConst<ColumnString>(haystack_column))
            dispatchUTF8<ConstSource<UTF8StringSource>>(ConstSource<UTF8StringSource>(*haystack_const), needle_column, vec_res);
        else
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal combination of columns as arguments of function {}", getName());

        return col_res;
    }


    template <typename HaystackSource>
    void dispatch(const HaystackSource & haystack_source, const IColumn * needle_column, PaddedPODArray<UInt8> & res_data) const
    {
        if (const ColumnString * needle = checkAndGetColumn<ColumnString>(needle_column))
            execute<HaystackSource, StringSource>(haystack_source, StringSource(*needle), res_data);
        else if (const ColumnFixedString * needle_fixed = checkAndGetColumn<ColumnFixedString>(needle_column))
            execute<HaystackSource, FixedStringSource>(haystack_source, FixedStringSource(*needle_fixed), res_data);
        else if (const ColumnConst * needle_const = checkAndGetColumnConst<ColumnString>(needle_column))
            execute<HaystackSource, ConstSource<StringSource>>(haystack_source, ConstSource<StringSource>(*needle_const), res_data);
        else if (const ColumnConst * needle_const_fixed = checkAndGetColumnConst<ColumnFixedString>(needle_column))
            execute<HaystackSource, ConstSource<FixedStringSource>>(haystack_source, ConstSource<FixedStringSource>(*needle_const_fixed), res_data);
        else
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal combination of columns as arguments of function {}", getName());
    }

    template <typename HaystackSource>
    void dispatchUTF8(const HaystackSource & haystack_source, const IColumn * needle_column, PaddedPODArray<UInt8> & res_data) const
    {
        if (const ColumnString * needle = checkAndGetColumn<ColumnString>(needle_column))
            execute<HaystackSource, UTF8StringSource>(haystack_source, UTF8StringSource(*needle), res_data);
        else if (const ColumnConst * needle_const = checkAndGetColumnConst<ColumnString>(needle_column))
            execute<HaystackSource, ConstSource<UTF8StringSource>>(haystack_source, ConstSource<UTF8StringSource>(*needle_const), res_data);
        else
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal combination of columns as arguments of function {}", getName());
    }

    template <typename HaystackSource, typename NeedleSource>
    static void execute(const HaystackSource & haystack_source, const NeedleSource & needle_source, PaddedPODArray<UInt8> & res_data)
    {
        if constexpr (is_case_insensitive)
            executeCaseInsensitive(haystack_source, needle_source, res_data);
        else
            executeCaseSensitive(haystack_source, needle_source, res_data);
    }

    template <typename HaystackSource, typename NeedleSource>
    requires (!is_case_insensitive)
    static void executeCaseSensitive(HaystackSource haystack_source, NeedleSource needle_source, PaddedPODArray<UInt8> & res_data)
    {
        size_t row_num = 0;

        while (!haystack_source.isEnd())
        {
            auto haystack = haystack_source.getWhole();
            auto needle = needle_source.getWhole();

            if (needle.size > haystack.size)
                res_data[row_num] = false;
            else
            {
                if constexpr (std::is_same_v<Name, NameStartsWith>) /// startsWith
                    res_data[row_num] = std::string_view(reinterpret_cast<const char *>(haystack.data), needle.size)
                        == std::string_view(reinterpret_cast<const char *>(needle.data), needle.size);
                else if constexpr (std::is_same_v<Name, NameEndsWith>) /// endsWith
                    res_data[row_num]
                        = std::string_view(reinterpret_cast<const char *>(haystack.data) + haystack.size - needle.size, needle.size)
                        == std::string_view(reinterpret_cast<const char *>(needle.data), needle.size);
                else /// startsWithUTF8 or endsWithUTF8
                {
                    auto length = UTF8::countCodePoints(needle.data, needle.size);

                    if constexpr (std::is_same_v<Name, NameStartsWithUTF8>)
                    {
                        auto slice = haystack_source.getSliceFromLeft(0, length);
                        res_data[row_num] = std::string_view(reinterpret_cast<const char *>(slice.data), slice.size)
                            == std::string_view(reinterpret_cast<const char *>(needle.data), needle.size);
                    }
                    else
                    {
                        auto slice = haystack_source.getSliceFromRight(length);
                        res_data[row_num] = std::string_view(reinterpret_cast<const char *>(slice.data), slice.size)
                            == std::string_view(reinterpret_cast<const char *>(needle.data), needle.size);
                    }
                }
            }

            haystack_source.next();
            needle_source.next();
            ++row_num;
        }
    }

    using CaseInsensitiveComparator = std::variant<
        std::unique_ptr<ASCIICaseInsensitiveStringSearcher>,
        std::unique_ptr<UTF8CaseInsensitiveStringSearcher>>;

    template <typename NeedleSource>
    requires is_case_insensitive
    static CaseInsensitiveComparator constCaseInsensitiveComparatorOf(const NeedleSource & needle_source)
    {
        if constexpr (std::is_same_v<NeedleSource, ConstSource<StringSource>> || std::is_same_v<NeedleSource, ConstSource<FixedStringSource>>)
        {
            auto needle = needle_source.getWhole();
            return std::make_unique<ASCIICaseInsensitiveStringSearcher>(needle.data, needle.size);
        }
        else if constexpr (std::is_same_v<NeedleSource, ConstSource<UTF8StringSource>>)
        {
            auto needle = needle_source.getWhole();
            return std::make_unique<UTF8CaseInsensitiveStringSearcher>(needle.data, needle.size);
        }
        return std::unique_ptr<UTF8CaseInsensitiveStringSearcher>{};
    }

    /// A case-insensitive UTF-8 match can differ from the needle in byte length, so anchor it by code points, not bytes.
    template <typename HaystackSource, typename NeedleSlice>
    static bool matchCaseInsensitiveUTF8(const HaystackSource & haystack_source, const NeedleSlice & needle, const CaseInsensitiveComparator & const_comparator)
    {
        const auto & const_searcher = std::get<std::unique_ptr<UTF8CaseInsensitiveStringSearcher>>(const_comparator);
        std::optional<UTF8CaseInsensitiveStringSearcher> row_searcher;
        if (!const_searcher)
            row_searcher.emplace(needle.data, needle.size);
        const auto & searcher = const_searcher ? *const_searcher : *row_searcher;

        auto haystack = haystack_source.getWhole();
        const UInt8 * haystack_end = haystack.data + haystack.size;
        if constexpr (Name::is_starts_with)
            return searcher.matchEnd(haystack.data, haystack_end) != nullptr;
        else
            return searcher.matchEnd(haystack_source.getSliceFromRight(UTF8::countCodePoints(needle.data, needle.size)).data, haystack_end) == haystack_end;
    }

    template <typename HaystackSource, typename NeedleSource>
    requires is_case_insensitive
    static void executeCaseInsensitive(HaystackSource haystack_source, NeedleSource needle_source, PaddedPODArray<UInt8> & res_data)
    {
        /// Pull constant needle processing out of the loop over haystack comparisons
        const CaseInsensitiveComparator const_comparator = constCaseInsensitiveComparatorOf<NeedleSource>(needle_source);

        size_t row_num = 0;

        while (!haystack_source.isEnd())
        {
            auto haystack = haystack_source.getWhole();
            auto needle = needle_source.getWhole();

            if constexpr (std::is_same_v<Name, NameStartsWithCaseInsensitiveUTF8> || std::is_same_v<Name, NameEndsWithCaseInsensitiveUTF8>)
                res_data[row_num] = matchCaseInsensitiveUTF8(haystack_source, needle, const_comparator);
            else if (needle.size > haystack.size)
                res_data[row_num] = false;
            else
            {
                /// Constant needle comparison
                if constexpr (std::is_same_v<NeedleSource, ConstSource<StringSource>>
                    || std::is_same_v<NeedleSource, ConstSource<FixedStringSource>>
                    || std::is_same_v<NeedleSource, ConstSource<UTF8StringSource>>)
                {
                    if constexpr (std::is_same_v<Name, NameStartsWithCaseInsensitive>)
                        res_data[row_num] = std::get<std::unique_ptr<ASCIICaseInsensitiveStringSearcher>>(const_comparator)->compare(haystack.data, haystack.data + haystack.size, haystack.data);
                    else if constexpr (std::is_same_v<Name, NameEndsWithCaseInsensitive>)
                        res_data[row_num] = std::get<std::unique_ptr<ASCIICaseInsensitiveStringSearcher>>(const_comparator)->compare(haystack.data + haystack.size - needle.size, haystack.data + haystack.size, haystack.data + haystack.size - needle.size);
                    else
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected function '{}'", name);
                }
                else /// Non-constant needle comparison
                {
                    if constexpr (std::is_same_v<Name, NameStartsWithCaseInsensitive>)
                        res_data[row_num] = ASCIICaseInsensitiveStringSearcher(needle.data, needle.size).compare(haystack.data, haystack.data + haystack.size, haystack.data);
                    else if constexpr (std::is_same_v<Name, NameEndsWithCaseInsensitive>)
                        res_data[row_num] = ASCIICaseInsensitiveStringSearcher(needle.data, needle.size).compare(haystack.data + haystack.size - needle.size, haystack.data + haystack.size, haystack.data + haystack.size - needle.size);
                    else
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected function '{}'", name);
                }
            }

            haystack_source.next();
            needle_source.next();
            ++row_num;
        }
    }
};
}
