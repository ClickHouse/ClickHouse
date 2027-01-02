#pragma once
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Functions/Regexps.h>
#include <Interpreters/CancellationBudget.h>
#include <Interpreters/Context.h>
#include <Core/Settings.h>

#include <memory>
#include <string>
#include <vector>


namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 regexp_max_matches_per_row;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int TOO_LARGE_ARRAY_SIZE;
}


enum class ExtractAllGroupsResultKind : uint8_t
{
    VERTICAL,
    HORIZONTAL
};


/** Match all groups of given input string with given re, return array of arrays of matches.
 *
 * Depending on `kind`, result is either grouped by group id (Horizontal) or in order of appearance (Vertical):
 *
 *  SELECT extractAllGroupsVertical('abc=111, def=222, ghi=333', '("[^"]+"|\\w+)=("[^"]+"|\\w+)')
 * =>
 *   [['abc', '111'], ['def', '222'], ['ghi', '333']]
 *
 *  SELECT extractAllGroupsHorizontal('abc=111, def=222, ghi=333', '("[^"]+"|\\w+)=("[^"]+"|\\w+)')
 * =>
 *   [['abc', 'def', 'ghi'], ['111', '222', '333']
*/
class FunctionExtractAllGroups final : public IFunction
{
    const UInt64 regexp_max_matches_per_row;
    const char * function_name;
    ExtractAllGroupsResultKind kind;

public:
    FunctionExtractAllGroups(ContextPtr context, const char * name_, ExtractAllGroupsResultKind kind_)
        : regexp_max_matches_per_row(context->getSettingsRef()[Setting::regexp_max_matches_per_row].value)
        , function_name(name_)
        , kind(kind_)
    {}

    static FunctionPtr create(ContextPtr context, const char * name, ExtractAllGroupsResultKind kind)
    {
        return std::make_shared<FunctionExtractAllGroups>(context, name, kind);
    }

    [[nodiscard]] String getName() const override { return function_name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }

    [[nodiscard]] String getSignatureString() const override
    {
        /// The regexp must be a constant: `executeImpl` reads it via
        /// `typeid_cast<const ColumnConst &>(*column_needle).getValue<String>()`,
        /// so a non-const second argument would only fail at execution.
        return "(StringOrFixedString, const StringOrFixedString) -> Array(Array(String))";
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const std::function<void()> check_cancellation = makeCancellationCheck(getName());
        CancellationBudget budget(check_cancellation);

        const ColumnPtr column_haystack = arguments[0].column;
        const ColumnPtr column_needle = arguments[1].column;

        const auto needle = typeid_cast<const ColumnConst &>(*column_needle).getValue<String>();

        if (needle.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Length of 'needle' argument must be greater than 0.");

        const OptimizedRegularExpression holder = Regexps::createRegexp<false, false, false, false>(needle);
        const size_t groups_count = Regexps::getCapturingGroupsCount(holder, needle);
        const auto & regexp = holder.getRE2();

        // Including 0-group, which is the whole regexp.
        Regexps::MatchedGroups matched_groups(groups_count + 1);

        /// A search can read past its match up to the end of the row. That is charged too, but capped per match,
        /// so that a long row with many short matches does not run the check on every match.
        constexpr size_t max_read_ahead_units = CancellationBudget::units_per_check / 64;

        ColumnArray::ColumnOffsets::MutablePtr root_offsets_col = ColumnArray::ColumnOffsets::create();
        ColumnArray::ColumnOffsets::MutablePtr nested_offsets_col = ColumnArray::ColumnOffsets::create();
        ColumnString::MutablePtr data_col = ColumnString::create();

        auto & root_offsets_data = root_offsets_col->getData();
        auto & nested_offsets_data = nested_offsets_col->getData();

        ColumnArray::Offset current_root_offset = 0;
        ColumnArray::Offset current_nested_offset = 0;

        if (kind == ExtractAllGroupsResultKind::VERTICAL)
        {
            root_offsets_data.resize(input_rows_count);
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                std::string_view current_row = column_haystack->getDataAt(i);

                // Extract all non-intersecting matches from haystack except group #0.
                // Match over the whole row, advancing the start offset, so that the characters before the current
                // position are seen as context for zero-width assertions such as `\b` and `^`.
                const auto * begin = current_row.data();
                const auto * pos = begin;
                const auto * end = begin + current_row.size();
                while (pos < end
                    && regexp->Match({begin, current_row.size()},
                        pos - begin, current_row.size(), RE2::UNANCHORED,
                        matched_groups.data(), static_cast<int>(matched_groups.size())))
                {
                    // 1 is to exclude group #0 which is whole re match.
                    for (size_t group = 1; group <= groups_count; ++group)
                        data_col->insertData(matched_groups[group].data(), matched_groups[group].size());

                    const auto * match_end = matched_groups[0].data() + matched_groups[0].size();
                    budget.chargeUnits(1 + groups_count + static_cast<size_t>(match_end - pos) / CancellationBudget::bytes_per_unit
                        + std::min(static_cast<size_t>(end - match_end) / CancellationBudget::bytes_per_unit, max_read_ahead_units));

                    /// If match is empty - it's technically Ok but we have to shift one character nevertheless
                    /// to avoid infinite loop.
                    pos = matched_groups[0].data() + std::max<size_t>(1, matched_groups[0].size());

                    current_nested_offset += groups_count;
                    nested_offsets_data.push_back(current_nested_offset);

                    ++current_root_offset;
                }

                /// The failed search scanned the rest of the row.
                if (pos < end)
                    budget.charge(end - pos);

                root_offsets_data[i] = current_root_offset;
            }
        }
        else
        {
            PODArray<std::string_view, 0> all_matches;
            /// Number of times RE matched on each row of haystack column.
            PODArray<size_t, 0> number_of_matches_per_row;

            /// We expect RE to match multiple times on each row, `* 8` is arbitrary to reduce number of re-allocations.
            all_matches.reserve(input_rows_count * groups_count * 8);
            number_of_matches_per_row.reserve(input_rows_count);

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                size_t matches_per_row = 0;

                const auto & current_row = column_haystack->getDataAt(i);

                // Extract all non-intersecting matches from haystack except group #0.
                // Match over the whole row, advancing the start offset, so that the characters before the current
                // position are seen as context for zero-width assertions such as `\b` and `^`.
                const auto * begin = current_row.data();
                const auto * pos = begin;
                const auto * end = begin + current_row.size();
                while (pos < end
                    && regexp->Match({begin, current_row.size()},
                        pos - begin, current_row.size(), RE2::UNANCHORED, matched_groups.data(),
                        static_cast<int>(matched_groups.size())))
                {
                    // 1 is to exclude group #0 which is whole re match.
                    for (size_t group = 1; group <= groups_count; ++group)
                        all_matches.push_back(matched_groups[group]);

                    ++matches_per_row;
                    /// Additional limit to fail fast on supposedly incorrect usage.
                    if (matches_per_row > regexp_max_matches_per_row)
                        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                                "Too many matches per row (> {}) in the result of function {}",
                                regexp_max_matches_per_row, getName());

                    const auto * match_end = matched_groups[0].data() + matched_groups[0].size();
                    budget.chargeUnits(1 + groups_count + static_cast<size_t>(match_end - pos) / CancellationBudget::bytes_per_unit
                        + std::min(static_cast<size_t>(end - match_end) / CancellationBudget::bytes_per_unit, max_read_ahead_units));

                    pos = matched_groups[0].data() + std::max<size_t>(1, matched_groups[0].size());
                }

                /// The failed search scanned the rest of the row.
                if (pos < end)
                    budget.charge(end - pos);

                number_of_matches_per_row.push_back(matches_per_row);
            }

            {
                size_t total_matched_groups_string_len = 0;
                for (const auto & m : all_matches)
                    total_matched_groups_string_len += m.length();

                data_col->reserve(total_matched_groups_string_len);
            }

            nested_offsets_col->reserve(matched_groups.size());
            root_offsets_col->reserve(groups_count);

            // Re-arrange `all_matches` from:
            // [
            //      "ROW 0: 1st group 1st match",
            //      "ROW 0: 2nd group 1st match",
            //      ...,
            //      "ROW 0: 1st group 2nd match",
            //      "ROW 0: 2nd group 2nd match",
            //      ...,
            //      "ROW 1: 1st group 1st match",
            //      ...
            // ]
            //
            // into column of 2D arrays:
            // [
            //      /* all matchig groups from ROW 0 of haystack column */
            //      ["ROW 0: 1st group 1st match", "ROW 0: 1st group 2nd match", ...],
            //      ["ROW 0: 2nd group 1st match", "ROW 0: 2nd group 2nd match", ...],
            //      ...
            // ],
            // [
            //      /* all matchig groups from row 1 of haystack column */
            //      ["ROW 1: 1st group 1st match", ...],
            //      ...
            // ]

            size_t row_offset = 0;
            for (const auto matches_per_row : number_of_matches_per_row)
            {
                const size_t next_row_offset = row_offset + matches_per_row * groups_count;
                const size_t row_chars_begin = data_col->getChars().size();
                for (size_t group_id = 0; group_id < groups_count; ++group_id)
                {
                    for (size_t i = row_offset + group_id; i < next_row_offset && i < all_matches.size(); i += groups_count)
                    {
                        const auto & match = all_matches[i];
                        data_col->insertData(match.data(), match.length());
                    }
                    nested_offsets_col->insertValue(data_col->size());
                }
                budget.chargeUnits(1 + (next_row_offset - row_offset) + (data_col->getChars().size() - row_chars_begin) / CancellationBudget::bytes_per_unit);
                root_offsets_col->insertValue(nested_offsets_col->size());
                row_offset = next_row_offset;
            }
        }

        ColumnArray::MutablePtr nested_array_col = ColumnArray::create(std::move(data_col), std::move(nested_offsets_col));
        ColumnArray::MutablePtr root_array_col = ColumnArray::create(std::move(nested_array_col), std::move(root_offsets_col));
        return root_array_col;
    }
};

}
