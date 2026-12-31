#include "config.h"

#if USE_DRAIN3

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/FactoryHelpers.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <base/sort.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/StringUtils.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/UTF8Helpers.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/iota.h>

#include <boost/algorithm/string/replace.hpp>

#include <drain3.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TOO_LARGE_ARRAY_SIZE;
    extern const int TOO_LARGE_STRING_SIZE;
    extern const int TOO_MANY_ARGUMENTS_FOR_FUNCTION;
}

namespace Setting
{
    extern const SettingsBool enable_drain_patterns_function;
}

namespace
{

/// U+10FFFF. Stands for the variable parts in the miner and in the states, and is shown as `<*>` in the result. The miner
/// splits the patterns into tokens again when states are merged, and the delimiters, which are ASCII, cannot split it.
constexpr std::string_view placeholder = "\xF4\x8F\xBF\xBF";
constexpr std::string_view placeholder_in_result = "<*>";
constexpr std::string_view replacement_character = "\xEF\xBF\xBD";

/// The miner stores 32-bit offsets, and the memory for a message is a multiple of its size.
constexpr size_t max_message_size = 64 * 1024;
/// A pattern can be longer than its messages: a placeholder takes 4 bytes, an invalid byte becomes a 3-byte character.
constexpr size_t max_pattern_size = 4 * max_message_size;

constexpr UInt64 max_max_patterns = 10000;
/// A frequent pattern needs many rows to collect its count, so a state keeps more patterns than a small `max_patterns` asks for.
constexpr UInt64 min_patterns_in_state = 1000;
/// The number of ASCII characters.
constexpr size_t max_extra_delimiters_size = 128;
constexpr UInt64 min_depth = 3;
constexpr UInt64 max_depth = 16;

struct DrainPatternsParameters
{
    UInt64 max_patterns = 1000;
    Float64 similarity_threshold = 0.4;
    String extra_delimiters;
    UInt64 depth = 4;
};

struct DrainDeleter
{
    void operator()(Drain3Miner * miner) const { drain3_free(miner); }
};

struct DrainPatternsData
{
    struct Entry
    {
        /// Empty while `drain` exists: the text is in the miner then.
        StringWithMemoryTracking pattern;
        UInt64 count = 0;
        StringWithMemoryTracking sample;
    };

    /// In the order of creation, which the miner uses to choose between equally similar templates.
    VectorWithMemoryTracking<Entry> entries;

    /// Its template `i` belongs to `entries[i]`. Created only when a message or a pattern has to be matched.
    std::unique_ptr<Drain3Miner, DrainDeleter> drain;
};

std::string_view truncateMessage(std::string_view message)
{
    if (message.size() <= max_message_size)
        return message;

    /// Do not cut a character: it has at most three continuation bytes.
    size_t size = max_message_size;
    for (size_t i = 0; i < 3 && UTF8::isContinuationOctet(static_cast<UInt8>(message[size])); ++i)
        --size;
    return message.substr(0, size);
}

class AggregateFunctionDrainPatterns final : public IAggregateFunctionDataHelper<DrainPatternsData, AggregateFunctionDrainPatterns>
{
private:
    using Entry = DrainPatternsData::Entry;

    const DrainPatternsParameters params;
    const UInt64 max_patterns_in_state;

    static std::string_view getPattern(const Data & state, size_t index)
    {
        if (!state.drain)
            return state.entries[index].pattern;

        const uint8_t * data = nullptr;
        size_t size = 0;
        if (drain3_get_template(state.drain.get(), index, &data, &size) != 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no template {} in the Drain miner", index);
        return {reinterpret_cast<const char *>(data), size};
    }

    static void addTemplate(Data & state, std::string_view text, UInt64 count, std::string_view sample)
    {
        uint8_t template_changed = 0;
        const int64_t index
            = drain3_train(state.drain.get(), reinterpret_cast<const uint8_t *>(text.data()), text.size(), &template_changed);

        if (index < 0 || static_cast<size_t>(index) > state.entries.size())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "The Drain miner returned template {}, there are {} templates", index, state.entries.size());

        if (static_cast<size_t>(index) == state.entries.size())
        {
            auto & entry = state.entries.emplace_back();
            entry.count = count;
            entry.sample.assign(sample);
        }
        else
        {
            state.entries[index].count += count;
        }

        /// The memory that Rust allocates is accounted, but the allocation cannot throw. The miner grows only here.
        if (template_changed)
        {
            CurrentMemoryTracker::check();

            /// Only a damaged state gets here: a pattern of real messages has at most three times `max_message_size` bytes.
            const size_t pattern_size = getPattern(state, index).size();
            if (pattern_size > max_pattern_size)
                throw Exception(
                    ErrorCodes::TOO_LARGE_STRING_SIZE,
                    "The state of aggregate function drainPatterns is damaged: a pattern has {} bytes, the maximum is {}",
                    pattern_size,
                    max_pattern_size);
        }
    }

    void ensureDrain(Data & state) const
    {
        if (state.drain)
            return;

        state.drain.reset(drain3_create(
            params.similarity_threshold,
            static_cast<uint32_t>(params.depth),
            reinterpret_cast<const uint8_t *>(params.extra_delimiters.data()),
            params.extra_delimiters.size(),
            reinterpret_cast<const uint8_t *>(placeholder.data()),
            placeholder.size()));
        if (!state.drain)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot create a Drain miner");

        const auto entries = std::exchange(state.entries, {});
        for (const auto & entry : entries)
            addTemplate(state, entry.pattern, entry.count, entry.sample);
    }

    /// Indexes of the `limit` entries with the largest counts, the largest first.
    static VectorWithMemoryTracking<size_t> getMostFrequent(const Data & state, size_t limit)
    {
        VectorWithMemoryTracking<size_t> indexes(state.entries.size());
        iota(indexes.data(), indexes.size(), size_t(0));

        const size_t size = std::min(indexes.size(), limit);
        ::partial_sort(indexes.begin(), indexes.begin() + size, indexes.end(), [&](size_t lhs, size_t rhs)
        {
            const UInt64 lhs_count = state.entries[lhs].count;
            const UInt64 rhs_count = state.entries[rhs].count;
            if (lhs_count != rhs_count)
                return lhs_count > rhs_count;
            return getPattern(state, lhs) < getPattern(state, rhs);
        });
        indexes.resize(size);
        return indexes;
    }

    /// The miner cannot remove a template, so it is dropped, and the next message creates it again from the entries that are left.
    void trimIfNeeded(Data & state) const
    {
        if (state.entries.size() < 2 * max_patterns_in_state)
            return;

        auto indexes = getMostFrequent(state, max_patterns_in_state);
        ::sort(indexes.begin(), indexes.end());

        VectorWithMemoryTracking<Entry> entries;
        entries.reserve(indexes.size());
        for (size_t index : indexes)
        {
            auto & entry = entries.emplace_back();
            entry.pattern.assign(getPattern(state, index));
            entry.count = state.entries[index].count;
            entry.sample = std::move(state.entries[index].sample);
        }
        state.entries = std::move(entries);
        state.drain.reset();
    }

    void checkEnabled(const Settings & settings) const
    {
        if (!settings[Setting::enable_drain_patterns_function])
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "Aggregate function {} is experimental. Set `enable_drain_patterns_function` to enable it",
                getName());
    }

    static DataTypePtr createResultType()
    {
        auto string_type = make_intrusive<DataTypeString>();
        return make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(
            DataTypes{string_type, make_intrusive<DataTypeUInt64>(), string_type}, Strings{"pattern", "count", "sample"}));
    }

public:
    AggregateFunctionDrainPatterns(const DataTypes & argument_types_, const Array & parameters_, DrainPatternsParameters params_)
        : IAggregateFunctionDataHelper(argument_types_, parameters_, createResultType())
        , params(std::move(params_))
        , max_patterns_in_state(std::max(params.max_patterns, min_patterns_in_state))
    {
    }

    String getName() const override { return "drainPatterns"; }

    void checkAllowedBySettings(const Settings & settings) const override { checkEnabled(settings); }

    /// Merging runs the miner too.
    void checkMergeAllowedBySettings(const Settings & settings) const override { checkEnabled(settings); }

    bool allocatesMemoryInArena() const override { return false; }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena *) const override
    {
        Data & state = data(place);
        const auto message = truncateMessage(assert_cast<const ColumnString &>(*columns[0]).getDataAt(row_num));

        ensureDrain(state);
        if (message.contains(placeholder))
            addTemplate(state, boost::replace_all_copy(String(message), placeholder, replacement_character), 1, message);
        else
            addTemplate(state, message, 1, message);
        trimIfNeeded(state);
    }

    /// The inherited one adds the default rows last, and the order of the rows matters here.
    void addBatchSparseSinglePlace(
        size_t row_begin, size_t row_end, AggregateDataPtr __restrict place, const IColumn ** columns, Arena * arena) const override
    {
        const auto & column_sparse = assert_cast<const ColumnSparse &>(*columns[0]);
        const auto * values = &column_sparse.getValuesColumn();
        auto offset_it = column_sparse.getIterator(row_begin);

        for (size_t row = row_begin; row < row_end; ++row, ++offset_it)
            add(place, &values, offset_it.getValueIndex(), arena);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        Data & state = data(place);
        const Data & rhs_state = data(rhs);
        const size_t rhs_size = rhs_state.entries.size();

        if (state.entries.empty())
        {
            state.entries = rhs_state.entries;
            for (size_t i = 0; i < rhs_size; ++i)
                state.entries[i].pattern.assign(getPattern(rhs_state, i));
            return;
        }

        for (size_t i = 0; i < rhs_size; ++i)
        {
            const auto & entry = rhs_state.entries[i];
            ensureDrain(state);
            addTemplate(state, getPattern(rhs_state, i), entry.count, entry.sample);
            trimIfNeeded(state);
        }
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        const Data & state = data(place);

        writeVarUInt(state.entries.size(), buf);
        for (size_t i = 0; i < state.entries.size(); ++i)
        {
            writeStringBinary(getPattern(state, i), buf);
            writeVarUInt(state.entries[i].count, buf);
            writeStringBinary(std::string_view(state.entries[i].sample), buf);
        }
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena *) const override
    {
        Data & state = data(place);

        size_t size = 0;
        readVarUInt(size, buf);
        if (size > 2 * max_patterns_in_state)
            throw Exception(
                ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                "Too many patterns in the state of aggregate function {}: {}, the maximum is {}",
                getName(),
                size,
                2 * max_patterns_in_state);

        for (size_t i = 0; i < size; ++i)
        {
            auto & entry = state.entries.emplace_back();
            readStringBinary(entry.pattern, buf, max_pattern_size);
            readVarUInt(entry.count, buf);
            readStringBinary(entry.sample, buf, max_message_size);
        }
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        const Data & state = data(place);
        auto & array_to = assert_cast<ColumnArray &>(to);
        auto & tuple_to = assert_cast<ColumnTuple &>(array_to.getData());
        auto & patterns_to = assert_cast<ColumnString &>(tuple_to.getColumn(0));
        auto & counts_to = assert_cast<ColumnUInt64 &>(tuple_to.getColumn(1));
        auto & samples_to = assert_cast<ColumnString &>(tuple_to.getColumn(2));

        const auto indexes = getMostFrequent(state, params.max_patterns);
        for (size_t index : indexes)
        {
            const auto & entry = state.entries[index];
            const auto pattern = boost::replace_all_copy(String(getPattern(state, index)), placeholder, placeholder_in_result);
            patterns_to.insertData(pattern.data(), pattern.size());
            counts_to.insertValue(entry.count);
            samples_to.insertData(entry.sample.data(), entry.sample.size());
        }

        auto & offsets_to = array_to.getOffsets();
        offsets_to.push_back(offsets_to.back() + indexes.size());
    }
};

UInt64 getUInt64Parameter(const String & function_name, const String & parameter_name, const Field & field, UInt64 min, UInt64 max)
{
    if (field.getType() != Field::Types::UInt64 || field.safeGet<UInt64>() < min || field.safeGet<UInt64>() > max)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Parameter `{}` of aggregate function {} must be an integer from {} to {}, got {}",
            parameter_name,
            function_name,
            min,
            max,
            field.dump());
    return field.safeGet<UInt64>();
}

Float64 getSimilarityThreshold(const String & function_name, const Field & field)
{
    Float64 value = -1;
    if (field.getType() == Field::Types::Float64)
        value = field.safeGet<Float64>();
    else if (field.getType() == Field::Types::UInt64)
        value = static_cast<Float64>(field.safeGet<UInt64>());

    if (!(value >= 0 && value <= 1))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Parameter `similarity_threshold` of aggregate function {} must be a number from 0 to 1, got {}",
            function_name,
            field.dump());
    return value;
}

String getExtraDelimiters(const String & function_name, const Field & field)
{
    const bool is_valid = field.getType() == Field::Types::String
        && isAllASCII(reinterpret_cast<const UInt8 *>(field.safeGet<String>().data()), field.safeGet<String>().size());
    if (!is_valid)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Parameter `extra_delimiters` of aggregate function {} must be a string of ASCII characters, got {}",
            function_name,
            field.dump());

    const auto & delimiters = field.safeGet<String>();
    if (delimiters.size() > max_extra_delimiters_size)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Parameter `extra_delimiters` of aggregate function {} must be a string of at most {} characters, got {} characters",
            function_name,
            max_extra_delimiters_size,
            delimiters.size());
    return delimiters;
}

AggregateFunctionPtr createAggregateFunctionDrainPatterns(
    const String & name, const DataTypes & argument_types, const Array & parameters, const Settings *)
{
    assertUnary(name, argument_types);
    if (!isString(argument_types[0]))
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Illegal type {} of the argument of aggregate function {}, expected String",
            argument_types[0]->getName(),
            name);

    if (parameters.size() > 4)
        throw Exception(
            ErrorCodes::TOO_MANY_ARGUMENTS_FOR_FUNCTION,
            "Aggregate function {} takes at most 4 parameters, got {}",
            name,
            parameters.size());

    DrainPatternsParameters params;
    if (!parameters.empty())
        params.max_patterns = getUInt64Parameter(name, "max_patterns", parameters[0], 1, max_max_patterns);
    if (parameters.size() > 1)
        params.similarity_threshold = getSimilarityThreshold(name, parameters[1]);
    if (parameters.size() > 2)
        params.extra_delimiters = getExtraDelimiters(name, parameters[2]);
    if (parameters.size() > 3)
        params.depth = getUInt64Parameter(name, "depth", parameters[3], min_depth, max_depth);

    return std::make_shared<AggregateFunctionDrainPatterns>(argument_types, parameters, std::move(params));
}

}

void registerAggregateFunctionDrainPatterns(AggregateFunctionFactory & factory);
void registerAggregateFunctionDrainPatterns(AggregateFunctionFactory & factory)
{
    FunctionDocumentation::Description description = R"(
Finds patterns in log messages with the [Drain](https://github.com/logpai/Drain3) algorithm.

The function groups similar messages.
For each group it returns the pattern, the number of messages, and one of the messages as a sample.
The parts of the messages that vary are shown as `<*>` in the pattern.

<Note>
This function is experimental.
Enable it with `SET enable_drain_patterns_function = 1`.
</Note>

Good to know:

- Messages are split into tokens by whitespace and by the characters of `extra_delimiters`. In a pattern, the tokens are joined by single spaces.
- Only messages with the same number of tokens can share a pattern.
- The result depends on the order of the rows. It can differ between two runs of the same query.
- The function keeps at least 1000 patterns while it reads the rows. If there are more, the patterns that are the rarest so far are dropped together with their counts. The counts can then add up to less than the number of rows.
- Only the first 64 KiB of a message are used.
- Any message of the group can be returned as the sample.
)";
    FunctionDocumentation::Syntax syntax
        = "drainPatterns([max_patterns[, similarity_threshold[, extra_delimiters[, depth]]]])(message)";
    FunctionDocumentation::Parameters parameters = {
        {"max_patterns", "Optional. The maximum number of patterns to return, from 1 to 10000. Default value: 1000.", {"UInt64"}},
        {"similarity_threshold", "Optional. The share of equal tokens that a message needs to join a pattern, from 0 to 1. A higher value gives more patterns, and more specific ones. Default value: 0.4.", {"Float64"}},
        {"extra_delimiters", "Optional. ASCII characters that split tokens in addition to whitespace, for example `'=,'`. At most 128 characters. They are not shown in the patterns. Default value: an empty string.", {"String"}},
        {"depth", "Optional. The depth of the prefix tree of the algorithm, from 3 to 16. The first `depth - 3` tokens of a message select a branch of the tree, so messages with different words there usually get different patterns. Default value: 4.", {"UInt64"}},
    };
    FunctionDocumentation::Arguments arguments = {{"message", "The log message.", {"String"}}};
    FunctionDocumentation::ReturnedValue returned_value
        = {"Returns the patterns, the most frequent first.", {"Array(Tuple(pattern String, count UInt64, sample String))"}};
    FunctionDocumentation::Examples examples = {{
        "Patterns of log messages",
        R"(
SET enable_drain_patterns_function = 1;

SELECT pattern, count, sample
FROM
(
    SELECT arrayJoin(drainPatterns(message)) AS p, p.pattern AS pattern, p.count AS count, p.sample AS sample
    FROM VALUES('message String',
        'Connected to 10.0.0.1 in 5 ms',
        'Connected to 10.0.0.2 in 17 ms',
        'User alice logged in',
        'Connected to 10.0.0.1 in 6 ms',
        'User bob logged in')
);
        )",
        R"(
┌─pattern────────────────────┬─count─┬─sample────────────────────────┐
│ Connected to <*> in <*> ms │     3 │ Connected to 10.0.0.1 in 5 ms │
│ User <*> logged in         │     2 │ User alice logged in          │
└────────────────────────────┴───────┴───────────────────────────────┘
        )",
    }};
    FunctionDocumentation::IntroducedIn introduced_in = {27, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation = {description, syntax, arguments, parameters, returned_value, examples, introduced_in, category};

    factory.registerFunction("drainPatterns", {createAggregateFunctionDrainPatterns, documentation, {.is_order_dependent = true}});
}

}

#endif
