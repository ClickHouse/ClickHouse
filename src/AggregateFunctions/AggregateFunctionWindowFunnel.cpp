#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <base/arithmeticOverflow.h>
#include <base/sort.h>
#include <AggregateFunctions/Helpers.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <base/range.h>

#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Common/assert_cast.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <array>
#include <bitset>
#include <list>


namespace DB
{
struct Settings;

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int TOO_LARGE_ARRAY_SIZE;
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
}

namespace
{

/// Whether `timestamp` is at most `window` after `first_timestamp`, as `timestamp <= first_timestamp + window`, but
/// without wrapping around for a window close to the maximum of `UInt64`. The timestamps keep their types, which can
/// be wider than `UInt64`.
template <typename First, typename Timestamp>
bool isInWindow(First first_timestamp, Timestamp timestamp, UInt64 window)
{
    return timestamp <= first_timestamp || timestamp - first_timestamp <= window;
}

constexpr size_t MAX_EVENTS = 32;


template <typename T>
void mergeEventsList(T & events_list, size_t prefix_size, bool prefix_sorted, bool suffix_sorted)
{
    /// either sort whole container or do so partially merging ranges afterwards
    if (!prefix_sorted && !suffix_sorted)
        ::stableSort(std::begin(events_list), std::end(events_list));
    else
    {
        const auto begin = std::begin(events_list);
        const auto middle = std::next(begin, prefix_size);
        const auto end = std::end(events_list);

        if (!prefix_sorted)
            ::stableSort(begin, middle);

        if (!suffix_sorted)
            ::stableSort(middle, end);

        std::inplace_merge(begin, middle, end);
    }
}

template <typename T>
struct AggregateFunctionWindowFunnelData
{
    static constexpr bool strict_once_enabled = false;

    using TimestampEvent = std::pair<T, UInt8>;
    using TimestampEvents = PODArrayWithStackMemory<TimestampEvent, 64>;

    bool sorted = true;
    TimestampEvents events_list;

    [[nodiscard]] size_t size() const
    {
        return events_list.size();
    }

    void add(T timestamp, UInt8 event)
    {
        /// Since most events should have already been sorted by timestamp.
        if (sorted && events_list.size() > 0)
        {
            if (events_list.back().first == timestamp)
                sorted = events_list.back().second <= event;
            else
                sorted = events_list.back().first <= timestamp;
        }
        events_list.emplace_back(timestamp, event);
    }

    void merge(const AggregateFunctionWindowFunnelData & other)
    {
        if (other.events_list.empty())
            return;

        const auto size = events_list.size();

        events_list.insert(std::begin(other.events_list), std::end(other.events_list));

        mergeEventsList(events_list, size, sorted, other.sorted);
        sorted = true;
    }

    void sort()
    {
        if (!sorted)
        {
            ::stableSort(std::begin(events_list), std::end(events_list));
            sorted = true;
        }
    }

    void serialize(WriteBuffer & buf) const
    {
        writeBinary(sorted, buf);
        writeBinaryLittleEndian(events_list.size(), buf);

        for (const auto & events : events_list)
        {
            writeBinaryLittleEndian(events.first, buf);
            writeBinary(events.second, buf);
        }
    }

    void deserialize(ReadBuffer & buf)
    {
        readBinary(sorted, buf);

        size_t size = 0;
        readBinaryLittleEndian(size, buf);

        if (size > 100'000'000) /// The constant is arbitrary
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too large size of the state of windowFunnel");

        events_list.clear();
        /// Reserving is only an optimization here, so it is derived from payload that already arrived.
        events_list.reserve(std::min(size, buf.available() / (sizeof(T) + sizeof(UInt8))));

        T timestamp{};
        UInt8 event = 0;

        for (size_t i = 0; i < size; ++i)
        {
            readBinaryLittleEndian(timestamp, buf);
            readBinary(event, buf);
            events_list.emplace_back(timestamp, event);
        }
    }
};

template <typename T>
struct AggregateFunctionWindowFunnelStrictOnceData
{
    static constexpr bool strict_once_enabled = true;
    struct TimestampEvent
    {
        T timestamp;
        UInt8 event_type;
        UInt64 unique_id;

        TimestampEvent(T timestamp_, UInt8 event_type_, UInt64 unique_id_)
            : timestamp(timestamp_), event_type(event_type_), unique_id(unique_id_) {}

        bool operator<(const TimestampEvent & other) const
        {
            return std::tie(timestamp, event_type, unique_id) < std::tie(other.timestamp, other.event_type, other.unique_id);
        }

        bool operator<=(const TimestampEvent & other) const
        {
            return std::tie(timestamp, event_type, unique_id) <= std::tie(other.timestamp, other.event_type, other.unique_id);
        }
    };


    using TimestampEvents = PODArrayWithStackMemory<TimestampEvent, 64>;
    TimestampEvents events_list;

    /// Next unique identifier for events
    /// Used to distinguish events with the same timestamp that matches several conditions.
    UInt64 next_unique_id = 1;

    /// The identifiers count the rows, so only a malformed state can come close to this bound. Keeping the identifiers
    /// of the deserialized and merged states below it leaves `advanceId` room to never wrap around.
    static constexpr UInt64 max_unique_id = UInt64(1) << 62;
    bool sorted = true;

    [[nodiscard]] size_t size() const
    {
        return events_list.size();
    }

    void advanceId()
    {
        ++next_unique_id;
    }

    void add(T timestamp, UInt8 event_type)
    {
        TimestampEvent new_event(timestamp, event_type, next_unique_id);
        /// Check if the new event maintains the sorted order
        if (sorted && !events_list.empty())
            sorted = events_list.back() <= new_event;
        events_list.push_back(new_event);
    }

    void merge(const AggregateFunctionWindowFunnelStrictOnceData & other)
    {
        if (other.events_list.empty())
            return;

        const auto current_size = events_list.size();

        UInt64 new_next_unique_id = next_unique_id;
        events_list.reserve(current_size + other.events_list.size());
        for (auto other_event : other.events_list)
        {
            /// Assign unique IDs to the new events to prevent conflicts
            UInt64 next_after_event = 0;
            if (common::addOverflow(other_event.unique_id, next_unique_id, other_event.unique_id)
                || common::addOverflow(other_event.unique_id, UInt64(1), next_after_event)
                || next_after_event > max_unique_id)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Too large event identifier in the state of windowFunnel");
            new_next_unique_id = std::max(new_next_unique_id, next_after_event);
            events_list.push_back(other_event);
        }
        next_unique_id = new_next_unique_id;

        mergeEventsList(events_list, current_size, sorted, other.sorted);

        sorted = true;
    }

    void sort()
    {
        if (!sorted)
        {
            ::stableSort(std::begin(events_list), std::end(events_list));
            sorted = true;
        }
    }

    void serialize(WriteBuffer & buf) const
    {
        writeBinary(sorted, buf);
        writeBinaryLittleEndian(events_list.size(), buf);

        for (const auto & event : events_list)
        {
            writeBinaryLittleEndian(event.timestamp, buf);
            writeBinary(event.event_type, buf);
            writeBinaryLittleEndian(event.unique_id, buf);
        }
    }

    void deserialize(ReadBuffer & buf)
    {
        readBinary(sorted, buf);

        size_t events_size = 0;
        readBinaryLittleEndian(events_size, buf);

        if (events_size > 100'000'000) /// Arbitrary limit to prevent excessive memory allocation
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too large size of the state of windowFunnel");

        events_list.clear();
        /// Reserving is only an optimization here, so it is derived from payload that already arrived.
        events_list.reserve(std::min(events_size, buf.available() / (sizeof(T) + sizeof(UInt8) + sizeof(UInt64))));

        T timestamp{};
        UInt8 event_type = 0;
        UInt64 unique_id = 0;

        for (size_t i = 0; i < events_size; ++i)
        {
            readBinaryLittleEndian(timestamp, buf);
            readBinary(event_type, buf);
            readBinaryLittleEndian(unique_id, buf);
            if (unique_id >= max_unique_id)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Too large event identifier in the state of windowFunnel");
            next_unique_id = std::max(next_unique_id, unique_id + 1);
            events_list.emplace_back(timestamp, event_type, unique_id);
        }
    }
};

/** Calculates the max event level in a sliding window.
  * The max size of events is 32, that's enough for funnel analytics
  *
  * Usage:
  * - windowFunnel(window)(timestamp, cond1, cond2, cond3, ....)
  */
template <typename T, typename Data>
class AggregateFunctionWindowFunnel final
    : public IAggregateFunctionDataHelper<Data, AggregateFunctionWindowFunnel<T, Data>>
{
private:
    UInt64 window;
    UInt8 events_size;
    /// When the 'strict_deduplication' is set, it applies conditions only for the not repeating values.
    bool strict_deduplication;

    /// When the 'strict_order' is set, it doesn't allow interventions of other events.
    /// In the case of 'A->B->D->C', it stops finding 'A->B->C' at the 'D' and the max event level is 2.
    bool strict_order;

    /// Applies conditions only to events with strictly increasing timestamps
    bool strict_increase;

    // Allow re-entry/skipping of future steps
    bool allow_reentry;

    UInt8 getEventLevelStrictIncrease(const AggregateFunctionWindowFunnelData<T>::TimestampEvents & events_list) const
    {
        /// Actual prefixes only read starts committed by earlier timestamp groups.
        std::array<std::optional<UInt64>, MAX_EVENTS> committed_starts{};
        std::array<std::optional<UInt64>, MAX_EVENTS> pending_starts{};
        std::array<UInt8, MAX_EVENTS> pending_indices{};
        UInt8 max_level = 0;
        bool first_event = false;

        for (size_t group_begin = 0; group_begin < events_list.size();)
        {
            const T & timestamp = events_list[group_begin].first;
            size_t group_end = group_begin + 1;
            while (group_end < events_list.size() && events_list[group_end].first == timestamp)
                ++group_end;

            size_t pending_count = 0;
            /// Same-group reachability prevents false order violations, but never advances an actual prefix.
            std::bitset<MAX_EVENTS> order_evidence;

            for (size_t i = group_begin; i < group_end; ++i)
            {
                const auto event_type = events_list[i].second;
                if (strict_order && event_type == 0)
                {
                    if (first_event)
                        return max_level;
                    continue;
                }

                const size_t event_idx = event_type - 1;
                std::optional<UInt64> candidate_start;
                if (event_idx == 0)
                {
                    candidate_start = static_cast<UInt64>(timestamp);
                    first_event = true;
                    /// Keep the existing unsigned window arithmetic, including wrapped deadlines.
                    order_evidence[0] = timestamp <= *candidate_start + window;
                }
                else
                {
                    const auto & predecessor = committed_starts[event_idx - 1];
                    if (strict_order && first_event && !predecessor && !order_evidence[event_idx - 1])
                    {
                        if (allow_reentry)
                            continue;
                        return max_level;
                    }

                    const bool time_matched = predecessor && timestamp <= *predecessor + window;
                    /// Historical predecessor presence guards order even when its window has expired.
                    order_evidence[event_idx] = order_evidence[event_idx - 1] || time_matched;
                    if (time_matched)
                        candidate_start = *predecessor;
                }

                if (candidate_start)
                {
                    if (!pending_starts[event_idx])
                        pending_indices[pending_count++] = static_cast<UInt8>(event_idx);
                    pending_starts[event_idx] = candidate_start;
                    max_level = std::max(max_level, static_cast<UInt8>(event_idx + 1));
                    if (max_level == events_size)
                        return max_level;
                }
            }

            for (size_t i = 0; i < pending_count; ++i)
            {
                const auto event_idx = pending_indices[i];
                auto & committed_start = committed_starts[event_idx];
                const auto pending_start = *pending_starts[event_idx];
                if (!committed_start || pending_start > *committed_start)
                    committed_start = pending_start;
                pending_starts[event_idx].reset();
            }
            group_begin = group_end;
        }

        return max_level;
    }

    /// Loop through the entire events_list, update the event timestamp value
    /// The level path must be 1---2---3---...---check_events_size, find the max event level that satisfied the path in the sliding window.
    /// If found, returns the max event level, else return 0.
    /// The algorithm works in O(n) time, but the overall function works in O(n * log(n)) due to sorting.
    UInt8 getEventLevelNonStrictOnce(const AggregateFunctionWindowFunnelData<T>::TimestampEvents & events_list) const
    {
        /// events_timestamp stores the timestamp of the first and previous i-th level event happen within time window
        /// The timestamps keep their type: `UInt128` and `UInt256` ones must not be narrowed.
        VectorWithMemoryTracking<std::optional<std::pair<T, T>>> events_timestamp(events_size);
        bool first_event = false;
        for (size_t i = 0; i < events_list.size(); ++i)
        {
            const T & timestamp = events_list[i].first;
            const auto & event_idx = events_list[i].second - 1;
            if (strict_order && event_idx == -1)
            {
                if (first_event)
                    break;
                continue;
            }
            if (event_idx == 0)
            {
                events_timestamp[0] = std::make_pair(timestamp, timestamp);
                first_event = true;
            }
            else if (strict_deduplication && events_timestamp[event_idx].has_value())
            {
                /// A duplicate event was found — return the current max level reached.
                /// The old code incorrectly returned events_list[i-1].second which is just
                /// the condition index of the previous event in the sorted list, not the
                /// actual max funnel level. See #37177.
                for (size_t event = events_timestamp.size(); event > 0; --event)
                {
                    if (events_timestamp[event - 1].has_value())
                        return static_cast<UInt8>(event);
                }
                return 0;
            }
            else if (strict_order && first_event && !events_timestamp[event_idx - 1].has_value())
            {
                // If allow_reentry is set, we ignore "future steps" that appear too early,
                if (allow_reentry)
                    continue;

                for (size_t event = 0; event < events_timestamp.size(); ++event)
                {
                    if (!events_timestamp[event].has_value())
                        return static_cast<UInt8>(event);
                }
            }
            else if (events_timestamp[event_idx - 1].has_value())
            {
                auto first_timestamp = events_timestamp[event_idx - 1]->first;
                bool time_matched = isInWindow(first_timestamp, timestamp, window);
                if (strict_increase)
                    time_matched = time_matched && events_timestamp[event_idx - 1]->second < timestamp;
                if (time_matched)
                {
                    events_timestamp[event_idx] = std::make_pair(first_timestamp, timestamp);
                    if (event_idx + 1 == events_size)
                        return events_size;
                }
            }
        }

        for (size_t event = events_timestamp.size(); event > 0; --event)
        {
            if (events_timestamp[event - 1].has_value())
                return static_cast<UInt8>(event);
        }
        return 0;
    }

    UInt8 getEventLevelStrictOnce(const AggregateFunctionWindowFunnelStrictOnceData<T>::TimestampEvents & events_list) const
    {
        /// Stores the timestamp of the first and last i-th level event happen within time window.
        /// `event_path` must be zero-initialized: the full array is copied by `auto prev_path = it->event_path`
        /// even though only the prefix [0..event_idx] is logically used, so leaving the tail uninitialized
        /// would read indeterminate values under MSan/ASan.
        struct EventMatchTimeWindow
        {
            T first_timestamp{};
            T last_timestamp{};
            std::array<UInt64, MAX_EVENTS> event_path{};

            EventMatchTimeWindow() = default;
            EventMatchTimeWindow(T first_ts, T last_ts)
                : first_timestamp(first_ts), last_timestamp(last_ts) {}
        };

        /// We track all possible event sequences up to the current event.
        /// It's required because one event can meet several conditions.
        /// For example: for events 'start', 'a', 'b', 'a', 'end'.
        /// The second occurrence of 'a' should be counted only once in one sequence.
        /// However, we do not know in advance if the next event will be 'b' or 'end', so we try to keep both paths.
        VectorWithMemoryTracking<ListWithMemoryTracking<EventMatchTimeWindow>> event_sequences(events_size);

        bool has_first_event = false;
        for (size_t i = 0; i < events_list.size(); ++i)
        {
            const auto & current_event = events_list[i];
            auto timestamp = current_event.timestamp;
            Int64 event_idx = current_event.event_type - 1;
            UInt64 unique_id = current_event.unique_id;

            if (strict_order && event_idx == -1)
            {
                if (has_first_event)
                    break;
                else
                    continue;
            }
            else if (event_idx == 0)
            {
                auto & event_seq = event_sequences[0].emplace_back(timestamp, timestamp);
                event_seq.event_path[0] = unique_id;
                has_first_event = true;
            }
            else if (strict_deduplication && !event_sequences[event_idx].empty())
            {
                /// Under strict_once, an event from a row that was already used in an active chain
                /// cannot match subsequent steps in that chain and does not constitute a duplicate
                /// occurrence of this condition for that chain.
                bool is_duplicate = false;
                for (const auto & seq : event_sequences[event_idx])
                {
                    bool already_in_chain = false;
                    for (size_t j = 0; j <= static_cast<size_t>(event_idx); ++j)
                    {
                        if (seq.event_path[j] == unique_id)
                        {
                            already_in_chain = true;
                            break;
                        }
                    }
                    if (!already_in_chain)
                    {
                        is_duplicate = true;
                        break;
                    }
                }

                if (is_duplicate)
                {
                    for (size_t event = event_sequences.size(); event > 0; --event)
                    {
                        if (!event_sequences[event - 1].empty())
                            return static_cast<UInt8>(event);
                    }
                    return 0;
                }
            }
            else if (strict_order && has_first_event && event_sequences[event_idx - 1].empty())
            {
                // If allow_reentry is set, ignore strict order violation for this specific match.
                if (allow_reentry)
                    continue;

                for (size_t event = 0; event < event_sequences.size(); ++event)
                {
                    if (event_sequences[event].empty())
                        return static_cast<UInt8>(event);
                }
            }
            else if (!event_sequences[event_idx - 1].empty())
            {
                auto & prev_level = event_sequences[event_idx - 1];
                for (auto it = prev_level.begin(); it != prev_level.end();)
                {
                    auto first_ts = it->first_timestamp;
                    bool time_matched = isInWindow(first_ts, timestamp, window);
                    if (!time_matched && prev_level.size() > 1)
                    {
                        // Remove old events that are out of the window, but keep at least one
                        it = prev_level.erase(it);
                        continue;
                    }

                    auto prev_path = it->event_path;
                    chassert(event_idx > 0);

                    /// Ensure the unique_id hasn't been used in the path already
                    for (size_t j = 0; j < static_cast<size_t>(event_idx); ++j)
                    {
                        if (!time_matched)
                            break;
                        time_matched = prev_path[j] != unique_id;
                    }

                    if (time_matched && strict_increase)
                        time_matched = it->last_timestamp < timestamp;

                    if (time_matched)
                    {
                        prev_path[event_idx] = unique_id;

                        auto & new_seq = event_sequences[event_idx].emplace_back(first_ts, timestamp);
                        new_seq.event_path = std::move(prev_path);
                        if (event_idx + 1 == events_size)
                            return events_size;
                    }
                    ++it;
                }
            }
        }

        for (size_t event = event_sequences.size(); event > 0; --event)
        {
            if (!event_sequences[event - 1].empty())
                return static_cast<UInt8>(event);
        }
        return 0;
    }


    UInt8 getEventLevel(Data & data) const
    {
        if (data.size() == 0)
            return 0;
        if (!strict_order && events_size == 1)
            return 1;

        data.sort();

        if constexpr (Data::strict_once_enabled)
            return getEventLevelStrictOnce(data.events_list);
        else
        {
            if (strict_increase && !strict_deduplication)
                return getEventLevelStrictIncrease(data.events_list);
            return getEventLevelNonStrictOnce(data.events_list);
        }
    }

public:
    [[nodiscard]] String getName() const override
    {
        return "windowFunnel";
    }

    AggregateFunctionWindowFunnel(const DataTypes & arguments, const Array & params)
        : IAggregateFunctionDataHelper<Data, AggregateFunctionWindowFunnel<T, Data>>(arguments, params, make_intrusive<DataTypeUInt8>())
    {
        events_size = static_cast<UInt8>(arguments.size() - 1);
        window = params.at(0).safeGet<UInt64>();

        strict_deduplication = false;
        strict_order = false;
        strict_increase = false;
        allow_reentry = false;
        for (size_t i = 1; i < params.size(); ++i)
        {
            String option = params.at(i).safeGet<String>();
            if (option == "strict_deduplication")
                strict_deduplication = true;
            else if (option == "strict_order")
                strict_order = true;
            else if (option == "strict_increase")
                strict_increase = true;
            else if (option == "allow_reentry")
                allow_reentry = true;
            else if (option == "strict_once")
                /// Checked in factory
                chassert(Data::strict_once_enabled);
            else if (option == "strict")
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "strict is replaced with strict_deduplication in Aggregate function {}", getName());
            else
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Aggregate function {} doesn't support a parameter: {}", getName(), option);
        }

        /// Validate option combinations
        if (allow_reentry && !strict_order)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "allow_reentry option requires strict_order to be enabled in Aggregate function {}", getName());
        }
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, const size_t row_num, Arena *) const override
    {
        bool has_event = false;
        const auto timestamp = assert_cast<const ColumnVector<T> *>(columns[0])->getData()[row_num];
        /// reverse iteration and stable sorting are needed for events that are qualified by more than one condition.
        for (auto i = events_size; i > 0; --i)
        {
            auto event = assert_cast<const ColumnVector<UInt8> *>(columns[i])->getData()[row_num];
            if (event)
            {
                this->data(place).add(timestamp, i);
                has_event = true;
            }
        }

        if (strict_order && !has_event)
            this->data(place).add(timestamp, 0);

        if constexpr (Data::strict_once_enabled)
            this->data(place).advanceId();
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        this->data(place).merge(this->data(rhs));
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        this->data(place).serialize(buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version  */, Arena *) const override
    {
        auto & data = this->data(place);
        data.deserialize(buf);

        /// Event types come from untrusted serialized state. getEventLevel* uses (event - 1) to index
        /// events_timestamp / event_sequences, both sized events_size, so an out-of-range event would
        /// read and write out of bounds. Valid event types are [1, events_size]; 0 is the no-event
        /// sentinel produced only with strict_order, so it is accepted only in that mode.
        const UInt8 min_event = strict_order ? 0 : 1;
        for (const auto & event : data.events_list)
        {
            UInt8 event_type = 0;
            if constexpr (Data::strict_once_enabled)
                event_type = event.event_type;
            else
                event_type = event.second;

            if (event_type < min_event || event_type > events_size)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Invalid event type {} in the state of function {}, must be in range [{}, {}]",
                    static_cast<UInt16>(event_type), getName(), static_cast<UInt16>(min_event), static_cast<UInt16>(events_size));
        }
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        assert_cast<ColumnUInt8 &>(to).getData().push_back(getEventLevel(this->data(place)));
    }
};


AggregateFunctionPtr
createAggregateFunctionWindowFunnel(const std::string & name, const DataTypes & arguments, const Array & params, const Settings *)
{
    if (params.empty())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                        "Aggregate function {} requires at least one parameter: <window>, [option, [option, ...]]",
                        name);

    if (arguments.size() < 2)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                        "Aggregate function {} requires one timestamp argument and at least one event condition.", name);

    if (arguments.size() > MAX_EVENTS + 1)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Too many event arguments for aggregate function {}", name);

    for (const auto i : collections::range(1, arguments.size()))
    {
        const auto * cond_arg = arguments[i].get();
        if (!isUInt8(*cond_arg))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Illegal type {} of argument {} of aggregate function {}, must be UInt8",
                            cond_arg->getName(), toString(i + 1), name);
    }

    bool strict_once = params.size() > 1 && std::any_of(params.begin() + 1, params.end(), [](const auto & f) { return f.template safeGet<String>() == "strict_once"; });
    if (strict_once)
    {
        AggregateFunctionPtr res(createWithUnsignedIntegerType<AggregateFunctionWindowFunnel, AggregateFunctionWindowFunnelStrictOnceData>(*arguments[0], arguments, params));
        WhichDataType which(arguments.front().get());
        if (res)
            return res;
        if (which.isDate())
            return std::make_shared<AggregateFunctionWindowFunnel<DataTypeDate::FieldType, AggregateFunctionWindowFunnelStrictOnceData<DataTypeDate::FieldType>>>(arguments, params);
        if (which.isDateTime())
            return std::make_shared<AggregateFunctionWindowFunnel<DataTypeDateTime::FieldType, AggregateFunctionWindowFunnelStrictOnceData<DataTypeDateTime::FieldType>>>(arguments, params);
    }
    else
    {
        AggregateFunctionPtr res(createWithUnsignedIntegerType<AggregateFunctionWindowFunnel, AggregateFunctionWindowFunnelData>(*arguments[0], arguments, params));
        WhichDataType which(arguments.front().get());
        if (res)
            return res;
        if (which.isDate())
            return std::make_shared<AggregateFunctionWindowFunnel<DataTypeDate::FieldType, AggregateFunctionWindowFunnelData<DataTypeDate::FieldType>>>(arguments, params);
        if (which.isDateTime())
            return std::make_shared<AggregateFunctionWindowFunnel<DataTypeDateTime::FieldType, AggregateFunctionWindowFunnelData<DataTypeDateTime::FieldType>>>(arguments, params);
    }
    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal type {} of first argument of aggregate function {}, must "
                    "be Unsigned Number, Date, DateTime", arguments.front()->getName(), name);
}

}

void registerAggregateFunctionWindowFunnel(AggregateFunctionFactory & factory);
void registerAggregateFunctionWindowFunnel(AggregateFunctionFactory & factory)
{
    factory.registerFunction("windowFunnel", {createAggregateFunctionWindowFunnel, {.description = R"DOC(Searches for a chain of events in a sliding time window and returns the maximum number of events from the chain that occurred in order (the length of the longest matching prefix).)DOC", .category = FunctionDocumentation::Category::AggregateFunction}});
}

}
