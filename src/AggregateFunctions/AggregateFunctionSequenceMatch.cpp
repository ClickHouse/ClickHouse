#include <Common/StackWithMemoryTracking.h>
#include <AggregateFunctions/Helpers.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>

#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnsNumber.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/array/length.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <base/range.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>

#include <bitset>
#include <cstddef>
#include <iterator>
#include <stack>
#include <vector>


namespace DB
{

struct Settings;

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int TOO_MANY_ARGUMENTS_FOR_FUNCTION;
    extern const int TOO_FEW_ARGUMENTS_FOR_FUNCTION;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int TOO_SLOW;
    extern const int SYNTAX_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace
{

/// helper type for comparing `std::pair`s using solely the .first member
template <template <typename> class Comparator>
struct ComparePairFirst final
{
    template <typename T1, typename T2>
    bool operator()(const std::pair<T1, T2> & lhs, const std::pair<T1, T2> & rhs) const
    {
        return Comparator<T1>{}(lhs.first, rhs.first);
    }
};

constexpr size_t max_events = 32;

template <typename T>
struct AggregateFunctionSequenceMatchData final
{
    using Timestamp = T;
    using Events = std::bitset<max_events>;
    using TimestampEvents = std::pair<Timestamp, Events>;
    using Comparator = ComparePairFirst<std::less>;

    bool sorted = true;
    PODArrayWithStackMemory<TimestampEvents, 64> events_list;
    /// sequenceMatch conditions met at least once in events_list
    Events conditions_met;

    void add(const Timestamp timestamp, const Events & events)
    {
        /// store information exclusively for rows with at least one event
        if (events.any())
        {
            events_list.emplace_back(timestamp, events);
            sorted = false;
            conditions_met |= events;
        }
    }

    void merge(const AggregateFunctionSequenceMatchData & other)
    {
        if (other.events_list.empty())
            return;

        events_list.insert(std::begin(other.events_list), std::end(other.events_list));
        sorted = false;
        conditions_met |= other.conditions_met;
    }

    void sort()
    {
        if (sorted)
            return;

        ::sort(std::begin(events_list), std::end(events_list), Comparator{});
        sorted = true;
    }

    void serialize(WriteBuffer & buf) const
    {
        writeBinary(sorted, buf);
        writeBinaryLittleEndian(events_list.size(), buf);

        for (const auto & events : events_list)
        {
            writeBinaryLittleEndian(events.first, buf);
            writeBinaryLittleEndian(events.second.to_ulong(), buf);
        }
    }

    void deserialize(ReadBuffer & buf)
    {
        readBinary(sorted, buf);

        size_t size = 0;
        readBinaryLittleEndian(size, buf);

        /// The constant is arbitrary (mirrors `windowFunnel`).
        if (size > 100'000'000)
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                "Too large size ({}) of the state of sequenceMatch/sequenceCount", size);

        /// If we lose these flags, functionality is broken
        /// If we serialize/deserialize these flags, we have compatibility issues
        /// If we set these flags to 1, we have a minor performance penalty, which seems acceptable
        conditions_met.set();

        events_list.clear();
        /// Reserving is only an optimization here, so it is derived from payload that already arrived.
        events_list.reserve(std::min(size, buf.available() / (sizeof(Timestamp) + sizeof(UInt64))));

        for (size_t i = 0; i < size; ++i)
        {
            Timestamp timestamp;
            readBinaryLittleEndian(timestamp, buf);

            UInt64 events = 0;
            readBinaryLittleEndian(events, buf);

            events_list.emplace_back(timestamp, Events{events});
        }
    }
};


/// Max number of iterations to match the pattern against a sequence, exception thrown when exceeded
constexpr auto sequence_match_max_iterations = 1000000;


template <typename T, typename Data, typename Derived>
class AggregateFunctionSequenceBase : public IAggregateFunctionDataHelper<Data, Derived>
{
public:
    AggregateFunctionSequenceBase(const DataTypes & arguments, const Array & params, const String & pattern_, const DataTypePtr & result_type_)
        : IAggregateFunctionDataHelper<Data, Derived>(arguments, params, result_type_)
        , pattern(pattern_)
    {
        arg_count = arguments.size();

        /// Timestamps are kept at the precision of the argument, but the durations in the `(?t...)` conditions of
        /// the pattern are always seconds, so that the same pattern keeps its meaning when a column changes from
        /// `DateTime` to `DateTime64` (or between two `DateTime64` scales). Remember how many ticks of the
        /// argument one second is, to scale the durations when they are compared - see `timeConditionSatisfied`.
        if (const auto * date_time64_type = typeid_cast<const DataTypeDateTime64 *>(arguments.front().get()))
            time_scale_multiplier = DecimalUtils::scaleMultiplier<Int64>(date_time64_type->getScale());

        parsePattern();
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, const size_t row_num, Arena *) const override
    {
        typename Data::Timestamp timestamp;
        if constexpr (is_decimal<T>)
            timestamp = assert_cast<const ColumnDecimal<T> *>(columns[0])->getData()[row_num].value;
        else
            timestamp = assert_cast<const ColumnVector<T> *>(columns[0])->getData()[row_num];

        typename Data::Events events;
        for (const auto i : collections::range(1, arg_count))
        {
            const auto event = assert_cast<const ColumnUInt8 *>(columns[i])->getData()[row_num];
            events.set(i - 1, event);
        }

        this->data(place).add(timestamp, events);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        this->data(place).merge(this->data(rhs));
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        this->data(place).serialize(buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena *) const override
    {
        this->data(place).deserialize(buf);
    }

    [[nodiscard]] bool haveSameStateRepresentationImpl(const IAggregateFunction & rhs) const override
    {
        return this->getName() == rhs.getName() && this->haveEqualArgumentTypes(rhs);
    }

private:
    enum class PatternActionType : uint8_t
    {
        SpecificEvent,
        AnyEvent,
        KleeneStar,
        ExcludeEvent,
        TimeLessOrEqual,
        TimeLess,
        TimeGreaterOrEqual,
        TimeGreater,
        TimeEqual
    };

    struct PatternAction final
    {
        PatternActionType type;
        /// The number of the event for `SpecificEvent`, the duration of the condition in seconds for
        /// the temporal conditions. The durations are kept in seconds rather than in the ticks of the
        /// timestamp type, because at a high `DateTime64` scale the same duration does not necessarily
        /// fit into the type - see `timeConditionSatisfied`.
        std::uint64_t extra{};

        PatternAction() = default;
        explicit PatternAction(const PatternActionType type_, const std::uint64_t extra_ = 0) : type{type_}, extra{extra_} {}
    };

    using PatternActions = PODArrayWithStackMemory<PatternAction, 64>;

    Derived & derived() { return static_cast<Derived &>(*this); }

    void parsePattern()
    {
        actions.clear();
        actions.emplace_back(PatternActionType::KleeneStar);

        dfa_states.clear();
        dfa_states.emplace_back(true);

        pattern_has_time = false;
        pattern_has_exclusion = false;

        const char * pos = pattern.data();
        const char * begin = pos;
        const char * end = pos + pattern.size();

        auto throw_exception = [&](const std::string & msg)
        {
            throw Exception(ErrorCodes::SYNTAX_ERROR, "{} '{}' at position {}", msg, std::string(pos, end), toString(pos - begin));
        };

        auto match = [&pos, end](const char * str) mutable
        {
            size_t length = strlen(str);
            if (static_cast<size_t>(end - pos) >= length && 0 == memcmp(pos, str, length))
            {
                pos += length;
                return true;
            }
            return false;
        };

        while (pos < end)
        {
            const bool exclude = match("(!?");
            if (exclude || match("(?"))
            {
                if (!exclude && match("t"))
                {
                    PatternActionType type = {};

                    if (match("<="))
                        type = PatternActionType::TimeLessOrEqual;
                    else if (match("<"))
                        type = PatternActionType::TimeLess;
                    else if (match(">="))
                        type = PatternActionType::TimeGreaterOrEqual;
                    else if (match(">"))
                        type = PatternActionType::TimeGreater;
                    else if (match("=="))
                        type = PatternActionType::TimeEqual;
                    else
                        throw_exception("Unknown time condition");

                    UInt64 duration = 0;
                    const auto * prev_pos = pos;
                    ReadBufferFromMemory duration_buf(pos, end - pos);
                    /// Both checks are load-bearing: a lone sign is consumed and then rejected,
                    /// while a leading non-digit is rejected without consuming anything.
                    const bool parsed_duration = tryReadIntText(duration, duration_buf);
                    pos += duration_buf.count();
                    if (pos == prev_pos || !parsed_duration)
                        throw_exception("Could not parse number");

                    if (actions.back().type != PatternActionType::SpecificEvent &&
                        actions.back().type != PatternActionType::AnyEvent &&
                        actions.back().type != PatternActionType::KleeneStar)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Temporal condition should be preceded by an event condition");

                    pattern_has_time = true;
                    actions.emplace_back(type, duration);
                }
                else
                {
                    UInt64 event_number = 0;
                    const auto * prev_pos = pos;
                    pos = tryReadIntText(event_number, pos, end);
                    if (pos == prev_pos)
                        throw_exception("Could not parse number");

                    if (event_number == 0 || event_number > arg_count - 1)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Event number {} is out of range", event_number);

                    if (exclude)
                    {
                        if (actions.back().type != PatternActionType::SpecificEvent)
                            throw_exception("Expected a specific event before exclusion");
                        actions.emplace_back(PatternActionType::ExcludeEvent, event_number - 1);
                        dfa_states.back().excluded_event = static_cast<uint32_t>(event_number - 1);
                        pattern_has_exclusion = true;
                    }
                    else
                    {
                        actions.emplace_back(PatternActionType::SpecificEvent, event_number - 1);
                        dfa_states.back().transition = DFATransition::SpecificEvent;
                        dfa_states.back().event = static_cast<uint32_t>(event_number - 1);
                        dfa_states.emplace_back();
                        conditions_in_pattern.set(event_number - 1);
                    }
                }

                if (!match(")"))
                    throw_exception("Expected closing parenthesis, found");

            }
            else if (actions.back().type == PatternActionType::ExcludeEvent)
                throw_exception("Expected a specific event after exclusion");
            else if (match(".*"))
            {
                actions.emplace_back(PatternActionType::KleeneStar);
                dfa_states.back().has_kleene = true;
            }
            else if (match("."))
            {
                actions.emplace_back(PatternActionType::AnyEvent);
                dfa_states.back().transition = DFATransition::AnyEvent;
                dfa_states.emplace_back();
            }
            else
                throw_exception("Could not parse pattern, unexpected starting symbol");
        }
    }

protected:
    /// Uses a DFA based approach in order to better handle patterns without
    /// time assertions.
    ///
    /// NOTE: This implementation relies on the assumption that the pattern is *small*.
    ///
    /// This algorithm performs in O(mn) (with m the number of DFA states and N the number
    /// of events) with a memory consumption and memory allocations in O(m). It means that
    /// if n >>> m (which is expected to be the case), this algorithm can be considered linear.
    template <typename EventEntry>
    bool dfaMatch(EventEntry & events_it, const EventEntry events_end) const
    {
        using ActiveStates = VectorWithMemoryTracking<bool>;

        /// Those two vectors keep track of which states should be considered for the current
        /// event as well as the states which should be considered for the next event.
        ActiveStates active_states(dfa_states.size(), false);
        ActiveStates next_active_states(dfa_states.size(), false);
        active_states[0] = true;

        /// Keeps track of dead-ends in order not to iterate over all the events to realize that
        /// the match failed.
        size_t n_active = 1;

        /// A trailing exclusion can still invalidate an otherwise complete match.
        const bool check_suffix = dfa_states.back().excluded_event != max_events;
        for (; events_it != events_end && n_active > 0 && (check_suffix || !active_states.back()); ++events_it)
        {
            n_active = 0;
            next_active_states.assign(dfa_states.size(), false);

            for (size_t state = 0; state < dfa_states.size(); ++state)
            {
                if (!active_states[state])
                {
                    continue;
                }

                switch (dfa_states[state].transition)
                {
                    case DFATransition::None:
                        break;
                    case DFATransition::AnyEvent:
                        next_active_states[state + 1] = true;
                        ++n_active;
                        break;
                    case DFATransition::SpecificEvent:
                        if (events_it->second.test(dfa_states[state].event))
                        {
                            next_active_states[state + 1] = true;
                            ++n_active;
                        }
                        break;
                }

                const auto excluded = dfa_states[state].excluded_event;
                if (dfa_states[state].has_kleene || (excluded != max_events && !events_it->second.test(excluded)))
                {
                    next_active_states[state] = true;
                    ++n_active;
                }
            }
            swap(active_states, next_active_states);
        }

        return active_states.back();
    }

    /// Checks a `(?t...)` condition between the base event and the current one.
    ///
    /// The comparison is done on the distance between the two timestamps rather than on `base + duration`:
    /// a `DateTime64` timestamp is signed and can be arbitrarily large in either direction, so both adding
    /// the duration to the base and converting the duration - which is given in seconds - to the ticks of
    /// the timestamp type can overflow for values the type itself accepts.
    ///
    /// The distance is computed in a type that holds every value of the timestamp type: `Int128` for the
    /// types that fit into 64 bits - which includes the signed ticks of `DateTime64` - and the unsigned
    /// timestamp type itself for the wider `UInt128` and `UInt256`, which must not be narrowed.
    template <PatternActionType type>
    static bool compareDistance(const auto delta, const auto bound)
    {
        if constexpr (type == PatternActionType::TimeLessOrEqual)
            return delta <= bound;
        else if constexpr (type == PatternActionType::TimeLess)
            return delta < bound;
        else if constexpr (type == PatternActionType::TimeGreaterOrEqual)
            return delta >= bound;
        else if constexpr (type == PatternActionType::TimeGreater)
            return delta > bound;
        else
        {
            static_assert(type == PatternActionType::TimeEqual);
            return delta == bound;
        }
    }

    template <PatternActionType type>
    bool timeConditionSatisfied(const typename Data::Timestamp base, const typename Data::Timestamp current, const std::uint64_t duration_in_seconds) const
    {
        using Timestamp = typename Data::Timestamp;

        if constexpr (sizeof(Timestamp) > sizeof(Int64))
        {
            /// `UInt128` and `UInt256` timestamps: the distance is computed in the timestamp type itself, so
            /// that no value loses its high bits. Only `DateTime64` has a scale, so the multiplier is `1` here.
            static_assert(is_unsigned_v<Timestamp>);

            const Timestamp bound = static_cast<Timestamp>(duration_in_seconds) * static_cast<Timestamp>(time_scale_multiplier);

            /// The events are ordered by the timestamp and `base` never follows `current`, but a negative
            /// distance cannot be represented in an unsigned type, so handle it explicitly rather than wrap.
            if (current < base)
                return compareDistance<type>(-1, 0);

            return compareDistance<type>(static_cast<Timestamp>(current - base), bound);
        }
        else
        {
            const Int128 delta = static_cast<Int128>(current) - static_cast<Int128>(base);
            const Int128 bound = static_cast<Int128>(duration_in_seconds) * time_scale_multiplier;

            return compareDistance<type>(delta, bound);
        }
    }

    template <typename EventEntry, bool remember_matched_events = false>
    bool backtrackingMatch(EventEntry & events_it, const EventEntry events_end, VectorWithMemoryTracking<typename Data::Timestamp> * best_matched_events = nullptr) const
    {
        const auto action_begin = std::begin(actions);
        const auto action_end = std::end(actions);
        auto action_it = action_begin;

        const auto events_begin = events_it;
        auto base_it = events_it;

        /// an iterator to action plus an iterator to row in events list plus timestamp at the start of sequence
        using backtrack_info = std::tuple<decltype(action_it), EventEntry, EventEntry>;
        StackWithMemoryTracking<backtrack_info> back_stack;

        VectorWithMemoryTracking<typename Data::Timestamp> current_matched_events;
        VectorWithMemoryTracking<decltype(action_it)> current_matched_actions;

        /// Records the match only. Adding a backtrack point here would let this traversal skip ahead
        /// and accept chains the pattern does not authorise, and that the verdict traversal rejects.
        const auto do_push_event = [&]
        {
            current_matched_events.push_back(events_it->first);
            current_matched_actions.push_back(action_it);
            if (best_matched_events->size() < current_matched_events.size())
            {
                best_matched_events->assign(current_matched_events.begin(), current_matched_events.end());
            }
        };

        const auto do_revert_event_if_needed = [&]
        {
            while (!current_matched_actions.empty() && current_matched_actions.back() >= action_it)
            {
                current_matched_events.pop_back();
                current_matched_actions.pop_back();
            }
        };
        /// backtrack if possible
        const auto do_backtrack = [&]
        {
            while (!back_stack.empty())
            {
                auto & top = back_stack.top();

                action_it = std::get<0>(top);
                events_it = std::next(std::get<1>(top));
                base_it = std::get<2>(top);

                back_stack.pop();

                if constexpr (remember_matched_events)
                    do_revert_event_if_needed();

                if (events_it != events_end)
                    return true;
            }

            return false;
        };

        /// Once a gap has been explored, a different prefix reaching the same row
        /// cannot change the result. The next numbered event resets the time base.
        VectorWithMemoryTracking<std::pair<EventEntry, EventEntry>> explored_gaps;
        if (pattern_has_exclusion)
            explored_gaps.resize(actions.size(), {events_begin, events_begin});

        /// A trailing exclusion must cover the entire suffix. Find its boundary once
        /// so that retrying a later start does not repeatedly scan the same suffix.
        auto suffix_begin = events_end;
        if (actions.back().type == PatternActionType::ExcludeEvent)
        {
            while (suffix_begin != events_begin && !std::prev(suffix_begin)->second.test(actions.back().extra))
                --suffix_begin;
        }

        size_t i = 0;
        while (action_it != action_end && events_it != events_end)
        {
            if (action_it->type == PatternActionType::SpecificEvent)
            {
                if (events_it->second.test(action_it->extra))
                {
                    if constexpr (remember_matched_events)
                        do_push_event();

                    /// move to the next action and events
                    base_it = events_it;
                    ++action_it, ++events_it;
                }
                else if (!do_backtrack())
                    /// backtracking failed, bail out
                    break;
            }
            else if (action_it->type == PatternActionType::AnyEvent)
            {
                base_it = events_it;
                ++action_it, ++events_it;
            }
            else if (action_it->type == PatternActionType::ExcludeEvent)
            {
                if (std::next(action_it) == action_end)
                {
                    if (events_it >= suffix_begin)
                    {
                        events_it = events_end;
                        ++action_it;
                    }
                    else if (!do_backtrack())
                        break;
                }
                else
                {
                    auto & [first, past_last] = explored_gaps[action_it - action_begin];
                    if (events_it >= first && events_it < past_last)
                    {
                        if (!do_backtrack())
                            break;
                        continue;
                    }
                    if (events_it != past_last)
                        first = events_it;
                    past_last = std::next(events_it);

                    /// Try the right endpoint here. Only skip the row if it is allowed in the gap.
                    if (!events_it->second.test(action_it->extra))
                        back_stack.emplace(action_it, events_it, base_it);
                    ++action_it;
                }
            }
            else if (action_it->type == PatternActionType::KleeneStar)
            {
                back_stack.emplace(action_it, events_it, base_it);
                base_it = events_it;
                ++action_it;
            }
            else if (action_it->type == PatternActionType::TimeLessOrEqual)
            {
                if (timeConditionSatisfied<PatternActionType::TimeLessOrEqual>(base_it->first, events_it->first, action_it->extra))
                {
                    /// condition satisfied, move onto next action
                    back_stack.emplace(action_it, events_it, base_it);
                    base_it = events_it;
                    ++action_it;
                }
                else if (!do_backtrack())
                    break;
            }
            else if (action_it->type == PatternActionType::TimeLess)
            {
                if (timeConditionSatisfied<PatternActionType::TimeLess>(base_it->first, events_it->first, action_it->extra))
                {
                    back_stack.emplace(action_it, events_it, base_it);
                    base_it = events_it;
                    ++action_it;
                }
                else if (!do_backtrack())
                    break;
            }
            else if (action_it->type == PatternActionType::TimeGreaterOrEqual)
            {
                if (timeConditionSatisfied<PatternActionType::TimeGreaterOrEqual>(base_it->first, events_it->first, action_it->extra))
                {
                    back_stack.emplace(action_it, events_it, base_it);
                    base_it = events_it;
                    ++action_it;
                }
                else
                {
                    ++events_it;
                    if (events_it == events_end && !do_backtrack())
                        break;
                }
            }
            else if (action_it->type == PatternActionType::TimeGreater)
            {
                if (timeConditionSatisfied<PatternActionType::TimeGreater>(base_it->first, events_it->first, action_it->extra))
                {
                    back_stack.emplace(action_it, events_it, base_it);
                    base_it = events_it;
                    ++action_it;
                }
                else
                {
                    ++events_it;
                    if (events_it == events_end && !do_backtrack())
                        break;
                }
            }
            else if (action_it->type == PatternActionType::TimeEqual)
            {
                if (timeConditionSatisfied<PatternActionType::TimeEqual>(base_it->first, events_it->first, action_it->extra))
                {
                    back_stack.emplace(action_it, events_it, base_it);
                    base_it = events_it;
                    ++action_it;
                }
                else
                {
                    ++events_it;
                    if (events_it == events_end && !do_backtrack())
                        break;
                }
            }
            else
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown PatternActionType");

            ++i;
            if (i > sequence_match_max_iterations)
                throw Exception(ErrorCodes::TOO_SLOW, "Pattern application proves too difficult, exceeding max iterations ({})",
                    sequence_match_max_iterations);
        }

        /// match multiple empty strings at end
        while (action_it != action_end
               && (action_it->type == PatternActionType::KleeneStar || action_it->type == PatternActionType::ExcludeEvent
                   || action_it->type == PatternActionType::TimeLessOrEqual || action_it->type == PatternActionType::TimeLess
                   || (action_it->type == PatternActionType::TimeGreaterOrEqual && action_it->extra == 0)))
            ++action_it;

        if (events_it == events_begin)
            ++events_it;

        const bool matched = action_it == action_end;

        /// `best_matched_events` holds the longest chain over all the attempts, which is only what to report
        /// without a match: an abandoned attempt can be as long as the chain that matched.
        if constexpr (remember_matched_events)
        {
            if (matched)
                best_matched_events->assign(current_matched_events.begin(), current_matched_events.end());
        }

        return matched;
    }

    template <typename EventEntry>
    VectorWithMemoryTracking<typename Data::Timestamp> backtrackingMatchEvents(EventEntry & events_it, const EventEntry events_end) const
    {

        VectorWithMemoryTracking<typename Data::Timestamp> best_matched_events;
        backtrackingMatch<EventEntry, true>(events_it, events_end, &best_matched_events);

        return best_matched_events;
    }

    /// Splits the pattern into deterministic parts separated by non-deterministic fragments
    /// (time constraints and Kleene stars), and tries to match the deterministic parts in their specified order,
    /// ignoring the non-deterministic fragments.
    /// This function can quickly check that a full match is not possible if some deterministic fragment is missing.
    template <typename EventEntry>
    bool couldMatchDeterministicParts(const EventEntry events_begin, const EventEntry events_end, bool limit_iterations = true) const
    {
        size_t events_processed = 0;
        auto events_it = events_begin;

        const auto actions_end = std::end(actions);
        auto actions_it = std::begin(actions);
        auto det_part_begin = actions_it;

        auto match_deterministic_part = [&events_it, events_end, &events_processed, det_part_begin, actions_it, limit_iterations]()
        {
            auto events_it_init = events_it;
            auto det_part_it = det_part_begin;

            while (det_part_it != actions_it && events_it != events_end)
            {
                /// matching any event
                if (det_part_it->type == PatternActionType::AnyEvent)
                    ++events_it, ++det_part_it;

                /// matching specific event
                else
                {
                    if (events_it->second.test(det_part_it->extra))
                        ++events_it, ++det_part_it;

                    /// abandon current matching, try to match the deterministic fragment further in the list
                    else
                    {
                        ++events_it_init;
                        events_it = events_it_init;
                        det_part_it = det_part_begin;
                    }
                }

                if (limit_iterations)
                {
                    ++events_processed;
                    if (events_processed > sequence_match_max_iterations)
                        throw Exception(ErrorCodes::TOO_SLOW, "Pattern application proves too difficult, exceeding max iterations ({})",
                            sequence_match_max_iterations);
                }
            }

            return det_part_it == actions_it;
        };

        for (; actions_it != actions_end; ++actions_it)
            if (actions_it->type != PatternActionType::SpecificEvent && actions_it->type != PatternActionType::AnyEvent)
            {
                if (!match_deterministic_part())
                    return false;
                det_part_begin = std::next(actions_it);
            }

        return match_deterministic_part();
    }

private:
    enum class DFATransition : uint8_t
    {
        ///   .-------.
        ///   |       |
        ///   `-------'
        None,
        ///   .-------.  (?[0-9])
        ///   |       | ----------
        ///   `-------'
        SpecificEvent,
        ///   .-------.      .
        ///   |       | ----------
        ///   `-------'
        AnyEvent,
    };

    struct DFAState
    {
        explicit DFAState(bool has_kleene_ = false)
            : has_kleene{has_kleene_}, event{0}, transition{DFATransition::None}
        {}

        ///   .-------.
        ///   |       | - - -
        ///   `-------'
        ///     |_^
        bool has_kleene;
        /// An exclusion loops on every row except the forbidden event.
        uint32_t excluded_event = max_events;
        /// In the case of a state transitions with a `SpecificEvent`,
        /// `event` contains the value of the event.
        uint32_t event;
        /// The kind of transition out of this state.
        DFATransition transition;
    };

    using DFAStates = VectorWithMemoryTracking<DFAState>;

protected:
    bool pattern_has_exclusion{};
    bool pattern_has_time{};
    /// sequenceMatch conditions met at least once in the pattern
    std::bitset<max_events> conditions_in_pattern;

private:
    std::string pattern;
    size_t arg_count;
    /// Multiplier from seconds - the unit of the `(?t...)` durations in the pattern - to the ticks of the
    /// timestamp argument. `1` for every accepted type except `DateTime64`, where it is `10 ^ scale`.
    Int64 time_scale_multiplier = 1;
    PatternActions actions;

    DFAStates dfa_states;
};

template <typename T, typename Data>
class AggregateFunctionSequenceMatch final : public AggregateFunctionSequenceBase<T, Data, AggregateFunctionSequenceMatch<T, Data>>
{
public:
    AggregateFunctionSequenceMatch(const DataTypes & arguments, const Array & params, const String & pattern_)
        : AggregateFunctionSequenceBase<T, Data, AggregateFunctionSequenceMatch<T, Data>>(arguments, params, pattern_, make_intrusive<DataTypeUInt8>()) {}

    using AggregateFunctionSequenceBase<T, Data, AggregateFunctionSequenceMatch<T, Data>>::AggregateFunctionSequenceBase;

    [[nodiscard]] String getName() const override { return "sequenceMatch"; }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        auto & output = assert_cast<ColumnUInt8 &>(to).getData();
        if ((this->conditions_in_pattern & this->data(place).conditions_met) != this->conditions_in_pattern)
        {
            output.push_back(false);
            return;
        }
        this->data(place).sort();

        const auto & data_ref = this->data(place);

        const auto events_begin = std::begin(data_ref.events_list);
        const auto events_end = std::end(data_ref.events_list);
        auto events_it = events_begin;

        bool match = (this->pattern_has_time ?
            (this->couldMatchDeterministicParts(events_begin, events_end) && this->backtrackingMatch(events_it, events_end)) :
            this->dfaMatch(events_it, events_end));
        output.push_back(match);
    }
};

template <typename T, typename Data>
class AggregateFunctionSequenceMatchEvents final : public AggregateFunctionSequenceBase<T, Data, AggregateFunctionSequenceMatchEvents<T, Data>>
{
public:
    AggregateFunctionSequenceMatchEvents(const DataTypes & arguments, const Array & params, const String & pattern_)
        : AggregateFunctionSequenceBase<T, Data, AggregateFunctionSequenceMatchEvents<T, Data>>(arguments, params, pattern_, make_intrusive<DataTypeArray>(arguments[0])) {}

    using AggregateFunctionSequenceBase<T, Data, AggregateFunctionSequenceMatchEvents<T, Data>>::AggregateFunctionSequenceBase;

    [[nodiscard]] String getName() const override { return "sequenceMatchEvents"; }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        this->data(place).sort();
        auto result_vec = getEvents(place);
        size_t size = result_vec.size();

        ColumnArray & arr_to = assert_cast<ColumnArray &>(to);
        ColumnArray::Offsets & offsets_to = arr_to.getOffsets();

        offsets_to.push_back(offsets_to.back() + size);
        if (size)
        {
            typename ColumnVectorOrDecimal<T>::Container & data_to
                = assert_cast<ColumnVectorOrDecimal<T> &>(arr_to.getData()).getData();

            for (auto it : result_vec)
            {
                data_to.push_back(static_cast<T>(it));
            }
        }
    }

private:
    VectorWithMemoryTracking<typename Data::Timestamp> getEvents(ConstAggregateDataPtr __restrict place) const
    {
        VectorWithMemoryTracking<typename Data::Timestamp> res;
        const auto & data_ref = this->data(place);

        const auto events_begin = std::begin(data_ref.events_list);
        const auto events_end = std::end(data_ref.events_list);
        auto events_it = events_begin;

        res = this->backtrackingMatchEvents(events_it, events_end);

        return res;
    }
};

template <typename T, typename Data>
class AggregateFunctionSequenceCount final : public AggregateFunctionSequenceBase<T, Data, AggregateFunctionSequenceCount<T, Data>>
{
public:
    AggregateFunctionSequenceCount(const DataTypes & arguments, const Array & params, const String & pattern_)
        : AggregateFunctionSequenceBase<T, Data, AggregateFunctionSequenceCount<T, Data>>(arguments, params, pattern_, make_intrusive<DataTypeUInt64>()) {}

    using AggregateFunctionSequenceBase<T, Data, AggregateFunctionSequenceCount<T, Data>>::AggregateFunctionSequenceBase;

    [[nodiscard]] String getName() const override { return "sequenceCount"; }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        auto & output = assert_cast<ColumnUInt64 &>(to).getData();
        if ((this->conditions_in_pattern & this->data(place).conditions_met) != this->conditions_in_pattern)
        {
            output.push_back(0);
            return;
        }
        this->data(place).sort();
        output.push_back(count(place));
    }

private:
    UInt64 count(ConstAggregateDataPtr __restrict place) const
    {
        const auto & data_ref = this->data(place);

        const auto events_begin = std::begin(data_ref.events_list);
        const auto events_end = std::end(data_ref.events_list);
        auto events_it = events_begin;

        size_t count = 0;
        if (this->pattern_has_exclusion && !this->pattern_has_time)
        {
            while (events_it != events_end && this->dfaMatch(events_it, events_end))
                ++count;
            return count;
        }

        // check if there is a chance of matching the sequence at least once
        if (this->couldMatchDeterministicParts(events_begin, events_end))
        {
            while (events_it != events_end && this->backtrackingMatch(events_it, events_end))
                ++count;
        }

        return count;
    }
};


template <template <typename, typename> typename AggregateFunction, template <typename> typename Data>
AggregateFunctionPtr createAggregateFunctionSequenceBase(
    const std::string & name, const DataTypes & argument_types, const Array & params, const Settings *)
{
    if (params.size() != 1)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Aggregate function {} requires exactly one parameter.",
            name);

    const auto arg_count = argument_types.size();

    if (arg_count < 3)
        throw Exception(ErrorCodes::TOO_FEW_ARGUMENTS_FOR_FUNCTION, "Aggregate function {} requires at least 3 arguments.",
            name);

    if (arg_count - 1 > max_events)
        throw Exception(ErrorCodes::TOO_MANY_ARGUMENTS_FOR_FUNCTION, "Aggregate function {} supports up to {} event arguments.", name, max_events);

    const auto * time_arg = argument_types.front().get();

    for (const auto i : collections::range(1, arg_count))
    {
        const auto * cond_arg = argument_types[i].get();
        if (!isUInt8(*cond_arg))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Illegal type {} of argument {} of aggregate function {}, must be UInt8",
                            cond_arg->getName(), toString(i + 1), name);
    }

    String pattern = params.front().safeGet<std::string>();

    AggregateFunctionPtr res(createWithUnsignedIntegerType<AggregateFunction, Data>(*argument_types[0], argument_types, params, pattern));
    if (res)
        return res;

    WhichDataType which(argument_types.front().get());
    if (which.isDateTime())
        return std::make_shared<AggregateFunction<DataTypeDateTime::FieldType, Data<DataTypeDateTime::FieldType>>>(argument_types, params, pattern);
    if (which.isDate())
        return std::make_shared<AggregateFunction<DataTypeDate::FieldType, Data<DataTypeDate::FieldType>>>(argument_types, params, pattern);
    /// `DateTime64` timestamps are stored and compared as signed ticks of the column's own scale, so events that
    /// share a second still order by their sub-second part. The `(?t...)` durations stay in seconds.
    if (which.isDateTime64())
        return std::make_shared<AggregateFunction<DataTypeDateTime64::FieldType, Data<Int64>>>(argument_types, params, pattern);

    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal type {} of first argument of aggregate function {}, must be Date, DateTime, DateTime64 or an unsigned integer",
                    time_arg->getName(), name);
}

}

void registerAggregateFunctionsSequenceMatch(AggregateFunctionFactory & factory);
void registerAggregateFunctionsSequenceMatch(AggregateFunctionFactory & factory)
{
    factory.registerFunction("sequenceMatch", {createAggregateFunctionSequenceBase<AggregateFunctionSequenceMatch, AggregateFunctionSequenceMatchData>, {.description = R"DOC(Checks whether the sequence of events, ordered by the timestamp argument, contains a chain of events matching the given pattern.)DOC", .category = FunctionDocumentation::Category::AggregateFunction}});
    factory.registerFunction("sequenceCount", {createAggregateFunctionSequenceBase<AggregateFunctionSequenceCount, AggregateFunctionSequenceMatchData>, {.description = R"DOC(Counts the number of non-overlapping chains of events, ordered by the timestamp argument, that match the given pattern.)DOC", .category = FunctionDocumentation::Category::AggregateFunction}});
    factory.registerFunction("sequenceMatchEvents", {createAggregateFunctionSequenceBase<AggregateFunctionSequenceMatchEvents, AggregateFunctionSequenceMatchData>, {.description = R"DOC(A variant of sequenceMatch that returns information about the events that matched the given pattern.)DOC", .category = FunctionDocumentation::Category::AggregateFunction}});
}

}
