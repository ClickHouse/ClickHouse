#include <Processors/QueryPlan/AdaptivePrewhereStepOrderMeasurements.h>

#include <Core/Settings.h>
#include <Common/SipHash.h>

#include <algorithm>
#include <array>
#include <numeric>

namespace DB
{

namespace Setting
{
    extern const SettingsBool adaptive_prewhere_step_order;
    extern const SettingsBool allow_reorder_prewhere_conditions;
}

namespace
{

/// Measurements decay, halved, past this many rows, so that they follow the data as it changes across the files of a read.
constexpr Float64 decay_past_rows = 1 << 20;
/// A call of this many rows or more is large: a call costs about 10 µs whatever its size, so on the small blocks a step gets behind a
/// selective one the call, not the step, sets the time per row.
constexpr UInt64 min_rows_in_large_call = 16384;
/// The rows in large calls a step needs for a cost per row from them, as in eight of the smallest large calls.
constexpr Float64 min_total_rows_in_large_calls = 8 * min_rows_in_large_call;
/// Fewer granules may run on the cold caches of the read's start, or all fall in one cluster of the data.
constexpr Float64 min_granules_to_compare = 16;
/// An order of a segment gives way to one measured this many times as cheap.
constexpr Float64 max_measured_cost_ratio = 1.03;
/// An order not run while its segment decayed this many times, about 2^23 rows entering it, is measured again.
constexpr size_t max_decays_since_measured = 16;

/// B swaps ahead of A when that saves 5% of the cost of the pair that depends on the order.
constexpr Float64 swap_margin = 0.95;
/// Two steps' times per row over large calls compare only if the calls of one are at most this many times as large as the other's.
constexpr Float64 max_call_size_ratio = 2;
/// By the rows rejected, a step goes first when it rejects 10% more, or passes 10% fewer.
constexpr Float64 rejected_rows_margin = 1.1;

/// Every field is a sum over the calls.
constexpr std::array measurement_fields{
    &PrewhereStepMeasurement::calls,
    &PrewhereStepMeasurement::granules_in,
    &PrewhereStepMeasurement::read_ns,
    &PrewhereStepMeasurement::rows_in,
    &PrewhereStepMeasurement::rows_out,
    &PrewhereStepMeasurement::granules_out,
    &PrewhereStepMeasurement::large_calls,
    &PrewhereStepMeasurement::large_calls_rows_in,
    &PrewhereStepMeasurement::large_calls_rows_in_calls_passing_none,
    &PrewhereStepMeasurement::large_calls_evaluate_ns,
};
static_assert(sizeof(PrewhereStepMeasurement) == measurement_fields.size() * sizeof(Float64));

/// A hash of the measurement keys of a segment's steps, in their order.
UInt64 hashKeys(std::span<const UInt64> segment_keys)
{
    return sipHash64(reinterpret_cast<const char *>(segment_keys.data()), segment_keys.size_bytes());
}

/// Order-independent: the sum of the keys.
UInt64 hashSegment(std::span<const UInt64> segment_keys)
{
    return std::accumulate(segment_keys.begin(), segment_keys.end(), UInt64{0});
}

/// Adds `call` to `sum`, and halves `sum` past `decay_past_rows`; returns whether it did. Halving every sum keeps its ratios, the cost
/// per row and the passed shares, and weighs the older blocks half.
template <typename Measurement>
bool addAndDecay(Measurement & sum, const Measurement & call)
{
    sum += call;
    const bool decays = sum.rows_in > decay_past_rows;
    if (decays)
        sum *= 0.5;
    return decays;
}

/// Whether `mover` rejects clearly more rows than `other`, each counting the rows in its large calls passing no row once more.
/// Relative to the rows passed too, so a step rejecting 97% still yields to one rejecting 99.98%.
bool rejectsClearlyMore(const PrewhereStepMeasurement & mover, const PrewhereStepMeasurement & other)
{
    auto rejected = [](const PrewhereStepMeasurement & step) { return 1 - step.passedRows() + step.shareInCallsPassingNone(); };
    const Float64 mover_rejected = rejected(mover);
    const Float64 other_rejected = rejected(other);
    if (mover_rejected > rejected_rows_margin * other_rejected)
        return true;
    /// Counting its calls passing no row, `other` rejects every row, which a step on small calls, whose calls passing no row don't
    /// count, can't beat: the rows passed alone compare.
    if (other_rejected >= 1)
        return rejected_rows_margin * mover.passedRows() < other.passedRows();
    return rejected_rows_margin * (1 - mover_rejected) < 1 - other_rejected;
}

/// Whether the time per row over the large calls of `measurement` is known against `other`, see `movesAhead`.
bool hasComparableCostPerRow(const PrewhereStepMeasurement & measurement, const PrewhereStepMeasurement & other)
{
    /// `other` without calls yet sets no floor on call size.
    const Float64 min_average_rows_per_large_call = other.calls > 0 ? other.rows_in / other.calls / max_call_size_ratio : 0;
    return measurement.hasLargeCalls(min_average_rows_per_large_call);
}

bool movesAhead(const PrewhereStepMeasurement & mover, const PrewhereStepMeasurement & ahead)
{
    if (!mover.hasEnoughGranules() || !ahead.hasEnoughGranules())
        return false;
    /// A step's cost per row is known only over enough large calls, at most `max_call_size_ratio` times as small as the other step's:
    /// its calls' fixed cost inflates its time per row on the smaller blocks behind another step. Until both are known, as of a step
    /// on the small calls behind a selective one, the step that rejects clearly more rows, counting those in its calls passing no row,
    /// goes first.
    if (!hasComparableCostPerRow(mover, ahead) || !hasComparableCostPerRow(ahead, mover))
        return rejectsClearlyMore(mover, ahead);

    /// Per block entering the pair: a call of the step now in front. B goes ahead of A when B's cost on what A would remove is under
    /// 95% of A's cost on what B would remove.
    /// - A step whose granules passed share is well below its rows passed share empties whole granules, and saves the next step's reads.
    /// - A step's passed shares are measured behind the steps ahead of it, and are used as if independent of them.
    const Float64 granules = ahead.granules_in / ahead.calls;
    const Float64 rows = ahead.rows_in / ahead.calls;
    auto cost_on_what_it_removes = [&](const PrewhereStepMeasurement & step, const PrewhereStepMeasurement & removed_by)
    {
        return granules * (1 - removed_by.passedGranules()) * step.readCostPerGranule()
            + rows * (1 - removed_by.passedRows()) * step.evaluateCostPerRow();
    };
    return cost_on_what_it_removes(mover, ahead) < swap_margin * cost_on_what_it_removes(ahead, mover);
}

}

/// Orders a segment by swapping neighbours where `movesAhead`, as a bubble sort with at most one pass per step, as the comparisons
/// need not be transitive.
PrewhereStepOrder orderPrewhereSteps(std::span<const PrewhereStepMeasurement> steps)
{
    PrewhereStepOrder order(steps.size());
    std::iota(order.begin(), order.end(), 0);
    for (size_t pass = 0; pass < order.size(); ++pass)
    {
        bool swapped = false;
        for (size_t i = 1; i < order.size(); ++i)
        {
            if (movesAhead(steps[order[i]], steps[order[i - 1]]))
            {
                std::swap(order[i - 1], order[i]);
                swapped = true;
            }
        }
        if (!swapped)
            break;
    }
    return order;
}

std::shared_ptr<PrewhereStepMeasurementStore> makePrewhereStepMeasurementStore(const Settings & settings)
{
    if (settings[Setting::adaptive_prewhere_step_order] && settings[Setting::allow_reorder_prewhere_conditions])
        return std::make_shared<PrewhereStepMeasurementStore>();
    return nullptr;
}

void PrewhereStepMeasurement::addCall(
    UInt64 granules_in_, UInt64 granules_out_, UInt64 rows_in_, UInt64 rows_out_, UInt64 read_ns_, UInt64 evaluate_ns)
{
    const auto granules = static_cast<Float64>(granules_in_);
    const auto rows = static_cast<Float64>(rows_in_);
    const auto read_time = static_cast<Float64>(read_ns_);
    const auto evaluate_time = static_cast<Float64>(evaluate_ns);
    const bool large = rows_in_ >= min_rows_in_large_call;
    *this += {
        .calls = 1,
        .read_ns = read_time,
        .granules_in = granules,
        .granules_out = static_cast<Float64>(granules_out_),
        .rows_in = rows,
        .rows_out = static_cast<Float64>(rows_out_),
        .large_calls = large ? 1.0 : 0.0,
        .large_calls_rows_in = large ? rows : 0,
        .large_calls_rows_in_calls_passing_none = large && rows_out_ == 0 ? rows : 0,
        .large_calls_evaluate_ns = large ? evaluate_time : 0,
    };
}

bool PrewhereStepMeasurement::hasEnoughGranules() const
{
    return granules_in >= min_granules_to_compare && rows_in > 0;
}

bool PrewhereStepMeasurement::hasLargeCalls(Float64 min_average_rows_per_large_call) const
{
    return large_calls_rows_in >= min_total_rows_in_large_calls && large_calls_rows_in >= min_average_rows_per_large_call * large_calls;
}

Float64 PrewhereStepMeasurement::readCostPerGranule() const
{
    return read_ns / granules_in;
}

Float64 PrewhereStepMeasurement::evaluateCostPerRow() const
{
    return large_calls_evaluate_ns / large_calls_rows_in;
}

Float64 PrewhereStepMeasurement::passedGranules() const
{
    return granules_out / granules_in;
}

Float64 PrewhereStepMeasurement::passedRows() const
{
    return rows_out / rows_in;
}

Float64 PrewhereStepMeasurement::shareInCallsPassingNone() const
{
    return hasLargeCalls() ? large_calls_rows_in_calls_passing_none / large_calls_rows_in : 0;
}

PrewhereStepMeasurement & PrewhereStepMeasurement::operator+=(const PrewhereStepMeasurement & other)
{
    for (const auto field : measurement_fields)
        this->*field += other.*field;
    return *this;
}

PrewhereStepMeasurement & PrewhereStepMeasurement::operator*=(Float64 weight)
{
    for (const auto field : measurement_fields)
        this->*field *= weight;
    return *this;
}

bool PrewhereOrderMeasurement::hasEnoughGranules() const
{
    return granules_in >= min_granules_to_compare && rows_in > 0;
}

Float64 PrewhereOrderMeasurement::costPerRow() const
{
    return ns / rows_in;
}

PrewhereOrderMeasurement & PrewhereOrderMeasurement::operator+=(const PrewhereOrderMeasurement & other)
{
    granules_in += other.granules_in;
    rows_in += other.rows_in;
    ns += other.ns;
    return *this;
}

PrewhereOrderMeasurement & PrewhereOrderMeasurement::operator*=(Float64 weight)
{
    granules_in *= weight;
    rows_in *= weight;
    ns *= weight;
    return *this;
}

void PrewhereStepMeasurementStore::add(
    UInt64 measurement_key,
    const PrewhereStepMeasurement & step_call,
    std::span<const UInt64> segment_keys,
    const PrewhereOrderMeasurement & order_call)
{
    std::lock_guard lock(mutex);
    addAndDecay(step_measurements[measurement_key], step_call);
    if (!segment_keys.empty())
        addSegment(segment_keys, order_call);
}

PrewhereStepOrder PrewhereStepMeasurementStore::chooseOrder(std::span<const UInt64> segment_keys)
{
    std::lock_guard lock(mutex);
    VectorWithMemoryTracking<PrewhereStepMeasurement> measurements;
    for (const auto measurement_key : segment_keys)
        measurements.push_back(step_measurements[measurement_key]);
    return chooseOrderByTrial(segment_keys, orderPrewhereSteps(measurements));
}

PrewhereStepOrder PrewhereStepMeasurementStore::SegmentOrder::stepOrder(
    std::span<const UInt64> planned_keys, const PrewhereStepOrder & proposed) const
{
    PrewhereStepOrder steps;
    for (const UInt64 key : segment_keys)
        steps.push_back(static_cast<size_t>(std::ranges::find(planned_keys, key) - planned_keys.begin()));
    /// Not each step once if a hash collides, of two segments or of two steps' keys: such an order runs as proposed.
    return std::ranges::is_permutation(steps, proposed) ? steps : proposed;
}

bool PrewhereStepMeasurementStore::Segment::needsNewTrial(const SegmentOrder & order) const
{
    return decays - order.decays_at_add >= max_decays_since_measured;
}

bool PrewhereStepMeasurementStore::Segment::isInTrial(const SegmentOrder & order) const
{
    return !order.measurement.hasEnoughGranules() || needsNewTrial(order);
}

const PrewhereStepMeasurementStore::SegmentOrder * PrewhereStepMeasurementStore::Segment::cheapestMeasured() const
{
    const SegmentOrder * cheapest = nullptr;
    for (const auto & [_, order] : orders)
        if (!isInTrial(order) && (!cheapest || order.measurement.costPerRow() < cheapest->measurement.costPerRow()))
            cheapest = &order;
    return cheapest;
}

void PrewhereStepMeasurementStore::addSegment(std::span<const UInt64> segment_keys, const PrewhereOrderMeasurement & call)
{
    auto & segment = segments[hashSegment(segment_keys)];
    auto & order = segment.orders[hashKeys(segment_keys)];
    /// An order measured again starts over, rather than mixing what it cost long ago into what it costs now.
    if (segment.needsNewTrial(order))
        order.measurement = {};
    if (order.segment_keys.empty())
        order.segment_keys.assign(segment_keys.begin(), segment_keys.end());
    if (addAndDecay(order.measurement, call))
        ++segment.decays;
    order.decays_at_add = segment.decays;
}

/// Trial before accept: an order's cost shows only when it runs, as a step costs differently in another position.
PrewhereStepOrder PrewhereStepMeasurementStore::chooseOrderByTrial(std::span<const UInt64> segment_keys, PrewhereStepOrder proposed)
{
    VectorWithMemoryTracking<UInt64> proposed_keys;
    for (const size_t step : proposed)
        proposed_keys.push_back(segment_keys[step]);

    auto & segment = segments[hashSegment(segment_keys)];
    auto & proposal = segment.orders[hashKeys(proposed_keys)];
    /// In trial: the proposal runs until `min_granules_to_compare` granules have entered it, and again once its cost is stale.
    if (segment.isInTrial(proposal))
        return proposed;

    /// No current order out of trial to compare with: the proposal becomes it.
    if (!segment.last_run || segment.isInTrial(*segment.last_run))
        segment.last_run = &proposal;
    auto clearly_cheaper = [&](const SegmentOrder & order)
    { return max_measured_cost_ratio * order.measurement.costPerRow() <= segment.last_run->measurement.costPerRow(); };
    /// Accepted: the proposal is cheaper than the current order by `max_measured_cost_ratio`.
    if (clearly_cheaper(proposal))
        segment.last_run = &proposal;
    /// Not accepted, but the cheapest order out of trial is cheaper by `max_measured_cost_ratio`: it becomes the current order.
    else if (const auto * cheapest = segment.cheapestMeasured(); clearly_cheaper(*cheapest))
        segment.last_run = cheapest;
    /// Otherwise the current order keeps running.
    return segment.last_run->stepOrder(segment_keys, proposed);
}

}
