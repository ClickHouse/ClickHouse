#include <Processors/QueryPlan/AdaptivePrewhereStepOrderMeasurements.h>

#include <array>
#include <ranges>

namespace DB
{

namespace
{

/// A step's measurements are halved each time its `rows_in` passes this, so that they follow the data as it changes during a read.
constexpr Float64 decay_past_rows = 1 << 20;
/// A call of at least this many rows is large. A call has a fixed cost of about 10 µs, which dominates the time per row of a small
/// call, so a step's evaluation cost per row is taken from its large calls only.
constexpr UInt64 min_rows_in_large_call = 16384;
/// A step's evaluation cost per row is known once its large calls add up to this many rows.
constexpr Float64 min_total_rows_in_large_calls = 8 * min_rows_in_large_call;
/// A step or an order is compared only once it is measured on this many granules. Fewer may all have run on cold caches at the read's
/// start, or come from one cluster of the data.
constexpr Float64 min_granules_to_compare = 16;
/// An order passes its trial if the current order costs at least this many times its cost per row.
constexpr Float64 min_cost_ratio_to_accept = 1.03;
/// An order's cost is stale once this many rows entered its segment since the order's last call, as the data changes during a read:
/// the order goes on trial again.
constexpr Float64 min_recheck_rows = 1 << 23;

/// A step moves ahead of its neighbor only if that saves 5% of the part of the pair's cost that depends on their order.
constexpr Float64 swap_margin = 0.95;
/// Two steps' costs per row are compared only if the calls of one are at most this many times as large as the other's, on average.
constexpr Float64 max_call_size_ratio = 2;
/// When the costs aren't known, a step moves ahead if it rejects 10% more rows than its neighbor, or its neighbor passes 10% more.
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

bool hasEnoughGranules(const PrewhereStepMeasurement & step)
{
    return step.granules_in >= min_granules_to_compare && step.rows_in > 0;
}

bool hasLargeCalls(const PrewhereStepMeasurement & step)
{
    return step.large_calls_rows_in >= min_total_rows_in_large_calls;
}

Float64 readCostPerGranule(const PrewhereStepMeasurement & step)
{
    return step.read_ns / step.granules_in;
}

Float64 evaluateCostPerRow(const PrewhereStepMeasurement & step)
{
    return step.large_calls_evaluate_ns / step.large_calls_rows_in;
}

/// The shares of the granules and rows reaching the step that it passes.
Float64 passedGranules(const PrewhereStepMeasurement & step)
{
    return step.granules_out / step.granules_in;
}

Float64 passedRows(const PrewhereStepMeasurement & step)
{
    return step.rows_out / step.rows_in;
}

/// The share of the rows of the large calls that are in calls passing no row: the next step isn't called on those. 0 without enough
/// large calls. Small calls aren't counted, as they pass no row far more often.
Float64 shareInCallsPassingNone(const PrewhereStepMeasurement & step)
{
    return hasLargeCalls(step) ? step.large_calls_rows_in_calls_passing_none / step.large_calls_rows_in : 0;
}

bool hasEnoughGranules(const PrewhereOrderMeasurement & order)
{
    return order.granules_in >= min_granules_to_compare && order.rows_in > 0;
}

Float64 costPerRow(const PrewhereOrderMeasurement & order)
{
    return order.ns / order.rows_in;
}

/// Halving every field keeps the ratios (cost per row, shares passed) and halves the weight of the older calls.
void addAndDecay(PrewhereStepMeasurement & sum, const PrewhereStepMeasurement & call)
{
    sum += call;
    if (sum.rows_in > decay_past_rows)
        for (const auto field : measurement_fields)
            sum.*field *= 0.5;
}

void addAndDecay(PrewhereOrderMeasurement & sum, const PrewhereOrderMeasurement & call)
{
    sum += call;
    if (sum.rows_in > decay_past_rows)
        sum = {.granules_in = sum.granules_in / 2, .rows_in = sum.rows_in / 2, .ns = sum.ns / 2};
}

/// Whether `mover` rejects clearly more rows than `other`. A row in a large call that passed no row counts twice. The rows passed are
/// compared too, so that a step rejecting 99.98% moves ahead of one rejecting 97%.
bool rejectsClearlyMore(const PrewhereStepMeasurement & mover, const PrewhereStepMeasurement & other)
{
    auto rejected = [](const PrewhereStepMeasurement & step) { return 1 - passedRows(step) + shareInCallsPassingNone(step); };
    const Float64 mover_rejected = rejected(mover);
    const Float64 other_rejected = rejected(other);
    if (mover_rejected > rejected_rows_margin * other_rejected)
        return true;
    /// `other` rejects every row once its calls passing no row are counted twice. A `mover` on small calls, whose such calls aren't
    /// counted, can't reach that, so only the rows passed are compared.
    if (other_rejected >= 1)
        return rejected_rows_margin * passedRows(mover) < passedRows(other);
    return rejected_rows_margin * (1 - mover_rejected) < 1 - other_rejected;
}

/// Whether the cost per row of `measurement` can be compared with that of `other`, see `max_call_size_ratio`.
bool hasComparableCostPerRow(const PrewhereStepMeasurement & measurement, const PrewhereStepMeasurement & other)
{
    /// `other` without calls yet sets no floor on call size.
    const Float64 min_average_rows_per_large_call = other.calls > 0 ? other.rows_in / other.calls / max_call_size_ratio : 0;
    return hasLargeCalls(measurement) && measurement.large_calls_rows_in >= min_average_rows_per_large_call * measurement.large_calls;
}

bool movesAhead(const PrewhereStepMeasurement & mover, const PrewhereStepMeasurement & ahead)
{
    if (!hasEnoughGranules(mover) || !hasEnoughGranules(ahead))
        return false;
    /// Without comparable costs per row, as for a step that gets small calls behind a selective one, order by the rows rejected.
    if (!hasComparableCostPerRow(mover, ahead) || !hasComparableCostPerRow(ahead, mover))
        return rejectsClearlyMore(mover, ahead);

    /// Per block entering the pair, taken as an average call of `ahead`: `mover` goes first if its cost on what `ahead` removes is
    /// under 95% of the cost of `ahead` on what `mover` removes. Reads are costed per granule, so a step that empties whole granules
    /// saves the next step's reads. A step's passed shares are measured behind the steps that ran ahead of it, and used as if
    /// independent of them.
    const Float64 granules = ahead.granules_in / ahead.calls;
    const Float64 rows = ahead.rows_in / ahead.calls;
    auto cost_on_what_it_removes = [&](const PrewhereStepMeasurement & step, const PrewhereStepMeasurement & removed_by)
    {
        return granules * (1 - passedGranules(removed_by)) * readCostPerGranule(step)
            + rows * (1 - passedRows(removed_by)) * evaluateCostPerRow(step);
    };
    return cost_on_what_it_removes(mover, ahead) < swap_margin * cost_on_what_it_removes(ahead, mover);
}

}

/// A bubble sort by `movesAhead`, limited to one pass per step: `movesAhead` need not be transitive, so an unlimited sort might not
/// end.
PrewhereStepOrder orderPrewhereSteps(std::span<const PrewhereStepMeasurement> steps)
{
    PrewhereStepOrder order(std::from_range, std::views::iota(size_t{0}, steps.size()));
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

void PrewhereStepMeasurement::addCall(
    UInt64 granules_in_, UInt64 granules_out_, UInt64 rows_in_, UInt64 rows_out_, UInt64 read_ns_, UInt64 evaluate_ns)
{
    const auto rows = static_cast<Float64>(rows_in_);
    const bool large = rows_in_ >= min_rows_in_large_call;
    *this += {
        .calls = 1,
        .read_ns = static_cast<Float64>(read_ns_),
        .granules_in = static_cast<Float64>(granules_in_),
        .granules_out = static_cast<Float64>(granules_out_),
        .rows_in = rows,
        .rows_out = static_cast<Float64>(rows_out_),
        .large_calls = large ? 1.0 : 0.0,
        .large_calls_rows_in = large ? rows : 0,
        .large_calls_rows_in_calls_passing_none = large && rows_out_ == 0 ? rows : 0,
        .large_calls_evaluate_ns = large ? static_cast<Float64>(evaluate_ns) : 0,
    };
}

PrewhereStepMeasurement & PrewhereStepMeasurement::operator+=(const PrewhereStepMeasurement & other)
{
    for (const auto field : measurement_fields)
        this->*field += other.*field;
    return *this;
}

PrewhereOrderMeasurement & PrewhereOrderMeasurement::operator+=(const PrewhereOrderMeasurement & other)
{
    granules_in += other.granules_in;
    rows_in += other.rows_in;
    ns += other.ns;
    return *this;
}

PrewhereStepMeasurementStore::Segment & PrewhereStepMeasurementStore::getSegment(std::span<const UInt64> planned_keys)
{
    std::lock_guard lock(mutex);
    const auto [it, inserted] = segments.try_emplace(VectorWithMemoryTracking<UInt64>(std::from_range, planned_keys));
    auto & segment = it->second;
    if (inserted)
    {
        segment.planned_keys = it->first;
        segment.current.assign_range(std::views::iota(size_t{0}, planned_keys.size()));
    }
    return segment;
}

void PrewhereStepMeasurementStore::add(
    UInt64 measurement_key,
    const PrewhereStepMeasurement & step_call,
    Segment * segment,
    const PrewhereStepOrder & order,
    const PrewhereOrderMeasurement & segment_call)
{
    std::lock_guard lock(mutex);
    addAndDecay(step_measurements[measurement_key], step_call);
    if (!segment)
        return;
    auto & cost = segment->costs[order];
    /// A stale cost starts over, so that what the order cost long ago isn't mixed into what it costs now.
    if (segment->isStale(cost))
        cost.calls = {};
    addAndDecay(cost.calls, segment_call);
    segment->rows_in += segment_call.rows_in;
    cost.segment_rows_in_at_last_call = segment->rows_in;
}

bool PrewhereStepMeasurementStore::Segment::isStale(const OrderCost & cost) const
{
    return rows_in - cost.segment_rows_in_at_last_call >= min_recheck_rows;
}

bool PrewhereStepMeasurementStore::Segment::isOnTrial(const OrderCost & cost) const
{
    return !hasEnoughGranules(cost.calls) || isStale(cost);
}

/// The model (`orderPrewhereSteps`) proposes an order from the steps' measurements. A step's cost is measured where it ran, so an
/// order's cost is known only after the order ran: a proposal goes on trial before it becomes the current order.
/// - An order is on trial until `min_granules_to_compare` granules of it are measured. A proposal on trial runs on every row subgroup.
/// - It passes the trial if it is `min_cost_ratio_to_accept` times cheaper than the current order, whose cost comes from the row
///   subgroups the current order ran on: it becomes the current order. If it fails, the current order keeps running.
/// - A proposal that failed goes on trial again only once its cost is stale (`min_recheck_rows`); its cost then starts over.
/// - Whenever the proposal isn't on trial, the current order gives way to the cheapest order not on trial, proposed or not, if that
///   one is cheaper by the same ratio or the current order is itself on trial.
PrewhereStepOrder PrewhereStepMeasurementStore::chooseOrder(Segment & segment)
{
    std::lock_guard lock(mutex);
    VectorWithMemoryTracking<PrewhereStepMeasurement> measurements;
    for (const auto measurement_key : segment.planned_keys)
        measurements.push_back(step_measurements[measurement_key]);
    auto proposed = orderPrewhereSteps(measurements);

    auto & costs = segment.costs;
    const auto proposal = costs.try_emplace(proposed).first;
    if (segment.isOnTrial(proposal->second))
        return proposed;

    auto cheapest = proposal;
    for (auto order = costs.begin(); order != costs.end(); ++order)
        if (!segment.isOnTrial(order->second) && costPerRow(order->second.calls) < costPerRow(cheapest->second.calls))
            cheapest = order;
    const auto & current = costs[segment.current];
    if (segment.isOnTrial(current) || min_cost_ratio_to_accept * costPerRow(cheapest->second.calls) <= costPerRow(current.calls))
        segment.current = cheapest->first;
    return segment.current;
}

}
