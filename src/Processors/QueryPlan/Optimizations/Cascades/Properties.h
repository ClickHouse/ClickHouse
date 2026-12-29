#pragma once

#include <Core/Names.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/SortDescription.h>
#include <Columns/Collator.h>
#include <base/types.h>
#include <base/sanitizer_defs.h>
#include <vector>
#include <functional>
#include <memory>
#include <boost/functional/hash.hpp>

namespace DB
{

class StorageLayoutFunction;
using StorageLayoutFunctionPtr = std::shared_ptr<const StorageLayoutFunction>;

/// A set of columns, but each column can also have multiple equivalent names derived from equality predicates
using DistributionColumns = VectorWithMemoryTracking<NameSet>;

struct DistributionDescription
{
    DistributionColumns columns;    /// Columns by which data is distributed. E.g. for shuffle exchange or partitioned table scan.
    /// Type each key is cast to before hashing (parallel to `columns`; empty when the raw
    /// types agree). Aligns buckets across both sides of a shuffle join.
    Names hash_type_names;
    /// Set when a table read divides the rows, not the hash of an exchange: a row is on the node that
    /// reads the partitions or the key range with its value of this function (see `StorageLayoutFunction`). `columns` are then
    /// the arguments of the function, in its order. Rows divided by one function in two inputs are
    /// co-located; rows divided by a function and rows hashed by an exchange are not.
    StorageLayoutFunctionPtr layout_function;
    bool is_replicated = false;     /// All data is replicated to all nodes, so any distribution is satisfied. E.g. for small tables that are broadcasted to all nodes.
    size_t node_count = 1;          /// Number of nodes among which data is distributed. E.g. for a shuffle exchange or a partitioned read.
    /// In a requirement: the input must have this distribution already, `DistributionEnforcer` must not add
    /// an exchange to make it. In the properties of an expression: the expression has its distribution
    /// without such an exchange, so it satisfies such a requirement. Exchanges that an operator below
    /// needs for its own work, for example the shuffles of a shuffle join, do not count.
    /// Only a requirement with distribution columns can have it: without columns nothing gets the mark.
    bool without_enforcer = false;

    /// Two layout functions are equal when they have the same structure, see `StorageLayoutFunction::equals`.
    bool operator==(const DistributionDescription & other) const;

    void dump(WriteBuffer & out) const;
    [[nodiscard]] String dump() const;
};

/// 0 when there is no layout function.
size_t hashOfLayoutFunction(const StorageLayoutFunctionPtr & layout_function);

/// How one node's streams relate to each other. `sorting` always describes each single
/// stream; the layout says what crossing a stream boundary means.
enum class StreamLayout : uint8_t
{
    Unknown,    /// several streams with no relation (reads, joins, exchange receive sides)
    Single,     /// one stream per node
    Disjoint,   /// streams disjoint on `stream_disjoint_columns`: rows equal on them share a stream
};

struct ExpressionProperties
{
    SortDescription sorting;
    DistributionDescription distribution;
    StreamLayout stream_layout = StreamLayout::Unknown;
    DistributionColumns stream_disjoint_columns;    /// Nonempty exactly for `Disjoint`; set via `setDisjointStreams`
    /// The sorting is required by a window (`SortingStep::isWindowSorting`). The enforced `SortingStep` carries it, so that
    /// reading in order applies the restrictions of a window sorting to it. Every rule that passes a required sorting on
    /// to an input passes this mark with it, and the expressions that deliver such a sorting keep it in their properties.
    /// It does not take part in `isSatisfiedBy`.
    bool sorting_for_window = false;
    /// Each node sends the buckets of a two-level aggregation in ascending order, from one stream. A
    /// memory-efficient merge of aggregation states requires it from its input. The match is exact: one
    /// stream is slower than several, so only a consumer that requires the order gets such an input.
    bool aggregation_buckets_in_order = false;

    /// Marks the streams disjoint on the columns (must be nonempty sets). Orders the column
    /// sets canonically, so equal layouts compare and hash equal (disjointness has no key order).
    void setDisjointStreams(DistributionColumns columns);

    bool operator==(const ExpressionProperties & other) const = default;

    [[nodiscard]] bool isSatisfiedBy(const ExpressionProperties & existing_properties) const;

    static bool isSortingSatisfiedBy(const SortDescription & required, const SortDescription & existing);
    static bool isDistributionSatisfiedBy(const DistributionDescription & required, const DistributionDescription & existing);
    static bool isStreamLayoutSatisfiedBy(const ExpressionProperties & required, const ExpressionProperties & existing);

    void dump(WriteBuffer & out) const;
    [[nodiscard]] String dump() const;
};

struct ExpressionPropertiesHash
{
    NO_SANITIZE_UNSIGNED_OVERFLOW
    size_t operator()(const ExpressionProperties & props) const
    {
        size_t h = std::hash<size_t>()(props.distribution.node_count);
        boost::hash_combine(h, props.distribution.is_replicated);
        boost::hash_combine(h, props.distribution.without_enforcer);
        for (const auto & col_set : props.distribution.columns)
        {
            /// Equal sets must hash equally regardless of insertion order.
            size_t set_hash = 0;
            for (const auto & name : col_set)
                set_hash += std::hash<String>()(name);
            boost::hash_combine(h, set_hash);
        }
        for (const auto & type_name : props.distribution.hash_type_names)
            boost::hash_combine(h, type_name);
        /// Only when present, so that the hash of a distribution with no layout function does not change.
        if (props.distribution.layout_function)
            boost::hash_combine(h, hashOfLayoutFunction(props.distribution.layout_function));
        boost::hash_combine(h, static_cast<UInt8>(props.stream_layout));
        boost::hash_combine(h, props.sorting_for_window);
        boost::hash_combine(h, props.aggregation_buckets_in_order);
        for (const auto & col_set : props.stream_disjoint_columns)
        {
            /// Equal sets must hash equally regardless of insertion order.
            size_t set_hash = 0;
            for (const auto & name : col_set)
                set_hash += std::hash<String>()(name);
            boost::hash_combine(h, set_hash);
        }
        /// Hash exactly the fields SortColumnDescription::operator== compares, so the hash is
        /// consistent with equality (`ORDER BY k ASC` and k DESC must hash differently).
        for (const auto & col : props.sorting)
        {
            boost::hash_combine(h, col.column_name);
            boost::hash_combine(h, col.direction);
            boost::hash_combine(h, col.nulls_direction);
            if (col.collator)
                boost::hash_combine(h, col.collator->getLocale());
        }
        return h;
    }
};

/// Composite key for tracking which (rule, properties) pairs have been applied.
struct RulePropertiesKey
{
    const void * rule_ptr = nullptr;  /// Address of the rule (stable for the optimizer's lifetime)
    ExpressionProperties properties;

    bool operator==(const RulePropertiesKey & other) const = default;
};

struct RulePropertiesKeyHash
{
    size_t operator()(const RulePropertiesKey & key) const
    {
        size_t h = std::hash<const void *>()(key.rule_ptr);
        boost::hash_combine(h, ExpressionPropertiesHash()(key.properties));
        return h;
    }
};

}
