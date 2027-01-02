#include <Processors/Merges/Algorithms/AggregatingSortedAlgorithm.h>

#include <Columns/ColumnAggregateFunction.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/NestedUtils.h>
#include <Common/Arena.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

AggregatingSortedAlgorithm::ColumnsDefinition::ColumnsDefinition() = default;
AggregatingSortedAlgorithm::ColumnsDefinition::ColumnsDefinition(ColumnsDefinition &&) noexcept = default;
AggregatingSortedAlgorithm::ColumnsDefinition::~ColumnsDefinition() = default;

static AggregatingSortedAlgorithm::ColumnsDefinition defineColumns(
    const Block & header, const PositionalSortDescription & description, bool allow_tuple_element_aggregation)
{
    AggregatingSortedAlgorithm::ColumnsDefinition def = {};
    def.allow_tuple_element_aggregation = allow_tuple_element_aggregation;
    const Block header_flatten = allow_tuple_element_aggregation
        ? Nested::flattenTupleRecursive(header)
        : header;
    size_t num_columns = header_flatten.columns();
    const NameSet sorting_key = getSortColumnNames(description, header);

    /// Fill in the column numbers that need to be aggregated.
    for (size_t i = 0; i < num_columns; ++i)
    {
        const ColumnWithTypeAndName & column = header_flatten.safeGetByPosition(i);

        /// We leave only states of aggregate functions.
        if (!dynamic_cast<const DataTypeAggregateFunction *>(column.type.get())
            && !dynamic_cast<const DataTypeCustomSimpleAggregateFunction *>(column.type->getCustomName()))
        {
            def.column_numbers_not_to_aggregate.push_back(i);
            continue;
        }

        /// Included into PK?
        if (sorting_key.contains(column.name))
        {
            def.column_numbers_not_to_aggregate.push_back(i);
            continue;
        }

        if (const auto * simple = dynamic_cast<const DataTypeCustomSimpleAggregateFunction *>(column.type->getCustomName()))
        {
            auto type = recursiveRemoveLowCardinality(column.type);
            if (type.get() == column.type.get())
                type = nullptr;

            // simple aggregate function
            AggregatingSortedAlgorithm::SimpleAggregateDescription desc(simple->getFunction(), i, type, column.type);
            if (desc.function->allocatesMemoryInArena())
                def.allocates_memory_in_arena = true;

            def.columns_to_simple_aggregate.emplace_back(std::move(desc));
        }
        else
        {
            // standard aggregate function
            def.columns_to_aggregate.emplace_back(i);
        }
    }

    return def;
}

/// Remove constants and LowCardinality for SimpleAggregateFunction
static void preprocessChunk(Chunk & chunk, const AggregatingSortedAlgorithm::ColumnsDefinition & def)
{
    auto num_rows = chunk.getNumRows();
    auto columns = chunk.detachColumns();
    if (def.allow_tuple_element_aggregation)
        columns = Nested::flattenTupleColumnsRecursive(*def.origin_header, columns);
    for (const auto & desc : def.columns_to_simple_aggregate)
        if (desc.nested_type)
            columns[desc.column_number] = recursiveRemoveLowCardinality(columns[desc.column_number]);

    chunk.setColumns(std::move(columns), num_rows);
}

/// Return back LowCardinality for SimpleAggregateFunction
static void postprocessChunk(Chunk & chunk, const AggregatingSortedAlgorithm::ColumnsDefinition & def)
{
    size_t num_rows = chunk.getNumRows();
    auto columns = chunk.detachColumns();

    for (const auto & desc : def.columns_to_simple_aggregate)
    {
        if (desc.nested_type)
        {
            const auto & from_type = desc.nested_type;
            const auto & to_type = desc.real_type;
            columns[desc.column_number] = recursiveLowCardinalityTypeConversion(columns[desc.column_number], from_type, to_type);
        }
    }
    if (def.allow_tuple_element_aggregation)
        columns = Nested::reconstructTupleColumnsRecursive(*def.origin_header, columns);

    chunk.setColumns(std::move(columns), num_rows);
}


AggregatingSortedAlgorithm::SimpleAggregateDescription::SimpleAggregateDescription(
    AggregateFunctionPtr function_, size_t column_number_,
    DataTypePtr nested_type_, DataTypePtr real_type_)
    : function(std::move(function_)), column_number(column_number_)
    , nested_type(std::move(nested_type_)), real_type(std::move(real_type_))
{
    add_function = function->getAddressOfAddFunction();
    state.reset(function->sizeOfData(), function->alignOfData());
    identity_on_single_value = DataTypeCustomSimpleAggregateFunction::isIdentityOnSingleValue(function);
}

void AggregatingSortedAlgorithm::SimpleAggregateDescription::createState()
{
    if (created)
        return;
    function->create(state.data());
    created = true;
}

void AggregatingSortedAlgorithm::SimpleAggregateDescription::destroyState()
{
    if (!created)
        return;
    function->destroy(state.data());
    created = false;
}

/// Explicitly destroy aggregation state if the stream is terminated
AggregatingSortedAlgorithm::SimpleAggregateDescription::~SimpleAggregateDescription()
{
    destroyState();
}


AggregatingSortedAlgorithm::AggregatingMergedData::AggregatingMergedData(
    UInt64 max_block_size_rows_,
    UInt64 max_block_size_bytes_,
    std::optional<size_t> max_dynamic_subcolumns_,
    ColumnsDefinition & def_)
    : MergedData(false, max_block_size_rows_, max_block_size_bytes_, max_dynamic_subcolumns_), def(def_)
{
}

void AggregatingSortedAlgorithm::AggregatingMergedData::initialize(const DB::Block & header, const IMergingAlgorithm::Inputs & inputs)
{
    MergedData::initialize(header, inputs);

    for (const auto & desc : def.columns_to_simple_aggregate)
    {
        /// Remove LowCardinality from columns if needed. It's important to use columns initialized in
        /// MergedData::initialize to keep correct dynamic structure of some columns (like JSON/Dynamic).
        if (desc.nested_type)
        {
            /// See `SummingSortedAlgorithm::SummingMergedData::initialize` for why the two-step form is
            /// needed: the argument's implicit `MutableColumnPtr -> ColumnPtr` temporary must die
            /// before `assumeMutable` checks `use_count() == 1`.
            ColumnPtr column_without_lc = recursiveRemoveLowCardinality(std::move(columns[desc.column_number]));
            columns[desc.column_number] = column_without_lc->assumeMutable();
        }
    }

    initAggregateDescription();

    /// Just to make startGroup() simpler.
    if (def.allocates_memory_in_arena)
    {
        def.arena = std::make_unique<Arena>();
        def.arena_size = def.arena->allocatedBytes();
    }
}

void AggregatingSortedAlgorithm::AggregatingMergedData::startGroup(SortCursor & cursor)
{
    auto & raw_columns = cursor->all_columns;
    size_t row = cursor->getRow();

    /// We will write the data for the group. We copy the values of ordinary columns.
    for (auto column_number : def.column_numbers_not_to_aggregate)
        columns[column_number]->insertFrom(*raw_columns[column_number], row);

    /// Add the empty aggregation state to the aggregate columns and merge the first row into it.
    /// (A one-row group cannot be made cheaper here: insertFrom of ColumnAggregateFunction is itself a create + merge.)
    for (auto & desc : def.columns_to_aggregate)
    {
        desc.column->insertDefault();
        desc.column->insertMergeFrom(*raw_columns[desc.column_number], row);
    }

    /// Frequent Arena creation may be too costly, because we have to increment the atomic
    /// ProfileEvents counters when creating the first Chunk -- e.g. SELECT with
    /// SimpleAggregateFunction(String) in PK and lots of groups may produce ~1.5M of
    /// ArenaAllocChunks atomic increments, while LOCK is too costly for CPU
    /// (~10% overhead here).
    /// To avoid this, reset arena if and only if:
    /// - arena is required (i.e. SimpleAggregateFunction(any, String) in PK),
    /// - arena was used in the previous groups.
    if (def.allocates_memory_in_arena && def.arena->allocatedBytes() > def.arena_size)
    {
        def.arena = std::make_unique<Arena>();
        def.arena_size = def.arena->allocatedBytes();
    }

    /// For functions that are the identity on a single value, the first row is only remembered: if the group
    /// turns out to have one row, it is copied with insertFrom in finishGroup without touching the state.
    /// The cursor's columns stay valid until the next consume(), so the deferred row must be materialized
    /// before merge() returns (see materializeDeferredRow).
    for (auto & desc : def.columns_to_simple_aggregate)
    {
        if (desc.identity_on_single_value)
            continue;

        desc.createState();
        desc.add_function(desc.function.get(), desc.state.data(), &raw_columns[desc.column_number], row, def.arena.get());
    }

    first_row_columns = &raw_columns;
    first_row = row;
    first_row_deferred = true;

    is_group_started = true;
}

void AggregatingSortedAlgorithm::AggregatingMergedData::materializeDeferredRow()
{
    if (!first_row_deferred)
        return;

    for (auto & desc : def.columns_to_simple_aggregate)
    {
        if (!desc.identity_on_single_value)
            continue;

        desc.createState();
        desc.add_function(desc.function.get(), desc.state.data(), &(*first_row_columns)[desc.column_number], first_row, def.arena.get());
    }

    first_row_deferred = false;
}

void AggregatingSortedAlgorithm::AggregatingMergedData::finishGroup()
{
    /// Write the simple aggregation result for the current group.
    for (auto & desc : def.columns_to_simple_aggregate)
    {
        if (first_row_deferred && desc.identity_on_single_value)
        {
            desc.column->insertFrom(*(*first_row_columns)[desc.column_number], first_row);
            continue;
        }

        desc.function->insertResultInto(desc.state.data(), *desc.column, def.arena.get());
        desc.destroyState();
    }

    first_row_deferred = false;
    is_group_started = false;
    ++total_merged_rows;
    ++merged_rows;
    /// TODO: sum_blocks_granularity += block_size;
}

void AggregatingSortedAlgorithm::AggregatingMergedData::addRow(SortCursor & cursor)
{
    if (!is_group_started)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't add a row to the group because it was not started.");

    materializeDeferredRow();

    auto & raw_columns = cursor->all_columns;
    size_t row = cursor->getRow();

    for (auto & desc : def.columns_to_aggregate)
        desc.column->insertMergeFrom(*raw_columns[desc.column_number], row);

    for (auto & desc : def.columns_to_simple_aggregate)
        desc.add_function(desc.function.get(), desc.state.data(), &raw_columns[desc.column_number], row, def.arena.get());
}

Chunk AggregatingSortedAlgorithm::AggregatingMergedData::pull()
{
    if (is_group_started)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't pull chunk because group was not finished.");

    auto chunk = MergedData::pull();
    postprocessChunk(chunk, def);

    initAggregateDescription();

    return chunk;
}

void AggregatingSortedAlgorithm::AggregatingMergedData::initAggregateDescription()
{
    for (auto & desc : def.columns_to_simple_aggregate)
        desc.column = columns[desc.column_number].get();

    for (auto & desc : def.columns_to_aggregate)
        desc.column = typeid_cast<ColumnAggregateFunction *>(columns[desc.column_number].get());
}


AggregatingSortedAlgorithm::AggregatingSortedAlgorithm(
    SharedHeader header_,
    size_t num_inputs,
    PositionalSortDescription description_,
    size_t max_block_size_rows_,
    size_t max_block_size_bytes_,
    std::optional<size_t> max_dynamic_subcolumns_,
    bool allow_tuple_element_aggregation_)
    : IMergingAlgorithmWithDelayedChunk(header_, num_inputs, description_)
    , columns_definition(defineColumns(*header_, description_, allow_tuple_element_aggregation_))
    , merged_data(max_block_size_rows_, max_block_size_bytes_, max_dynamic_subcolumns_, columns_definition)
{
    columns_definition.origin_header = header_;
    columns_definition.origin_description = description;
}

void AggregatingSortedAlgorithm::initialize(Inputs inputs)
{
    /// Always use origin_description (the positions in the un-flattened header) for removeReplicatedFromSortingColumns,
    /// because `header` may be flattened below when allow_tuple_element_aggregation is enabled.
    /// This eliminates the implicit dependency on call order and keeps it consistent with consume().
    removeReplicatedFromSortingColumns(inputs, columns_definition.origin_description);
    removeConstAndSparse(inputs);
    if (columns_definition.allow_tuple_element_aggregation)
    {
        header = std::make_shared<Block>(Nested::flattenTupleRecursive(*header));
        description = bindSortDescription(getNamedSortDescription(description, *columns_definition.origin_header), *header);
    }

    /// Preprocess chunks before initializing merged data to ensure
    /// that the flattened header and input columns have matching structure.
    for (auto & input : inputs)
        if (input.chunk)
            preprocessChunk(input.chunk, columns_definition);

    merged_data.initialize(*header, inputs);
    initializeQueue(std::move(inputs));
}

void AggregatingSortedAlgorithm::consume(Input & input, size_t source_num)
{
    /// Always use origin_description (the positions in the un-flattened header),
    /// since `header` may have been flattened in initialize() and column positions would differ.
    removeReplicatedFromSortingColumns(input, columns_definition.origin_description);
    removeConstAndSparse(input);
    preprocessChunk(input.chunk, columns_definition);
    updateCursor(input, source_num);
}

IMergingAlgorithm::Status AggregatingSortedAlgorithm::merge()
{
    /// We take the rows in the correct order and put them in `merged_block`, while the rows are no more than `max_block_size`
    while (queue.isValid())
    {
        bool key_differs = false;
        SortCursor current = *queue.current().first;

        if (current->isLast() && skipLastRowFor(current->order))
        {
            /// If we skip this row, it's not equals with any key we process.
            last_key.reset();
            /// Get the next block from the corresponding source, if there is one.
            queue.removeTop();
            merged_data.materializeDeferredRow();
            return Status(current.impl->order);
        }

        {
            detail::RowRef current_key;
            setRowRef(current_key, current);

            key_differs = last_key.empty() || rowsHaveDifferentSortColumns(last_key, current_key);

            last_key = current_key;
            last_chunk_sort_columns.clear();
        }

        if (key_differs)
        {
            if (merged_data.isGroupStarted())
                merged_data.finishGroup();

            /// if there are enough rows accumulated and the last one is calculated completely
            if (merged_data.hasEnoughRows())
            {
                last_key.reset();
                return Status(merged_data.pull());
            }

            merged_data.startGroup(current);
        }
        else
        {
            merged_data.addRow(current);
        }

        if (!current->isLast())
        {
            queue.next(1);
        }
        else
        {
            /// We get the next block from the corresponding source, if there is one.
            queue.removeTop();
            merged_data.materializeDeferredRow();
            return Status(current.impl->order);
        }
    }

    /// Write the simple aggregation result for the previous group.
    if (merged_data.isGroupStarted())
        merged_data.finishGroup();

    last_chunk_sort_columns.clear();
    return Status(merged_data.pull(), true);
}

}
