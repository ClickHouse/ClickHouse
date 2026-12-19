#include <optional>
#include "config.h"
#include <IO/WriteHelpers.h>

#if USE_AVRO

#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsDateTime.h>
#include <Common/DateLUTImpl.h>
#include <Common/DateLUT.h>
#include <Core/DecimalFunctions.h>
#include <base/arithmeticOverflow.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Common/logger_useful.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTLiteral.h>
#include <IO/ReadHelpers.h>
#include <Common/quoteString.h>
#include <fmt/ranges.h>

#include <Interpreters/ExpressionActions.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergFieldParseHelpers.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFileIterator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFilesPruning.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Utils.h>

using namespace DB;

namespace DB::Iceberg
{

DB::ASTPtr getASTFromTransform(const String & transform_name_src, const String & column_name)
{
    auto transform_and_argument = parseTransformAndArgument(transform_name_src);
    if (!transform_and_argument)
    {
        LOG_WARNING(&Poco::Logger::get("Iceberg Partition Pruning"), "Cannot parse iceberg transform name: {}.", transform_name_src);
        return nullptr;
    }

    std::string transform_name = Poco::toLower(transform_name_src);
    if (transform_name == "identity")
        return make_intrusive<ASTIdentifier>(column_name);

    if (transform_name == "void")
        return makeASTOperator("tuple");

    if (transform_and_argument->argument.has_value())
    {
        return makeASTFunction(
                transform_and_argument->transform_name, make_intrusive<ASTLiteral>(*transform_and_argument->argument), make_intrusive<ASTIdentifier>(column_name));
    }
    return makeASTFunction(transform_and_argument->transform_name, make_intrusive<ASTIdentifier>(column_name));
}

namespace
{
    constexpr const char * row_id_column = "_row_id";
    constexpr const char * last_sequence_number_column = "_last_updated_sequence_number";
}

std::unique_ptr<DB::ActionsDAG> renameFilterDagColumnsToFieldIds(
    const IcebergSchemaProcessor & schema_processor,
    Int32 current_schema_id,
    Int32 target_schema_id,
    const DB::ActionsDAG * source_dag,
    std::vector<Int32> & used_columns_in_filter,
    std::unordered_map<Int32, DB::NameAndTypePair> & row_lineage_columns_in_filter)
{
    const auto & inputs = source_dag->getInputs();

    for (const auto & input : inputs)
    {
        if (input->type == ActionsDAG::ActionType::INPUT)
        {
            std::string input_name = input->result_name;
            if (input_name == row_id_column || input_name == last_sequence_number_column)
            {
                const Int32 field_id = input_name == row_id_column ? row_id_field_id : last_updated_sequence_number_field_id;
                used_columns_in_filter.push_back(field_id);
                row_lineage_columns_in_filter.emplace(field_id, DB::NameAndTypePair(input_name, input->result_type));
                continue;
            }

            std::optional<Int32> input_id = schema_processor.tryGetColumnIDByName(current_schema_id, input_name);
            if (input_id)
                used_columns_in_filter.push_back(*input_id);
        }
    }

    ActionsDAG dag_with_renames;
    for (const auto column_id : used_columns_in_filter)
    {
        if (auto lineage_column = row_lineage_columns_in_filter.find(column_id); lineage_column != row_lineage_columns_in_filter.end())
        {
            const auto * node = &dag_with_renames.addInput(lineage_column->second.name, lineage_column->second.type);
            dag_with_renames.getOutputs().push_back(node);
            continue;
        }

        auto column = schema_processor.tryGetFieldCharacteristics(current_schema_id, column_id);

        /// Columns which we dropped and don't exist in current schema
        /// cannot be queried in WHERE expression.
        if (!column.has_value())
            continue;

        /// We take data type from manifest schema, not latest type
        auto column_from_manifest = schema_processor.tryGetFieldCharacteristics(target_schema_id, column_id);
        if (!column_from_manifest.has_value())
            continue;

        auto numeric_column_name = DB::backQuote(DB::toString(column_id));
        const auto * node = &dag_with_renames.addInput(numeric_column_name, column_from_manifest->type);
        node = &dag_with_renames.addAlias(*node, column->name);
        dag_with_renames.getOutputs().push_back(node);
    }
    auto result = std::make_unique<DB::ActionsDAG>(DB::ActionsDAG::merge(std::move(dag_with_renames), source_dag->clone()));
    result->removeUnusedActions();
    return result;
}

ManifestFilesPruner::ManifestFilesPruner(
    const IcebergSchemaProcessor & schema_processor_,
    Int32 current_schema_id_,
    Int32 initial_schema_id_,
    const DB::ActionsDAG * filter_dag,
    const DB::KeyDescription * partition_key_,
    const PartitionSpecification & partition_specification,
    const DB::IcebergNameMapping * name_mapping,
    DB::ContextPtr context,
    bool require_ready_sets)
    : schema_processor(schema_processor_)
    , current_schema_id(current_schema_id_)
    , initial_schema_id(initial_schema_id_)
{
    if (filter_dag == nullptr)
    {
        return;
    }

    std::unique_ptr<ActionsDAG> transformed_dag;
    std::vector<Int32> used_columns_in_filter;
    transformed_dag = renameFilterDagColumnsToFieldIds(
        schema_processor, current_schema_id, initial_schema_id, filter_dag, used_columns_in_filter, row_lineage_columns);
    chassert(transformed_dag != nullptr);

    if (partition_key_)
    {
        partition_key = partition_key_;
        ActionsDAGWithInversionPushDown inverted_dag(transformed_dag->getOutputs().front(), context, /* boolean_context */ true);
        partition_key_condition.emplace(
            inverted_dag,
            context,
            partition_key->column_names,
            partition_key->expression,
            /* single_point_ */ true,
            /* skip_analysis_ */ false,
            require_ready_sets);
        integer_truncate_fields = getIntegerTruncateFields(partition_specification, partition_key->data_types);

        NamesAndTypesList nullable_columns;
        for (const auto & [name, type] : partition_key->expression->getRequiredColumnsWithTypes())
            nullable_columns.emplace_back(name, makeNullableSafe(type));
        nullable_partition_key.emplace(
            KeyDescription::getKeyFromAST(partition_key->definition_ast, ColumnsDescription(nullable_columns), {}, context));
        nullable_partition_key_condition.emplace(
            inverted_dag,
            context,
            nullable_partition_key->column_names,
            nullable_partition_key->expression,
            /* single_point_ */ true,
            /* skip_analysis_ */ false,
            require_ready_sets);

        if (!integer_truncate_fields.empty())
        {
            partition_key_range_condition.emplace(
                inverted_dag,
                context,
                partition_key->column_names,
                partition_key->expression,
                /* single_point_ */ false,
                /* skip_analysis_ */ false,
                require_ready_sets);
            nullable_partition_key_range_condition.emplace(
                inverted_dag,
                context,
                nullable_partition_key->column_names,
                nullable_partition_key->expression,
                /* single_point_ */ false,
                /* skip_analysis_ */ false,
                require_ready_sets);
        }

        int32_truncate_wraparounds = getInt32TruncateWraparounds(partition_specification, schema_processor, initial_schema_id);
    }

    UnorderedSetWithMemoryTracking<Int64> unbound_field_ids;
    if (name_mapping)
        unbound_field_ids = schema_processor.getFieldIdsUnboundByNameMapping(*name_mapping, initial_schema_id);

    for (Int32 used_column_id : used_columns_in_filter)
    {
        std::optional<NameAndTypePair> name_and_type;
        if (auto lineage_column = row_lineage_columns.find(used_column_id); lineage_column != row_lineage_columns.end())
        {
            name_and_type = lineage_column->second;
        }
        else
        {
            name_and_type = schema_processor.tryGetFieldCharacteristics(initial_schema_id, used_column_id);
            if (!name_and_type.has_value())
                continue;

            min_max_column_types.emplace(used_column_id, name_and_type->type);
            name_and_type->name = DB::backQuote(DB::toString(used_column_id));

            /// The manifest metadata of a data file without field ids may describe a column the mapping does not bind to this id.
            if (unbound_field_ids.contains(used_column_id))
                columns_with_unreliable_statistics.insert(used_column_id);
        }

        ExpressionActionsPtr expression
            = std::make_shared<ExpressionActions>(ActionsDAG({name_and_type.value()}), ExpressionActionsSettings(context));

        ActionsDAGWithInversionPushDown inverted_dag(transformed_dag->getOutputs().front(), context, /* boolean_context */ true);
        KeyCondition condition(
            inverted_dag,
            context,
            {name_and_type->name},
            expression,
            /* single_point_ */ false,
            /* skip_analysis_ */ false,
            require_ready_sets);
        if (KeyCondition::typeMayHideNaN(name_and_type->type))
        {
            KeyCondition relaxed = condition;
            relaxed.relaxAtomsOverNaNHidingColumns({name_and_type->type});
            nan_relaxed_min_max_key_conditions.emplace(used_column_id, std::move(relaxed));
        }
        min_max_key_conditions.emplace(used_column_id, std::move(condition));
    }
}

PartitionKeyFromSpec buildPartitionKeyFromSpec(
    const Poco::JSON::Array::Ptr & partition_specification_json,
    Int32 schema_id,
    const IcebergSchemaProcessor & schema_processor,
    DB::ContextPtr context,
    bool keep_nullable)
{
    PartitionKeyFromSpec result;

    DB::NamesAndTypesList partition_columns_description;
    std::unordered_set<String> partition_columns_seen;
    auto partition_key_ast = make_intrusive<ASTFunction>();
    partition_key_ast->name = "tuple";
    partition_key_ast->arguments = make_intrusive<DB::ASTExpressionList>();
    partition_key_ast->children.push_back(partition_key_ast->arguments);

    for (size_t i = 0; i != partition_specification_json->size(); ++i)
    {
        auto partition_specification_field = partition_specification_json->getObject(static_cast<UInt32>(i));

        auto source_id = partition_specification_field->getValue<Int32>(f_source_id);
        /// NOTE: tricky part to support RENAME column in partition key. Instead of some name
        /// we use column internal number as it's name.
        auto numeric_column_name = DB::backQuote(DB::toString(source_id));
        std::optional<DB::NameAndTypePair> column_characteristics = schema_processor.tryGetFieldCharacteristics(schema_id, source_id);
        if (!column_characteristics.has_value())
            continue;
        auto transform_name = partition_specification_field->getValue<String>(f_partition_transform);
        auto partition_name = partition_specification_field->getValue<String>(f_partition_name);
        result.partition_specification.emplace_back(source_id, transform_name, partition_name, static_cast<Int32>(i));
        auto partition_ast = getASTFromTransform(transform_name, numeric_column_name);
        /// Unsupported partition key expression
        if (partition_ast == nullptr)
            continue;

        partition_key_ast->as<ASTFunction>()->arguments->children.emplace_back(std::move(partition_ast));
        /// One source column may back several partition fields (e.g. hours(ts) and identity ts).
        /// The tuple key AST keeps one child per field, but getKeyFromAST resolves identifiers
        /// against these input columns, which must contain each source column at most once.
        if (partition_columns_seen.insert(numeric_column_name).second)
            partition_columns_description.emplace_back(
                numeric_column_name, keep_nullable ? column_characteristics->type : removeNullable(column_characteristics->type));
    }

    if (!partition_columns_description.empty())
        result.key_description.emplace(DB::KeyDescription::getKeyFromAST(
            std::move(partition_key_ast), ColumnsDescription(partition_columns_description), {}, context));

    return result;
}

std::vector<Int32TruncateWraparound> getInt32TruncateWraparounds(
    const PartitionSpecification & partition_specification, const IcebergSchemaProcessor & schema_processor, Int32 schema_id)
{
    std::vector<Int32TruncateWraparound> result;
    for (const auto & field : partition_specification)
    {
        const auto transform = parseTransformAndArgument(field.transform_name);
        if (!transform || transform->transform_name != "icebergTruncate" || !transform->argument || field.tuple_index < 0)
            continue;
        const size_t width = *transform->argument;
        if (width == 0 || width > static_cast<size_t>(std::numeric_limits<Int32>::max()))
            continue;
        const auto source = schema_processor.tryGetFieldCharacteristics(schema_id, field.source_id);
        if (!source)
            continue;
        const WhichDataType source_type(removeNullable(source->type));
        if (!source_type.isInt32() && !source_type.isInt64())
            continue;

        const Int64 min_value = std::numeric_limits<Int32>::min();
        const Int64 signed_width = static_cast<Int64>(width);
        const Int64 value = min_value - ((min_value % signed_width) + signed_width) % signed_width;
        if (value < min_value)
            result.push_back({static_cast<size_t>(field.tuple_index), value + (Int64{1} << 32), value, width <= (size_t{1} << 30)});
    }
    return result;
}

std::optional<Int64> getIntegerTruncateWidth(const PartitionSpecsEntry & partition_field, const DB::DataTypePtr & key_type)
{
    const auto transform = parseTransformAndArgument(partition_field.transform_name);
    if (!transform || transform->transform_name != "icebergTruncate" || !transform->argument.has_value())
        return {};

    const size_t width = *transform->argument;
    if (width < 1 || width > static_cast<size_t>(std::numeric_limits<Int64>::max())
        || !WhichDataType(removeNullable(key_type)).isNativeInteger())
        return {};

    return static_cast<Int64>(width);
}

std::vector<IntegerTruncateField> getIntegerTruncateFields(
    const PartitionSpecification & partition_specification, const DB::DataTypes & partition_key_types)
{
    std::vector<IntegerTruncateField> result;
    for (const auto & partition_field : partition_specification)
    {
        if (partition_field.tuple_index < 0 || static_cast<size_t>(partition_field.tuple_index) >= partition_key_types.size())
            return {};

        if (const auto width = getIntegerTruncateWidth(partition_field, partition_key_types[partition_field.tuple_index]))
            result.push_back({static_cast<size_t>(partition_field.tuple_index), *width});
    }
    return result;
}

bool isLegacyTruncateValue(const DB::Field & value, Int64 width)
{
    if (value.getType() != Field::Types::Int64)
        return false;

    const Int64 stored = value.safeGet<Int64>();
    return stored < 0 && stored % width != 0;
}

std::optional<Int64> floorToMultiple(Int64 value, Int64 width)
{
    Int64 remainder = value % width;
    if (remainder < 0)
        remainder += width;

    Int64 result = 0;
    if (common::subOverflow(value, remainder, result))
        return {};
    return result;
}

namespace
{

enum class PartitionTransformKind : uint8_t
{
    Day,
    Month,
    Year,
    Hour,
    NotInvertible,
};

PartitionTransformKind parsePartitionTransformKind(const String & transform_name_src)
{
    const String transform_name = Poco::toLower(transform_name_src);

    if (transform_name == "day" || transform_name == "days" || transform_name == "date" || transform_name == "dates")
        return PartitionTransformKind::Day;
    if (transform_name == "month" || transform_name == "months")
        return PartitionTransformKind::Month;
    if (transform_name == "year" || transform_name == "years")
        return PartitionTransformKind::Year;
    if (transform_name == "hour" || transform_name == "hours")
        return PartitionTransformKind::Hour;
    return PartitionTransformKind::NotInvertible;
}

struct Interval
{
    Int64 first;
    Int64 past_last;
};

std::optional<Interval> unitInterval(Int64 value)
{
    Int64 past_last = 0;
    if (common::addOverflow(value, Int64{1}, past_last))
        return {};
    return Interval{value, past_last};
}

std::optional<Interval> refineInterval(std::optional<Interval> interval, Int64 factor)
{
    Int64 first = 0;
    Int64 past_last = 0;
    if (!interval || common::mulOverflow(interval->first, factor, first) || common::mulOverflow(interval->past_last, factor, past_last))
        return {};
    return Interval{first, past_last};
}

std::optional<Range> closedRange(std::optional<Interval> interval, std::optional<UInt32> decimal_scale)
{
    Int64 last = 0;
    if (!interval || common::subOverflow(interval->past_last, Int64{1}, last))
        return {};

    if (decimal_scale)
        return Range(
            DecimalField<Decimal64>(interval->first, *decimal_scale), true, DecimalField<Decimal64>(last, *decimal_scale), true);
    return Range(interval->first, true, last, true);
}

std::optional<Interval> dayIntervalOfMonthNum(Int64 month)
{
    auto months = unitInterval(month);
    if (!months)
        return {};

    const auto & utc = DateLUT::instance("UTC");
    const auto epoch = ExtendedDayNum(0);
    const auto first = utc.addMonths(epoch, months->first);
    const auto past_last = utc.addMonths(epoch, months->past_last);
    if (utc.toMonthNumSinceEpoch(first) != months->first || utc.toMonthNumSinceEpoch(past_last) != months->past_last)
        return {};

    return Interval{Int64{first}, Int64{past_last}};
}

std::optional<Interval> dayIntervalOfYearNum(Int64 year)
{
    auto years = unitInterval(year);
    if (!years)
        return {};

    const auto & utc = DateLUT::instance("UTC");
    const auto epoch = ExtendedDayNum(0);
    const auto first = utc.addYears(epoch, years->first);
    const auto past_last = utc.addYears(epoch, years->past_last);
    if (utc.toYearSinceEpoch(first) != years->first || utc.toYearSinceEpoch(past_last) != years->past_last)
        return {};

    return Interval{Int64{first}, Int64{past_last}};
}

std::optional<Interval> dayIntervalOfPartitionValue(PartitionTransformKind kind, Int64 value)
{
    switch (kind)
    {
        case PartitionTransformKind::Day:
            return unitInterval(value);
        case PartitionTransformKind::Month:
            return dayIntervalOfMonthNum(value);
        case PartitionTransformKind::Year:
            return dayIntervalOfYearNum(value);
        case PartitionTransformKind::Hour:
        case PartitionTransformKind::NotInvertible:
            return {};
    }
    UNREACHABLE();
}

std::optional<Interval> secondIntervalOfPartitionValue(PartitionTransformKind kind, Int64 value)
{
    static constexpr Int64 seconds_per_hour = 3600;
    static constexpr Int64 seconds_per_day = 86400;

    switch (kind)
    {
        case PartitionTransformKind::Hour:
            return refineInterval(unitInterval(value), seconds_per_hour);
        case PartitionTransformKind::Day:
        case PartitionTransformKind::Month:
        case PartitionTransformKind::Year:
            return refineInterval(dayIntervalOfPartitionValue(kind, value), seconds_per_day);
        case PartitionTransformKind::NotInvertible:
            return {};
    }
    UNREACHABLE();
}

std::optional<Int64> partitionValueAsInt64(const Field & partition_value)
{
    if (partition_value.getType() == Field::Types::Int64)
        return partition_value.safeGet<Int64>();

    if (partition_value.getType() == Field::Types::UInt64)
    {
        const UInt64 value = partition_value.safeGet<UInt64>();
        if (value <= static_cast<UInt64>(std::numeric_limits<Int64>::max()))
            return static_cast<Int64>(value);
    }

    return {};
}

std::optional<Range> rangeOfPartitionValue(const String & transform_name, const Field & partition_value, const IDataType & source_type)
{
    const auto value = partitionValueAsInt64(partition_value);
    if (!value)
        return {};

    const PartitionTransformKind kind = parsePartitionTransformKind(transform_name);
    const WhichDataType which(source_type);

    if (which.isDateOrDate32())
        return closedRange(dayIntervalOfPartitionValue(kind, *value), std::nullopt);

    if (which.isDateTime())
        return closedRange(secondIntervalOfPartitionValue(kind, *value), std::nullopt);

    if (which.isDateTime64())
    {
        const UInt32 scale = getDecimalScale(source_type);
        return closedRange(
            refineInterval(secondIntervalOfPartitionValue(kind, *value), DecimalUtils::scaleMultiplier<Int64>(scale)), scale);
    }

    return {};
}

}

PruningReturnStatus ManifestFilesPruner::canBePruned(
    const ProcessedManifestFileEntryPtr & entry, const std::unordered_map<Int32, DB::Range> & entry_hyperrectangles) const
{
    /// The partition values and the statistics of the entry are kept by field ids, and the file may be matched by names
    /// that are not known to be the names of those fields in it.
    if (entry->matched_by_unconfirmed_names)
        return PruningReturnStatus::NOT_PRUNED;

    const auto & partition_value = entry->normalized_partition_key_value;

    bool partition_values_reliable = true;
    if (!columns_with_unreliable_statistics.empty() && entry->common_partition_specification)
    {
        for (const auto & partition_field : *entry->common_partition_specification)
            if (columns_with_unreliable_statistics.contains(partition_field.source_id))
                partition_values_reliable = false;
    }

    if (partition_key_condition.has_value() && partition_values_reliable)
    {
        /// The stripped key drops a set's NULL elements, so a tuple holding NULL (+inf) needs the Nullable key.
        bool holds_null = false;
        for (size_t i = 0; i < partition_value.size() && i < nullable_partition_key->data_types.size(); ++i)
            holds_null |= partition_value[i].isNull() && nullable_partition_key->data_types[i]->isNullable();
        const auto & key = holds_null ? *nullable_partition_key : *partition_key;
        const auto & key_condition = holds_null ? *nullable_partition_key_condition : *partition_key_condition;

        /// A spec field whose source column or transform cannot be modelled is left out of the
        /// partition key, so the key is narrower than the tuple and the two are not index-aligned.
        /// Only the partition key is unusable then; the min/max conditions below still apply.
        if (key.data_types.size() == partition_value.size())
        {
            std::vector<FieldRef> index_value(partition_value.begin(), partition_value.end());
            for (size_t i = 0; i < index_value.size(); ++i)
            {
                auto & field = index_value[i];
                const auto & type = key.data_types.at(i);
                // NULL_LAST
                if (field.isNull())
                    field = POSITIVE_INFINITY;
                else
                    field = convertPartitionValueToType(field, type);
            }

            bool ambiguous_key = false;
            for (const auto & wraparound : int32_truncate_wraparounds)
            {
                if (wraparound.tuple_index >= index_value.size())
                    continue;
                auto & field = index_value[wraparound.tuple_index];
                if (field.getType() == Field::Types::Int64 && field.safeGet<Int64>() == wraparound.stored)
                {
                    ambiguous_key |= !wraparound.exact;
                    field = wraparound.value;
                }
            }

            Hyperrectangle hyperrectangle(index_value.begin(), index_value.end());
            std::optional<Hyperrectangle> legacy_fields_unbounded;
            /// A row of an entry with a legacy truncate value has one of the two multiples of `W` around it as its key.
            for (const auto & [tuple_index, width] : integer_truncate_fields)
            {
                if (!isLegacyTruncateValue(partition_value[tuple_index], width))
                    continue;
                if (!legacy_fields_unbounded)
                    legacy_fields_unbounded = hyperrectangle;
                (*legacy_fields_unbounded)[tuple_index] = Range::createWholeUniverse();
                if (const auto multiple = floorToMultiple(partition_value[tuple_index].safeGet<Int64>(), width))
                    hyperrectangle[tuple_index] = Range(*multiple, true, *multiple + width, true);
                else
                    hyperrectangle[tuple_index] = Range::createWholeUniverse();
            }

            bool can_be_true = ambiguous_key;
            if (!can_be_true && !legacy_fields_unbounded)
                can_be_true = key_condition.checkInHyperrectangle(hyperrectangle, key.data_types).can_be_true;
            else if (!can_be_true)
            {
                /// The point condition, with the legacy fields unbounded, still checks any deterministic predicate of the other fields.
                const auto & range_condition = holds_null ? *nullable_partition_key_range_condition : *partition_key_range_condition;
                can_be_true = range_condition.checkInHyperrectangle(hyperrectangle, key.data_types).can_be_true
                    && key_condition.checkInHyperrectangle(*legacy_fields_unbounded, key.data_types).can_be_true;
            }

            if (!can_be_true)
            {
                return PruningReturnStatus::PARTITION_PRUNED;
            }
        }
    }

    for (const auto & [column_id, key_condition] : min_max_key_conditions)
    {
        if (columns_with_unreliable_statistics.contains(column_id))
            continue;

        DataTypePtr column_type;
        bool has_no_nulls = true;
        bool has_no_nans = true;

        if (auto lineage_column = row_lineage_columns.find(column_id); lineage_column != row_lineage_columns.end())
        {
            column_type = lineage_column->second.type;
        }
        else
        {
            auto type_it = min_max_column_types.find(column_id);
            if (type_it == min_max_column_types.end())
                continue;
            column_type = type_it->second;

            auto info_it = entry->parsed_entry->columns_infos.find(column_id);
            has_no_nulls = info_it != entry->parsed_entry->columns_infos.end() && info_it->second.nulls_count.has_value()
                && *info_it->second.nulls_count == 0;
            has_no_nans = info_it != entry->parsed_entry->columns_infos.end() && info_it->second.nans_count.has_value()
                && *info_it->second.nans_count == 0;
        }

        const DataTypes data_types{column_type};

        if (entry->common_partition_specification)
        {
            for (const auto & partition_field : *entry->common_partition_specification)
            {
                if (partition_field.source_id != column_id || partition_field.tuple_index < 0
                    || static_cast<size_t>(partition_field.tuple_index) >= partition_value.size())
                    continue;

                auto range = rangeOfPartitionValue(
                    partition_field.transform_name,
                    partition_value[partition_field.tuple_index],
                    *removeNullable(column_type));

                if (range && !key_condition.mayBeTrueInRange(1, &range->left, &range->right, data_types))
                    return PruningReturnStatus::PARTITION_PRUNED;
            }
        }

        const KeyCondition * min_max_condition = &key_condition;
        if (!has_no_nans)
        {
            if (auto relaxed_it = nan_relaxed_min_max_key_conditions.find(column_id); relaxed_it != nan_relaxed_min_max_key_conditions.end())
                min_max_condition = &relaxed_it->second;
        }

        auto rect_it = entry_hyperrectangles.find(column_id);
        if (has_no_nulls && rect_it != entry_hyperrectangles.end()
            && !min_max_condition->mayBeTrueInRange(1, &rect_it->second.left, &rect_it->second.right, data_types))
        {
            return PruningReturnStatus::MIN_MAX_INDEX_PRUNED;
        }
    }

    return PruningReturnStatus::NOT_PRUNED;
}

const ManifestFilesPruner * SharedManifestFilesPruners::getOrCreate(
    const ManifestPrunerCacheKey & key,
    Int32 resolved_schema_id,
    const std::shared_ptr<const DB::KeyDescription> & partition_key,
    const Factory & factory)
{
    std::lock_guard lock(mutex);
    auto [it, inserted] = pruners.try_emplace(std::pair{key, resolved_schema_id});
    if (inserted)
    {
        try
        {
            it->second.partition_key = partition_key;
            it->second.pruner = factory(partition_key.get());
        }
        catch (...)
        {
            pruners.erase(it);
            throw;
        }
    }
    return it->second.pruner.get();
}
}

#endif
