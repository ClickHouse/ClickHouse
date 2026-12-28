#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/AggregateFunctionSkipNaN.h>
#include <IO/Operators.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/AggregateDescription.h>
#include <Analyzer/TableQualifiers.h>
#include <Core/Block.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Common/FieldVisitorToString.h>
#include <Common/JSONBuilder.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <Parsers/NullsAction.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_DATA;
}

void AggregateDescription::explain(WriteBuffer & out, const std::string & prefix, size_t additonal_indent) const
{
    std::string prefix_with_indent = prefix;
    prefix_with_indent.append(additonal_indent, ' ');

    out << prefix_with_indent << column_name << '\n';

    auto dump_params = [&](const Array & arr)
    {
        bool first = true;
        for (const auto & param : arr)
        {
            if (!first)
                out << ", ";

            first = false;

            out << applyVisitor(FieldVisitorToString(), param);
        }
    };

    if (function)
    {
        /// Double whitespace is intentional.
        out << prefix_with_indent << "  Function: " << function->getName();

        const auto & params = function->getParameters();
        if (!params.empty())
        {
            out << "(";
            dump_params(params);
            out << ")";
        }

        out << "(";

        bool first = true;
        for (const auto & type : function->getArgumentTypes())
        {
            if (!first)
                out << ", ";
            first = false;

            out << type->getName();
        }

        out << ") → " << function->getResultType()->getName() << "\n";

        if (isAggregateFunctionSkippingNaN(*function))
            out << prefix_with_indent << "  Skip NaN: true\n";
    }
    else
        out << prefix_with_indent << "  Function: nullptr\n";

    if (!parameters.empty())
    {
        out << prefix_with_indent << "  Parameters: ";
        dump_params(parameters);
        out << '\n';
    }

    out << prefix_with_indent << "  Arguments: ";

    if (argument_names.empty())
        out << "none\n";
    else
    {
        bool first = true;
        for (const auto & arg : argument_names)
        {
            if (!first)
                out << ", ";
            first = false;

            out << arg;
        }
        out << "\n";
    }
}

void AggregateDescription::explainPretty(ExplainFormatSettings & settings) const
{
    auto & out = settings.out;

    if (function)
        out << function->getName();

    const Array & aggregate_parameters = function ? function->getParameters() : parameters;
    bool first_param = true;
    for (const auto & param : aggregate_parameters)
    {
        out << (first_param ? "(" : ", ");
        first_param = false;
        out << applyVisitor(FieldVisitorToString(), param);
    }
    if (!aggregate_parameters.empty())
        out << ')';

    out << '(';
    bool first = true;
    for (const auto & arg : argument_names)
    {
        if (!first)
            out << ", ";
        first = false;
        out << QueryPlanFormat::formatColumnPretty(arg, settings.pretty_names);
    }
    out << ')';
}

void AggregateDescription::explain(JSONBuilder::JSONMap & map) const
{
    map.add("Name", column_name);

    if (function)
    {
        auto function_map = std::make_unique<JSONBuilder::JSONMap>();

        function_map->add("Name", function->getName());

        const auto & params = function->getParameters();
        if (!params.empty())
        {
            auto params_array = std::make_unique<JSONBuilder::JSONArray>();
            for (const auto & param : params)
                params_array->add(applyVisitor(FieldVisitorToString(), param));

            function_map->add("Parameters", std::move(params_array));
        }

        auto args_array = std::make_unique<JSONBuilder::JSONArray>();
        for (const auto & type : function->getArgumentTypes())
            args_array->add(type->getName());

        function_map->add("Argument Types", std::move(args_array));
        function_map->add("Result Type", function->getResultType()->getName());

        if (isAggregateFunctionSkippingNaN(*function))
            function_map->add("Skip NaN", true);

        map.add("Function", std::move(function_map));
    }

    auto args_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & name : argument_names)
        args_array->add(name);

    map.add("Arguments", std::move(args_array));
}

void serializeAggregateDescriptions(
    const AggregateDescriptions & aggregates, WriteBuffer & out, DataTypeBinaryEncodingVersion type_encoding_version, bool for_cache_key, const Block * input_header)
{
    writeVarUInt(aggregates.size(), out);
    for (const auto & aggregate : aggregates)
    {
        /// `column_name` is the rendered call (`calculateActionNodeName`), a label rather than semantic
        /// state, and the shard rewrite can render it differently for the same aggregate by inlining
        /// aliases. A cache key leaves it out and keeps what the call is made of - the argument names, the
        /// function and its parameters, all written below. The argument names, which are column
        /// references, still go through `writeCacheKeyColumnName`.
        if (for_cache_key)
            writeStringBinary(String{}, out);
        else
            writeStringBinary(aggregate.column_name, out);

        UInt64 num_args = aggregate.argument_names.size();
        const auto & argument_types = aggregate.function->getArgumentTypes();

        if (argument_types.size() != num_args)
        {
            WriteBufferFromOwnString buf;
            aggregate.explain(buf, "", 0);
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Invalid number of for aggregate function. Expected {}, got {}. Description:\n{}",
                argument_types.size(), num_args, buf.str());
        }

        writeVarUInt(num_args, out);
        for (size_t i = 0; i < num_args; ++i)
        {
            if (for_cache_key)
                writeCacheKeyColumnName(aggregate.argument_names[i], input_header, out);
            else
                writeStringBinary(aggregate.argument_names[i], out);
            encodeDataType(argument_types[i], out, type_encoding_version);
        }

        writeStringBinary(aggregate.function->getName(), out);

        writeVarUInt(aggregate.parameters.size(), out);
        for (const auto & param : aggregate.parameters)
            writeFieldBinary(param, out);
    }
}

void deserializeAggregateDescriptions(AggregateDescriptions & aggregates, ReadBuffer & in, size_t max_type_complexity)
{
    UInt64 num_aggregates = 0;
    readVarUInt(num_aggregates, in);
    aggregates.clear();
    for (size_t aggregate_num = 0; aggregate_num < num_aggregates; ++aggregate_num)
    {
        auto & aggregate = aggregates.emplace_back();
        readStringBinary(aggregate.column_name, in);

        UInt64 num_args = 0;
        readVarUInt(num_args, in);

        DataTypes argument_types;
        for (size_t arg_num = 0; arg_num < num_args; ++arg_num)
        {
            readStringBinary(aggregate.argument_names.emplace_back(), in);
            argument_types.emplace_back(decodeDataType(in, max_type_complexity));
        }

        String function_name;
        readStringBinary(function_name, in);

        UInt64 num_params = 0;
        readVarUInt(num_params, in);
        for (size_t param_num = 0; param_num < num_params; ++param_num)
            aggregate.parameters.push_back(readFieldBinary(in));

        auto action = NullsAction::EMPTY; /// As I understand, it should be resolved to function name.
        AggregateFunctionProperties properties;
        aggregate.function = AggregateFunctionFactory::instance().get(
            function_name, action, argument_types, aggregate.parameters, properties);
    }

}

void serializeAggregateDescriptionsWithoutArguments(
    const AggregateDescriptions & aggregates, WriteBuffer & out, DataTypeBinaryEncodingVersion type_encoding_version, bool for_cache_key, const Block * /*input_header*/)
{
    writeVarUInt(aggregates.size(), out);
    for (const auto & aggregate : aggregates)
    {
        /// A rendered label, left out of a cache key - see `serializeAggregateDescriptions`.
        if (for_cache_key)
            writeStringBinary(String{}, out);
        else
            writeStringBinary(aggregate.column_name, out);
        writeStringBinary(aggregate.function->getName(), out);

        const auto & argument_types = aggregate.function->getArgumentTypes();
        writeVarUInt(argument_types.size(), out);
        for (const auto & argument_type : argument_types)
            encodeDataType(argument_type, out, type_encoding_version);

        writeVarUInt(aggregate.parameters.size(), out);
        for (const auto & param : aggregate.parameters)
            writeFieldBinary(param, out);
    }
}

void deserializeAggregateDescriptionsWithoutArguments(AggregateDescriptions & aggregates, ReadBuffer & in, size_t max_type_complexity)
{
    UInt64 num_aggregates = 0;
    readVarUInt(num_aggregates, in);
    aggregates.clear();
    for (size_t aggregate_num = 0; aggregate_num < num_aggregates; ++aggregate_num)
    {
        auto & aggregate = aggregates.emplace_back();
        readStringBinary(aggregate.column_name, in);

        String function_name;
        readStringBinary(function_name, in);

        UInt64 num_args = 0;
        readVarUInt(num_args, in);
        DataTypes argument_types;
        for (size_t arg_num = 0; arg_num < num_args; ++arg_num)
            argument_types.emplace_back(decodeDataType(in, max_type_complexity));

        UInt64 num_params = 0;
        readVarUInt(num_params, in);
        for (size_t param_num = 0; param_num < num_params; ++param_num)
            aggregate.parameters.push_back(readFieldBinary(in));

        /// `argument_names` stays empty, mirroring the writer's state (see the header comment).
        AggregateFunctionProperties properties;
        aggregate.function = AggregateFunctionFactory::instance().get(
            function_name, NullsAction::EMPTY, argument_types, aggregate.parameters, properties);
    }
}

void checkDeserializedAggregateArguments(const AggregateDescriptions & aggregates, const Block & header)
{
    for (const auto & aggregate : aggregates)
    {
        /// `AggregateFunctionFactory` resolves functions for the types without `LowCardinality`,
        /// and the `Aggregator` removes it from the argument columns accordingly.
        const auto & argument_types = aggregate.function->getArgumentTypes();
        if (argument_types.size() != aggregate.argument_names.size())
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Aggregate function {} of a deserialized query plan step has {} argument types for {} arguments",
                aggregate.column_name, argument_types.size(), aggregate.argument_names.size());

        for (size_t i = 0; i < argument_types.size(); ++i)
        {
            const auto & name = aggregate.argument_names[i];
            const auto * column = header.findByName(name);
            if (!column)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Argument {} of aggregate function {} is not in the input of a deserialized query plan step",
                    name, aggregate.column_name);

            if (!recursiveRemoveLowCardinality(column->type)->equals(*recursiveRemoveLowCardinality(argument_types[i])))
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Argument {} of aggregate function {} has type {} in the input of a deserialized query plan step, "
                    "but the function is resolved for {}",
                    name, aggregate.column_name, column->type->getName(), argument_types[i]->getName());
        }
    }
}

void checkDeserializedFinalizedAggregates(const AggregateDescriptions & aggregates, const Block & header)
{
    for (const auto & aggregate : aggregates)
    {
        const auto * column = header.findByName(aggregate.column_name);
        if (!column)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The state of aggregate function {} is not in the input of a deserialized query plan step",
                aggregate.column_name);

        const auto * state_type = typeid_cast<const DataTypeAggregateFunction *>(column->type.get());
        if (!state_type || !state_type->getFunction()->haveSameStateRepresentation(*aggregate.function))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The state of aggregate function {} has type {} in the input of a deserialized query plan step, "
                "which is not a state of {}",
                aggregate.column_name, column->type->getName(), aggregate.function->getName());
    }
}

void checkDeserializedAggregateOutputNames(const Names & keys, const AggregateDescriptions & aggregates)
{
    /// The output header has a column for every key and aggregate, and the finalization finds the states by name,
    /// so a repeated name would leave a state of the second occurrence unfinalized under a finalized type.
    NameSet names;
    for (const auto & key : keys)
        if (!names.insert(key).second)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Duplicate key or aggregate function {} in a deserialized query plan step", key);
    for (const auto & aggregate : aggregates)
        if (!names.insert(aggregate.column_name).second)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Duplicate key or aggregate function {} in a deserialized query plan step", aggregate.column_name);
}

void checkDeserializedMergedAggregatesLayout(
    const Names & keys, const AggregateDescriptions & aggregates, const ColumnsWithTypeAndName & layout, bool exact)
{
    const size_t keys_size = keys.size();
    if (exact && layout.size() != keys_size + aggregates.size())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The input of a deserialized query plan step merging aggregate states has {} columns "
            "instead of {} keys and {} aggregate functions",
            layout.size(), keys_size, aggregates.size());
    if (layout.size() < keys_size + aggregates.size())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The input of a deserialized query plan step merging aggregate states has {} columns "
            "for {} keys and {} aggregate functions",
            layout.size(), keys_size, aggregates.size());

    /// The `Aggregator` looks up the types of the keys and the states by name, but merges the columns
    /// by position. With distinct names at the expected positions, both refer to the same columns.
    NameSet names;
    for (size_t i = 0; i < keys_size; ++i)
    {
        if (!names.insert(keys[i]).second)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Duplicate key or aggregate function {} in a deserialized query plan step merging aggregate states", keys[i]);
        if (layout[i].name != keys[i])
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Key {} is expected at position {} of the input of a deserialized query plan step merging aggregate states, "
                "but there is {}",
                keys[i], i, layout[i].name);
    }

    for (size_t i = 0; i < aggregates.size(); ++i)
    {
        const auto & aggregate = aggregates[i];
        const auto & column = layout[keys_size + i];
        if (!names.insert(aggregate.column_name).second)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Duplicate key or aggregate function {} in a deserialized query plan step merging aggregate states",
                aggregate.column_name);
        if (column.name != aggregate.column_name)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The state of aggregate function {} is expected at position {} of the input of a deserialized query plan step, "
                "but there is {}",
                aggregate.column_name, keys_size + i, column.name);

        const auto * state_type = typeid_cast<const DataTypeAggregateFunction *>(column.type.get());
        if (!state_type || !state_type->getFunction()->haveSameStateRepresentation(*aggregate.function))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The state of aggregate function {} has type {} in the input of a deserialized query plan step, "
                "which is not a state of {}",
                aggregate.column_name, column.type->getName(), aggregate.function->getName());
    }

    /// The headers of the merge-only steps are built from the whole input, so a later column with the name
    /// of a key or a state would also be there, but not in the merged chunks.
    for (size_t i = keys_size + aggregates.size(); i < layout.size(); ++i)
    {
        if (names.contains(layout[i].name))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Duplicate key or aggregate function {} in a deserialized query plan step merging aggregate states",
                layout[i].name);
    }
}

namespace
{

/// A single chunk of a merge-only input is finalized as is, with the functions of its columns rather than those of the plan,
/// while the output header takes the result types from the plan. Functions with the same state representation
/// (like `quantile` and `quantiles`) may have different result types. `layout` is already checked to start with the keys and the states.
void checkDeserializedMergedStatesResultTypes(
    const Names & keys, const AggregateDescriptions & aggregates, const ColumnsWithTypeAndName & layout)
{
    for (size_t i = 0; i < aggregates.size(); ++i)
    {
        const auto & aggregate = aggregates[i];
        const auto & column = layout[keys.size() + i];
        const auto & state_function = typeid_cast<const DataTypeAggregateFunction &>(*column.type).getFunction();
        if (!state_function->getResultType()->equals(*aggregate.function->getResultType()))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The state of aggregate function {} has type {} in the input of a deserialized query plan step, "
                "which is finalized to {} instead of {}",
                aggregate.column_name, column.type->getName(), state_function->getResultType()->getName(),
                aggregate.function->getResultType()->getName());
    }
}

}

void checkDeserializedMergeOnlyInput(const Names & keys, const AggregateDescriptions & aggregates, const Block & header)
{
    /// The transforms address the whole input with a mask built for the keys and the states only.
    const auto & layout = header.getColumnsWithTypeAndName();
    checkDeserializedMergedAggregatesLayout(keys, aggregates, layout, /*exact=*/ true);
    /// Checked even without `final`: the step may be made final later (`setFinal`), and the states
    /// of a legitimate plan come from the same functions anyway.
    checkDeserializedMergedStatesResultTypes(keys, aggregates, layout);
}

void checkDeserializedGroupByModifierInput(
    const Names & keys, const AggregateDescriptions & aggregates, bool final, const Block & header)
{
    /// `RollupTransform` and `CubeTransform` always finalize the states (both planners build the steps with `final`),
    /// so a step without it would advertise states in the output header but produce finalized values.
    if (!final)
        throw Exception(ErrorCodes::INCORRECT_DATA, "A deserialized `Rollup` or `Cube` step must finalize the aggregate states");

    checkDeserializedMergeOnlyInput(keys, aggregates, header);
}

}
