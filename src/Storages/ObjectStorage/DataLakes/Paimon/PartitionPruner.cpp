#include <config.h>

#if USE_AVRO

#include <Storages/ObjectStorage/DataLakes/Paimon/PartitionPruner.h>
#include <Storages/ObjectStorage/DataLakes/Paimon/PaimonClient.h>
#include <Storages/ObjectStorage/DataLakes/Paimon/Utils.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Poco/Logger.h>
#include <Common/logger_useful.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <Functions/indexHint.h>

namespace DB
{
namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
}
}

namespace Paimon
{
    static boost::intrusive_ptr<DB::IAST> createPartitionKeyAST(const DB::PaimonTableSchema & table_schema)
    {
        auto partition_key_ast = make_intrusive<DB::ASTFunction>();
        partition_key_ast->name = "tuple";
        partition_key_ast->arguments = make_intrusive<DB::ASTExpressionList>();
        partition_key_ast->children.push_back(partition_key_ast->arguments);

        for (const auto & column_name : table_schema.partition_keys)
        {
            auto partition_ast = make_intrusive<DB::ASTIdentifier>(column_name);
            partition_key_ast->arguments->children.emplace_back(std::move(partition_ast));
        }
        return partition_key_ast;
    }

    static DB::ColumnsDescription getPartitionColumnsDescription(
        const DB::PaimonTableSchema & table_schema)
    {
        DB::NamesAndTypesList names_and_types;
        for (const auto & column_name : table_schema.partition_keys)
        {
            auto column_idx_it = table_schema.fields_by_name_indexes.find(column_name);
            /// Only supports partition keys in table schema fields
            if (column_idx_it == table_schema.fields_by_name_indexes.end())
                throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Not found partition column in schema: {}", column_name);
            auto column = table_schema.fields[column_idx_it->second];
            names_and_types.emplace_back(column_name, removeNullable(column.type.clickhouse_data_type));
        }
        return DB::ColumnsDescription(names_and_types);
    }

    /// True when `filter_dag` cannot prune over `table_schema`'s partition keys: a bound is compared against
    /// the type the Paimon schema gives the column, so a filter planned on a type that orders values
    /// differently can drop a partition holding matching rows. Non-partition columns cannot.
    static bool filterCannotPrunePartitions(const DB::PaimonTableSchema & table_schema, const DB::ActionsDAG & filter_dag)
    {
        auto comparable_type = [](const DB::DataTypePtr & type) { return removeNullable(removeLowCardinality(type)); };
        auto is_nullable = [](const DB::DataTypePtr & type) { return type->isNullable() || type->isLowCardinalityNullable(); };
        auto is_partition_key = [&](const String & name)
        {
            for (const auto & key : table_schema.partition_keys)
                if (key == name)
                    return true;
            return false;
        };

        for (const auto & required : filter_dag.getRequiredColumns())
        {
            const auto & name = required.getNameInStorage();
            if (!is_partition_key(name))
                continue;
            auto column_idx_it = table_schema.fields_by_name_indexes.find(name);
            if (column_idx_it == table_schema.fields_by_name_indexes.end())
                continue;
            const auto & schema_type = table_schema.fields[column_idx_it->second].type.clickhouse_data_type;
            const auto & filter_type = required.getTypeInStorage();
            if (!comparable_type(schema_type)->equals(*comparable_type(filter_type)))
                return true;
            /// A partition's NULL is read as the filter type's default, while `canBePruned` compares it as
            /// positive infinity, so it can be dropped while holding rows the filter matches.
            if (is_nullable(schema_type) && !is_nullable(filter_type))
                return true;
        }
        /// The columns inside an `indexHint` are not among the required ones.
        for (const auto & node : filter_dag.getNodes())
            if (node.type == DB::ActionsDAG::ActionType::FUNCTION)
                if (const auto * index_hint = DB::FunctionIndexHint::tryGet(node.function_base);
                    index_hint && filterCannotPrunePartitions(table_schema, index_hint->getActions()))
                    return true;
        return false;
    }

    PartitionPruner::PartitionPruner(const PaimonTableSchema & table_schema_,
                                     const DB::ActionsDAG & filter_dag_,
                                     DB::ContextPtr context_):
        table_schema(table_schema_)
    {
        if (!table_schema.partition_keys.empty())
        {
            const auto partition_columns_description = getPartitionColumnsDescription(table_schema);
            const auto partition_key_ast = createPartitionKeyAST(table_schema);

            partition_key = DB::KeyDescription::getKeyFromAST(
                partition_key_ast,
                partition_columns_description,
                {},
                context_);

            if (!filterCannotPrunePartitions(table_schema, filter_dag_))
            {
                DB::ActionsDAGWithInversionPushDown inverted_dag(filter_dag_.getOutputs().front(), context_, /* boolean_context */ true);
                key_condition.emplace(
                    inverted_dag, context_, partition_key.column_names, partition_key.expression, true /* single_point */);
            }
        }
    }

    bool PartitionPruner::canBePruned(const DB::PaimonManifestEntry & manifest_entry) const
    {
        if (!key_condition.has_value())
            return false;


        DB::Row partition_key_values = Paimon::getPartitionFields(manifest_entry.partition, table_schema);
        for (auto & value : partition_key_values)
        {
            if (value.isNull())
                value = POSITIVE_INFINITY;
        }
        if (partition_key_values.empty())
            return false;
        std::vector<DB::FieldRef> partition_key_values_ref(partition_key_values.begin(), partition_key_values.end());
        return !key_condition->mayBeTrueInRange(partition_key_values_ref.size(), partition_key_values_ref.data(), partition_key_values_ref.data(), partition_key.data_types);
    }
}
#endif
