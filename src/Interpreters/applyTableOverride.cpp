#include <Interpreters/applyTableOverride.h>

#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTTableOverrides.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Parsers/ASTConstraintDeclaration.h>
#include <Parsers/ASTProjectionDeclaration.h>

namespace DB
{

void applyTableOverrideToCreateQuery(const ASTTableOverride & override, ASTCreateQuery * create_query)
{
    if (const auto * columns = override.columns)
    {
        if (!create_query->columns_list)
            create_query->set(create_query->columns_list, make_intrusive<ASTColumns>());
        auto & columns_list = create_query->mutableChild(create_query->columns_list);
        if (columns->columns)
        {
            for (const auto & override_column_ast : columns->columns->children)
            {
                const auto * override_column = override_column_ast->as<ASTColumnDeclaration>();
                if (!override_column)
                    continue;
                if (!columns_list.columns)
                    columns_list.set(columns_list.columns, make_intrusive<ASTExpressionList>());
                auto & dest_children = columns_list.mutableChild(columns_list.columns).children;
                auto exists = std::find_if(
                    dest_children.begin(),
                    dest_children.end(),
                    [&](ASTPtr node) -> bool { return node->as<ASTColumnDeclaration>()->name == override_column->name; });
                /// For columns, only allow adding ALIAS (non-physical) for now.
                /// TODO: This logic should instead be handled by validation that is
                ///       executed from InterpreterCreateQuery / InterpreterAlterQuery.
                if (exists == dest_children.end())
                {
                    if (override_column->default_specifier == ColumnDefaultSpecifier::Alias)
                        dest_children.emplace_back(override_column_ast);
                }
                else
                    dest_children[exists - dest_children.begin()] = override_column_ast;
            }
        }
        if (columns->indices)
        {
            for (const auto & override_index_ast : columns->indices->children)
            {
                const auto * override_index = override_index_ast->as<ASTIndexDeclaration>();
                if (!override_index)
                    continue;
                if (!columns_list.indices)
                    columns_list.set(columns_list.indices, make_intrusive<ASTExpressionList>());
                auto & dest_children = columns_list.mutableChild(columns_list.indices).children;
                auto exists = std::find_if(
                    dest_children.begin(),
                    dest_children.end(),
                    [&](ASTPtr node) -> bool { return node->as<ASTIndexDeclaration>()->name == override_index->name; });
                if (exists == dest_children.end())
                    dest_children.emplace_back(override_index_ast);
                else
                    dest_children[exists - dest_children.begin()] = override_index_ast;
            }
        }
        if (columns->constraints)
        {
            for (const auto & override_constraint_ast : columns->constraints->children)
            {
                const auto * override_constraint = override_constraint_ast->as<ASTConstraintDeclaration>();
                if (!override_constraint)
                    continue;
                if (!columns_list.constraints)
                    columns_list.set(columns_list.constraints, make_intrusive<ASTExpressionList>());
                auto & dest_children = columns_list.mutableChild(columns_list.constraints).children;
                auto exists = std::find_if(
                    dest_children.begin(),
                    dest_children.end(),
                    [&](ASTPtr node) -> bool { return node->as<ASTConstraintDeclaration>()->name == override_constraint->name; });
                if (exists == dest_children.end())
                    dest_children.emplace_back(override_constraint_ast);
                else
                    dest_children[exists - dest_children.begin()] = override_constraint_ast;
            }
        }
        if (columns->projections)
        {
            for (const auto & override_projection_ast : columns->projections->children)
            {
                const auto * override_projection = override_projection_ast->as<ASTProjectionDeclaration>();
                if (!override_projection)
                    continue;
                if (!columns_list.projections)
                    columns_list.set(columns_list.projections, make_intrusive<ASTExpressionList>());
                auto & dest_children = columns_list.mutableChild(columns_list.projections).children;
                auto exists = std::find_if(
                    dest_children.begin(),
                    dest_children.end(),
                    [&](ASTPtr node) -> bool { return node->as<ASTProjectionDeclaration>()->name == override_projection->name; });
                if (exists == dest_children.end())
                    dest_children.emplace_back(override_projection_ast);
                else
                    dest_children[exists - dest_children.begin()] = override_projection_ast;
            }
        }
    }
    if (const auto * storage = override.storage)
    {
        if (!create_query->storage)
            create_query->set(create_query->storage, make_intrusive<ASTStorage>());
        auto & create_storage = create_query->mutableChild(create_query->storage);
        if (storage->partition_by)
            create_storage.set(create_storage.partition_by, storage->partition_by->clone());
        if (storage->primary_key)
            create_storage.set(create_storage.primary_key, storage->primary_key->clone());
        if (storage->order_by)
            create_storage.set(create_storage.order_by, storage->order_by->clone());
        if (storage->sample_by)
            create_storage.set(create_storage.sample_by, storage->sample_by->clone());
        if (storage->ttl_table)
            create_storage.set(create_storage.ttl_table, storage->ttl_table->clone());
        // No support for overriding ENGINE and SETTINGS
    }

}

}
