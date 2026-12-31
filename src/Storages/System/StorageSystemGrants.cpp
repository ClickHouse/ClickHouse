#include <Storages/System/StorageSystemGrants.h>
#include <Storages/System/IStorageSystemOneBlock.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Storages/System/StorageSystemPrivileges.h>
#include <Storages/VirtualColumnUtils.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnSet.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Access/AccessControl.h>
#include <Access/Common/AccessRightsElement.h>
#include <Access/MemoryAccessStorage.h>
#include <Access/Role.h>
#include <Access/User.h>
#include <Functions/IFunction.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/Set.h>
#include <Processors/ISource.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <IO/WriteBufferFromString.h>
#include <algorithm>
#include <optional>
#include <unordered_set>

namespace DB
{
namespace
{

bool isGranteeName(const ActionsDAG::Node * node)
{
    return node->type == ActionsDAG::ActionType::INPUT
        && node->result_type->isNullable() && isString(removeNullable(node->result_type))
        && (node->result_name == "user_name" || node->result_name == "role_name");
}

bool isStringConstant(const ActionsDAG::Node * node)
{
    return node->type == ActionsDAG::ActionType::COLUMN && node->column && isString(removeNullable(node->result_type));
}

FutureSetPtr getGranteeSet(const ActionsDAG::Node * lhs, const ActionsDAG::Node * rhs)
{
    if (!isGranteeName(lhs) || rhs->type != ActionsDAG::ActionType::COLUMN || !rhs->column)
        return {};

    const auto * column_set = checkAndGetColumn<ColumnSet>(&rhs->column->getDataColumn());
    return column_set ? column_set->getData() : nullptr;
}

/// Evaluating arbitrary expressions on entities with no grants could throw even though they produce no rows.
bool canFilterGrantees(const ActionsDAG::Node * predicate, size_t num_grantees)
{
    const auto * node = skipAliases(predicate);
    if (node->type != ActionsDAG::ActionType::FUNCTION)
        return false;

    const auto & name = node->function_base->getName();
    if (name == "and" || name == "or")
        return std::ranges::all_of(node->children, [num_grantees](const auto * child) { return canFilterGrantees(child, num_grantees); });

    if (node->children.size() != 2)
        return false;

    const auto * lhs = skipAliases(node->children[0]);
    const auto * rhs = skipAliases(node->children[1]);
    if (name == "equals")
        return (isGranteeName(lhs) && isStringConstant(rhs)) || (isGranteeName(rhs) && isStringConstant(lhs));
    if (name == "in")
    {
        /// A concurrent insert into a `Set` table can change the final predicate after this
        /// prefilter has discarded an entity.
        const auto future_set = getGranteeSet(lhs, rhs);
        if (!future_set || future_set->isMutableDuringQuery())
            return false;

        /// For a broad `IN`, building and probing the name columns can cost more than expanding
        /// the grants, especially for users with only inherited privileges. Leave it to the final filter.
        const auto set = future_set->get();
        if (!set || set->getTotalRowCount() > num_grantees / 2)
            return false;

        /// Probing a non-string key can throw for a name that never reaches the final filter.
        const auto & key_types = set->getDataTypes();
        return key_types.size() == 1 && isString(removeNullable(key_types.front()));
    }
    return false;
}

const AccessRights * getDirectGrants(const IAccessEntity * entity)
{
    if (const auto * user = typeid_cast<const User *>(entity))
        return &user->access;
    if (const auto * role = typeid_cast<const Role *>(entity))
        return &role->access;
    return nullptr;
}

std::optional<std::pair<String, AccessEntityType>> tryGetGranteeName(const AccessControl & access_control, const UUID & id)
{
    const auto storage = access_control.findStorage(id);
    if (!storage)
        return {};

    /// `MemoryAccessStorage` already reads the entity to get its name. Skip entities
    /// with no direct grants before copying their names into the filter block.
    /// Other storages may be able to read just the name without loading the entity.
    if (!typeid_cast<const MemoryAccessStorage *>(storage.get()))
        return storage->tryReadNameWithType(id);

    const auto entity = storage->tryRead(id);
    const auto * grants = getDirectGrants(entity.get());
    if (!grants || grants->isEmpty())
        return {};
    return std::make_pair(entity->getName(), entity->getType());
}

std::vector<UUID> getGranteeIDs(const AccessControl & access_control, const ActionsDAG * predicate, const ContextPtr & context)
{
    ActionsDAG::NodeRawConstPtrs atoms;
    if (predicate)
        atoms = ActionsDAG::extractConjunctionAtoms(skipAliases(predicate->getOutputs().at(0)));

    /// A single top-level equality bounds the candidates. The final filter checks all other conditions.
    for (const auto * atom : atoms)
    {
        const auto * node = skipAliases(atom);
        if (node->type != ActionsDAG::ActionType::FUNCTION || node->function_base->getName() != "equals" || node->children.size() != 2)
            continue;

        const auto * column = skipAliases(node->children[0]);
        const auto * value = skipAliases(node->children[1]);
        if (!isGranteeName(column))
            std::swap(column, value);
        if (!isGranteeName(column) || !isStringConstant(value))
            continue;
        if (value->column->isNullAt(0))
            return {};

        const auto type = column->result_name == "user_name" ? AccessEntityType::USER : AccessEntityType::ROLE;
        const String name(value->column->getDataAt(0));

        /// As in `system.users`, look up the name in every storage to include shadowed entries.
        /// Resolve each UUID through `AccessControl` just as the full scan does.
        std::vector<UUID> matches;
        for (const auto & storage : access_control.getStorages())
            if (auto id = storage->find(type, name))
                matches.push_back(*id);
        return matches;
    }

    std::vector<UUID> ids;
    const ActionsDAG::Node * lookup_atom = nullptr;
    size_t directory_size = 0;

    /// Only inspect literal lists. A subquery must stay under the control of `CreatingSetsStep`,
    /// and a storage-backed set may change before the final filter runs.
    for (const auto * atom : atoms)
    {
        const auto * node = skipAliases(atom);
        if (node->type != ActionsDAG::ActionType::FUNCTION || node->function_base->getName() != "in" || node->children.size() != 2)
            continue;

        const auto * column = skipAliases(node->children[0]);
        const auto future_set = getGranteeSet(column, skipAliases(node->children[1]));
        const auto * tuple = typeid_cast<const FutureSetFromTuple *>(future_set.get());

        if (!tuple)
            continue;

        /// Bound the original list, including duplicates, before materializing its distinct keys.
        constexpr size_t max_literal_names = 1000;
        const size_t num_names = tuple->getInputRowCount();
        if (num_names > max_literal_names)
            continue;

        const auto set = tuple->get();
        const auto & types = set->getDataTypes();
        /// A nullable key can match the other grantee type when `transform_null_in` is enabled.
        if (types.size() != 1 || !isString(types.front()) || set->isTruncated())
            continue;

        /// A single short list needs no count. For conjunctions, keep the original directory
        /// size for the prefilter because two large lists can have very little overlap.
        const auto storages = access_control.getStorages();
        constexpr size_t short_list_size = 8;
        if (directory_size == 0 && (num_names > short_list_size || atoms.size() > 1))
        {
            for (const auto & storage : storages)
                directory_size += storage->getGranteeCountHint();
        }
        if (num_names > short_list_size && num_names > directory_size / 2)
            continue;

        const auto keys = tuple->getKeyColumns();
        if (keys.size() != 1 || keys.front()->size() != set->getTotalRowCount())
            continue;

        const auto type = column->result_name == "user_name" ? AccessEntityType::USER : AccessEntityType::ROLE;
        for (const auto & storage : storages)
        {
            /// A role and its legacy spelling may resolve to the same ID within one storage.
            /// Keep matches from different storages separate, as in the equality lookup.
            std::unordered_set<UUID> seen;
            for (size_t i = 0; i < keys.front()->size(); ++i)
            {
                auto id = storage->find(type, String(keys.front()->getDataAt(i)));
                if (id && seen.insert(*id).second)
                    ids.push_back(*id);
            }
        }

        if (ids.empty() || atoms.size() == 1)
            return ids;

        lookup_atom = atom;
        break;
    }

    if (!lookup_atom)
    {
        ids = access_control.findAll<User>();
        ids.append_range(access_control.findAll<Role>());
        directory_size = ids.size();
    }

    /// Apply the remaining name predicates to the candidates before expanding their grants.
    /// Keep each `OR` intact. An unsupported branch may match any grantee.
    std::erase_if(atoms, [&](const auto * atom) { return atom == lookup_atom || !canFilterGrantees(atom, directory_size); });
    if (auto filter = ActionsDAG::buildFilterActionsDAG(atoms))
    {
        auto name_type = make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>());
        Block grantees{{{}, name_type, "user_name"}, {{}, name_type, "role_name"}};
        auto names = grantees.cloneEmptyColumns();
        auto entity_ids = ColumnUUID::create();
        for (const auto & id : ids)
        {
            const auto grantee = tryGetGranteeName(access_control, id);
            if (!grantee)
                continue;

            const auto & [name, type] = *grantee;
            names[0]->insert(type == AccessEntityType::USER ? Field{name} : Field{});
            names[1]->insert(type == AccessEntityType::ROLE ? Field{name} : Field{});
            entity_ids->insertValue(id);
        }
        grantees.setColumns(std::move(names));
        grantees.insert({std::move(entity_ids), make_intrusive<DataTypeUUID>(), "_entity_id"});
        auto actions = std::make_shared<ExpressionActions>(std::move(*filter), ExpressionActionsSettings(context));
        VirtualColumnUtils::filterBlockWithExpression(actions, grantees);
        const auto & matched = assert_cast<const ColumnUUID &>(*grantees.getByName("_entity_id").column).getData();
        ids.assign(matched.begin(), matched.end());
    }
    return ids;
}

/// Let `CreatingSetsStep` build subquery sets before the first read. Preparing them during
/// planning would execute subqueries even when a `LIMIT 0` above a sort or aggregation discards the read.
class GrantsSource final : public ISource
{
public:
    GrantsSource(SharedHeader header_, ContextPtr context_, std::shared_ptr<const ActionsDAG> predicate_)
        : ISource(std::move(header_)), context(std::move(context_)), predicate(std::move(predicate_))
    {
    }

    String getName() const override { return "Grants"; }

private:
    Chunk generate() override;

    ContextPtr context;
    std::shared_ptr<const ActionsDAG> predicate;
    bool done = false;
};

class ReadFromSystemGrants final : public SourceStepWithFilter
{
public:
    using SourceStepWithFilter::SourceStepWithFilter;

    [[nodiscard]] String getName() const override { return "ReadFromSystemGrants"; }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override
    {
        /// Check access even if the pipeline never requests a chunk. If `select_from_system_db_requires_grant`
        /// is enabled, the access rights were already checked by `checkAccessRights` in the planner.
        if (!context->getAccessControl().doesSelectFromSystemDatabaseRequireGrant())
            context->checkAccess(AccessType::SHOW_USERS | AccessType::SHOW_ROLES);

        auto source = std::make_shared<GrantsSource>(getOutputHeader(), context, filter_actions_dag);
        processors.emplace_back(source);
        pipeline.init(Pipe(std::move(source)));
    }
};

}

StorageSystemGrants::StorageSystemGrants(const StorageID & table_id_, ColumnsDescription columns_description)
    : StorageWithCommonVirtualColumns(table_id_)
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(std::move(columns_description));
    storage_metadata.setVirtuals(IStorageSystemOneBlock::createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

ColumnsDescription StorageSystemGrants::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"user_name", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "User name."},
        {"role_name", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Role assigned to user account."},
        {"access_type", make_intrusive<DataTypeEnum16>(StorageSystemPrivileges::getAccessTypeEnumValues()), "Access parameters for ClickHouse user account."},
        {"access_object", make_intrusive<DataTypeString>(), "Parameter for access_type. Contains: "
            "1 - Name of the source type for READ/WRITE grants. "
            "2 - Name of the table engine for TABLE ENGINE grants. "
            "3 - Name of the user for grants like `SET DEFINER`."
        },
        {"database", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Name of a database."},
        {"table", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Name of a table."},
        {"column", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Name of a column to which access is granted."},
        {"is_partial_revoke", make_intrusive<DataTypeUInt8>(),
            "Logical value. It shows whether some privileges have been revoked. Possible values: "
            "0 — The row describes a grant, "
            "1 — The row describes a partial revoke."
        },
        {"grant_option", make_intrusive<DataTypeUInt8>(), "Permission is granted WITH GRANT OPTION."},
        {"is_wildcard", make_intrusive<DataTypeUInt8>(),
            "Logical value. It shows whether the grant is a wildcard prefix grant. Possible values: "
            "0 — The row does not describe a wildcard prefix grant, "
            "1 — The row describes a wildcard prefix grant (e.g. db*.* or foo.bar*)."
        },
        {"is_obsolete", make_intrusive<DataTypeUInt8>(),
            "Whether the granted privilege is obsolete. Such grants have no effect anymore and can be revoked."
        },
    };
}


void StorageSystemGrants::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t /*max_block_size*/,
    size_t /*num_streams*/)
{
    storage_snapshot->check(column_names);
    auto header = storage_snapshot->metadata->getSampleBlockWithVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::Reader);
    query_plan.addStep(std::make_unique<ReadFromSystemGrants>(
        std::make_shared<const Block>(std::move(header)), column_names, query_info, storage_snapshot, context));
}


Chunk GrantsSource::generate()
{
    if (done)
        return {};
    done = true;

    MutableColumns res_columns = getPort().getHeader().cloneEmptyColumns();
    const auto & access_control = context->getAccessControl();
    bool is_enabled_read_write_grants = access_control.isEnabledReadWriteGrants();

    const auto ids = getGranteeIDs(access_control, predicate.get(), context);

    size_t column_index = 0;
    auto & column_user_name = assert_cast<ColumnString &>(assert_cast<ColumnNullable &>(*res_columns[column_index]).getNestedColumn());
    auto & column_user_name_null_map = assert_cast<ColumnNullable &>(*res_columns[column_index]).getNullMapData();
    ++column_index;
    auto & column_role_name = assert_cast<ColumnString &>(assert_cast<ColumnNullable &>(*res_columns[column_index]).getNestedColumn());
    auto & column_role_name_null_map = assert_cast<ColumnNullable &>(*res_columns[column_index]).getNullMapData();
    ++column_index;
    auto & column_access_type = assert_cast<ColumnInt16 &>(*res_columns[column_index]).getData();
    ++column_index;
    auto & column_access_object = assert_cast<ColumnString &>(*res_columns[column_index]);
    ++column_index;
    auto & column_database = assert_cast<ColumnString &>(assert_cast<ColumnNullable &>(*res_columns[column_index]).getNestedColumn());
    auto & column_database_null_map = assert_cast<ColumnNullable &>(*res_columns[column_index]).getNullMapData();
    ++column_index;
    auto & column_table = assert_cast<ColumnString &>(assert_cast<ColumnNullable &>(*res_columns[column_index]).getNestedColumn());
    auto & column_table_null_map = assert_cast<ColumnNullable &>(*res_columns[column_index]).getNullMapData();
    ++column_index;
    auto & column_column = assert_cast<ColumnString &>(assert_cast<ColumnNullable &>(*res_columns[column_index]).getNestedColumn());
    auto & column_column_null_map = assert_cast<ColumnNullable &>(*res_columns[column_index]).getNullMapData();
    ++column_index;
    auto & column_is_partial_revoke = assert_cast<ColumnUInt8 &>(*res_columns[column_index]).getData();
    ++column_index;
    auto & column_grant_option = assert_cast<ColumnUInt8 &>(*res_columns[column_index]).getData();
    ++column_index;
    auto & column_is_wildcard = assert_cast<ColumnUInt8 &>(*res_columns[column_index]).getData();
    ++column_index;
    auto & column_is_obsolete = assert_cast<ColumnUInt8 &>(*res_columns[column_index]).getData();
    ++column_index;

    auto add_row = [&](const String & grantee_name,
                       AccessEntityType grantee_type,
                       AccessType access_type,
                       const String & access_object,
                       const String * database,
                       const String * table,
                       const String * column,
                       bool is_partial_revoke,
                       bool grant_option,
                       bool is_wildcard)
    {
        if (grantee_type == AccessEntityType::USER)
        {
            column_user_name.insertData(grantee_name.data(), grantee_name.length());
            column_user_name_null_map.push_back(false);
            column_role_name.insertDefault();
            column_role_name_null_map.push_back(true);
        }
        else if (grantee_type == AccessEntityType::ROLE)
        {
            column_user_name.insertDefault();
            column_user_name_null_map.push_back(true);
            column_role_name.insertData(grantee_name.data(), grantee_name.length());
            column_role_name_null_map.push_back(false);
        }
        else
            chassert(false);

        column_access_type.push_back(static_cast<Int16>(access_type));
        column_access_object.insertData(access_object.data(), access_object.length());

        if (database)
        {
            column_database.insertData(database->data(), database->length());
            column_database_null_map.push_back(false);
        }
        else
        {
            column_database.insertDefault();
            column_database_null_map.push_back(true);
        }

        if (table)
        {
            column_table.insertData(table->data(), table->length());
            column_table_null_map.push_back(false);
        }
        else
        {
            column_table.insertDefault();
            column_table_null_map.push_back(true);
        }

        if (column)
        {
            column_column.insertData(column->data(), column->length());
            column_column_null_map.push_back(false);
        }
        else
        {
            column_column.insertDefault();
            column_column_null_map.push_back(true);
        }

        column_is_partial_revoke.push_back(is_partial_revoke);
        column_grant_option.push_back(grant_option);
        column_is_wildcard.push_back(is_wildcard);
        column_is_obsolete.push_back(isObsolete(access_type));
    };

    auto add_rows = [&](const String & grantee_name,
                        AccessEntityType grantee_type,
                        const AccessRightsElements & elements)
    {
        for (const auto & element : elements)
        {
            auto access_types = element.access_flags.toAccessTypes();
            if (access_types.empty() || (!element.anyColumn() && element.columns.empty()))
                continue;

            const auto * database = element.anyDatabase() ? nullptr : &element.database;
            const auto * table = element.anyTable() ? nullptr : &element.table;

            String access_object = element.parameter;
            if (element.hasFilter() && is_enabled_read_write_grants)
            {
                WriteBufferFromOwnString buf;
                element.formatFilter(buf);
                access_object += buf.str();
            }

            const bool is_wildcard = element.wildcard;

            if (element.anyColumn())
            {
                for (const auto & access_type : access_types)
                    add_row(grantee_name, grantee_type, access_type, access_object, database, table, nullptr, element.is_partial_revoke, element.grant_option, is_wildcard);
            }
            else
            {
                for (const auto & access_type : access_types)
                    for (const auto & column : element.columns)
                        add_row(grantee_name, grantee_type, access_type, access_object, database, table, &column, element.is_partial_revoke, element.grant_option, is_wildcard);
            }
        }
    };

    for (const auto & id : ids)
    {
        auto entity = access_control.tryRead(id);
        const auto * access = getDirectGrants(entity.get());
        if (!access)
            continue;

        const String & grantee_name = entity->getName();
        const auto grantee_type = entity->getType();
        auto elements = access->getElements();
        add_rows(grantee_name, grantee_type, elements);
    }

    const size_t num_rows = res_columns.front()->size();
    if (!num_rows)
        return {};
    return Chunk(std::move(res_columns), num_rows);
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemGrants) }
