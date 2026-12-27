#include <Parsers/ASTAlterQuery.h>

#include <Databases/DataLake/DataLakeConstants.h>
#include <IO/Operators.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Parsers/ASTConstraintDeclaration.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTPartition.h>
#include <Parsers/ASTProjectionDeclaration.h>
#include <Parsers/ASTQueryParameter.h>
#include <Parsers/ASTStatisticsDeclaration.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTTTLElement.h>
#include <Parsers/ASTSQLSecurity.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTAssignment.h>
#include <Parsers/ASTRefreshStrategy.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/DataDestinationType.h>
#include <base/scope_guard.h>
#include <Common/SipHash.h>
#include <Common/quoteString.h>
#include <base/EnumReflection.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int UNEXPECTED_AST_STRUCTURE;
    extern const int BAD_ARGUMENTS;
}

String ASTAlterCommand::getID(char delim) const
{
    return fmt::format("AlterCommand{}{}", delim, type);
}

void ASTAlterCommand::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    /// The expression members are children. These flags, destinations, and names select clauses
    /// within one command type and otherwise remain outside the tree.
    IAST::updateTreeHashImpl(hash_state, ignore_aliases);
    const auto update_string = [&hash_state](const String & value)
    {
        hash_state.update(value.size());
        hash_state.update(value);
    };

    hash_state.update(detach);
    hash_state.update(part);
    hash_state.update(part_like);
    hash_state.update(clear_column);
    hash_state.update(clear_index);
    hash_state.update(clear_statistics);
    hash_state.update(clear_projection);
    hash_state.update(if_not_exists);
    hash_state.update(if_exists);
    hash_state.update(first);
    hash_state.update(on_local_group);
    hash_state.update(static_cast<UInt8>(move_destination_type));
    update_string(move_destination_name);
    update_string(from);
    update_string(with_name);
    update_string(from_database);
    update_string(from_table);
    hash_state.update(replace);
    update_string(to_database);
    update_string(to_table);
    update_string(snapshot_name);
    update_string(execute_command_name);
    update_string(remove_property);
}

ASTPtr ASTAlterCommand::clone() const
{
    auto res = make_intrusive<ASTAlterCommand>(*this);
    res->children.clear();

    if (col_decl)
        res->col_decl = res->children.emplace_back(col_decl->clone()).get();
    if (column)
        res->column = res->children.emplace_back(column->clone()).get();
    if (order_by)
        res->order_by = res->children.emplace_back(order_by->clone()).get();
    if (sample_by)
        res->sample_by = res->children.emplace_back(sample_by->clone()).get();
    if (index_decl)
        res->index_decl = res->children.emplace_back(index_decl->clone()).get();
    if (index)
        res->index = res->children.emplace_back(index->clone()).get();
    if (constraint_decl)
        res->constraint_decl = res->children.emplace_back(constraint_decl->clone()).get();
    if (constraint)
        res->constraint = res->children.emplace_back(constraint->clone()).get();
    if (projection_decl)
        res->projection_decl = res->children.emplace_back(projection_decl->clone()).get();
    if (projection)
        res->projection = res->children.emplace_back(projection->clone()).get();
    if (statistics_decl)
        res->statistics_decl = res->children.emplace_back(statistics_decl->clone()).get();
    if (partition)
        res->partition = res->children.emplace_back(partition->clone()).get();
    if (partitions)
        res->partitions = res->children.emplace_back(partitions->clone()).get();
    if (predicate)
        res->predicate = res->children.emplace_back(predicate->clone()).get();
    if (update_assignments)
        res->update_assignments = res->children.emplace_back(update_assignments->clone()).get();
    if (comment)
        res->comment = res->children.emplace_back(comment->clone()).get();
    if (ttl)
        res->ttl = res->children.emplace_back(ttl->clone()).get();
    if (settings_changes)
        res->settings_changes = res->children.emplace_back(settings_changes->clone()).get();
    if (settings_resets)
        res->settings_resets = res->children.emplace_back(settings_resets->clone()).get();
    if (select)
        res->select = res->children.emplace_back(select->clone()).get();
    if (sql_security)
        res->sql_security = res->children.emplace_back(sql_security->clone()).get();
    if (rename_to)
        res->rename_to = res->children.emplace_back(rename_to->clone()).get();
    if (snapshot_desc)
        res->snapshot_desc = res->children.emplace_back(snapshot_desc->clone()).get();
    if (execute_args)
        res->execute_args = res->children.emplace_back(execute_args->clone()).get();
    if (add_enum_values)
        res->add_enum_values = res->children.emplace_back(add_enum_values->clone());
    if (refresh)
        res->refresh = res->children.emplace_back(refresh->clone()).get();

    return res;
}

void ASTAlterCommand::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "AlterCommand");
    w.writeString("command_type", magic_enum::enum_name(type));

    w.writeBool("detach", detach);
    w.writeBool("part", part);
    w.writeBool("part_like", part_like);
    w.writeBool("clear_column", clear_column);
    w.writeBool("clear_index", clear_index);
    w.writeBool("clear_statistics", clear_statistics);
    w.writeBool("clear_projection", clear_projection);
    w.writeBool("if_not_exists", if_not_exists);
    w.writeBool("if_exists", if_exists);
    w.writeBool("first", first);
    w.writeBool("on_local_group", on_local_group);
    w.writeBool("replace", replace);

    if (type == ASTAlterCommand::MOVE_PARTITION)
        w.writeString("move_destination_type", magic_enum::enum_name(move_destination_type));

    if (!move_destination_name.empty())
        w.writeString("move_destination_name", move_destination_name);
    if (!from.empty())
        w.writeString("from", from);
    if (!with_name.empty())
        w.writeString("with_name", with_name);
    if (!from_database.empty())
        w.writeString("from_database", from_database);
    if (!from_table.empty())
        w.writeString("from_table", from_table);
    if (!to_database.empty())
        w.writeString("to_database", to_database);
    if (!to_table.empty())
        w.writeString("to_table", to_table);
    if (!snapshot_name.empty())
        w.writeString("snapshot_name", snapshot_name);
    if (!execute_command_name.empty())
        w.writeString("execute_command_name", execute_command_name);
    if (!remove_property.empty())
        w.writeString("remove_property", remove_property);

    w.writeChild("col_decl", col_decl);
    w.writeChild("column", column);
    w.writeChild("order_by", order_by);
    w.writeChild("sample_by", sample_by);
    w.writeChild("index_decl", index_decl);
    w.writeChild("index", index);
    w.writeChild("constraint_decl", constraint_decl);
    w.writeChild("constraint", constraint);
    w.writeChild("projection_decl", projection_decl);
    w.writeChild("projection", projection);
    w.writeChild("statistics_decl", statistics_decl);
    w.writeChild("partition", partition);
    /// The multi-partition `DELETE/UPDATE ... IN PARTITION p1, p2` form is carried separately from the
    /// single-partition `partition` slot; without it the round-trip would silently widen the mutation to
    /// the whole table.
    w.writeChild("partitions", partitions);
    w.writeChild("predicate", predicate);
    w.writeChild("update_assignments", update_assignments);
    w.writeChild("comment", comment);
    w.writeChild("ttl", ttl);
    w.writeChild("settings_changes", settings_changes);
    w.writeChild("settings_resets", settings_resets);
    w.writeChild("select", select);
    w.writeChild("sql_security", sql_security);
    w.writeChild("rename_to", rename_to);
    w.writeChild("refresh", refresh);
    w.writeChild("snapshot_desc", snapshot_desc);
    w.writeChild("execute_args", execute_args);
    /// `ALTER TABLE ... MODIFY COLUMN x ADD ENUM VALUES (...)` stores the new enum values here and
    /// `formatImpl` emits the `ADD ENUM VALUES` clause for them; serialize it so the JSON round-trip
    /// does not silently drop the clause and change the command's semantics.
    w.writeChild("add_enum_values", add_enum_values);
}

void ASTAlterCommand::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);

    if (!r.has("command_type"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'command_type' field in `AlterCommand` during AST JSON deserialization");
    String command_type_str = r.getString("command_type");
    auto command_type_opt = magic_enum::enum_cast<Type>(command_type_str);
    /// `NO_TYPE` is the unset default rather than a command name; every accepted parse assigns a real type.
    if (!command_type_opt || *command_type_opt == ASTAlterCommand::NO_TYPE)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown ALTER command_type: '{}'", command_type_str);
    type = *command_type_opt;

    detach = r.getBool("detach");
    part = r.getBool("part");
    part_like = r.getBool("part_like");
    if (part_like && (type != ASTAlterCommand::DROP_DETACHED_PARTITION || !part))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'part_like' is only valid for DROP DETACHED PART during AST JSON deserialization");
    clear_column = r.getBool("clear_column");
    clear_index = r.getBool("clear_index");
    clear_statistics = r.getBool("clear_statistics");
    clear_projection = r.getBool("clear_projection");
    if_not_exists = r.getBool("if_not_exists");
    if_exists = r.getBool("if_exists");
    first = r.getBool("first");
    on_local_group = r.getBool("on_local_group") && (type == MODIFY_SETTING || type == RESET_SETTING);
    replace = r.getBool("replace");

    if (r.has("move_destination_type"))
    {
        String move_dest_type_str = r.getString("move_destination_type");
        auto move_dest_opt = magic_enum::enum_cast<DataDestinationType>(move_dest_type_str);
        if (!move_dest_opt)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown move_destination_type: '{}'", move_dest_type_str);
        move_destination_type = *move_dest_opt;
    }

    move_destination_name = r.getString("move_destination_name");
    from = r.getString("from");
    with_name = r.getString("with_name");
    from_database = r.getString("from_database");
    from_table = r.getString("from_table");
    to_database = r.getString("to_database");
    to_table = r.getString("to_table");
    snapshot_name = r.getString("snapshot_name");
    execute_command_name = r.getString("execute_command_name");
    remove_property = r.getString("remove_property");

    /// `snapshot_desc` and `execute_args` are arbitrary expressions/lists with no single parser-produced node type.
    auto readRawChild = [&](const char * key, IAST *& field)
    {
        auto child = r.readChild(key);
        if (child)
        {
            field = child.get();
            children.push_back(std::move(child));
        }
    };

    auto readExprChild = [&](const char * key, IAST *& field)
    {
        auto child = r.readExpressionChild(key);
        if (child)
        {
            field = child.get();
            children.push_back(std::move(child));
        }
    };

    /// The remaining children are parser-owned concrete node types that `AlterCommand::parse` and
    /// `MutationCommands` downcast unconditionally (e.g. `col_decl` to `ASTColumnDeclaration`, the
    /// `*_decl` fields to their declaration nodes, `column`/`index`/`constraint`/`projection`/
    /// `rename_to` to `ASTIdentifier`, `settings_changes` to `ASTSetQuery`, `sql_security` to
    /// `ASTSQLSecurity`). Restoring them generically would let a wrong node type from malformed
    /// `clickhouse_json` reach those downcasts as an internal cast error instead of a user-facing
    /// `BAD_ARGUMENTS`, so validate the type at the JSON boundary.
    auto readTypedChild = [&]<typename T>(const char * key, IAST *& field)
    {
        auto child = r.readChildOfType<T>(key);
        if (child)
        {
            field = child.get();
            children.push_back(std::move(child));
        }
    };

    readTypedChild.operator()<ASTColumnDeclaration>("col_decl", col_decl);
    readTypedChild.operator()<ASTIdentifier>("column", column);
    readExprChild("order_by", order_by);
    readExprChild("sample_by", sample_by);
    readTypedChild.operator()<ASTIndexDeclaration>("index_decl", index_decl);
    /// Only `ParserCreateIndexQuery` sets `part_of_create_index_query`, and `ASTCreateIndexQuery::convertToASTAlterCommand`
    /// clears it in the command it builds. The index of an `ADD INDEX` with the flag is stored without its name, so the
    /// definition can parse back as another index: `ADD INDEX x x + y` is stored as `INDEX x + y`, an index `x` on `+y`.
    if (index_decl && index_decl->as<ASTIndexDeclaration &>().part_of_create_index_query)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'part_of_create_index_query' is not allowed for the index of an ALTER command during AST JSON deserialization");
    readTypedChild.operator()<ASTIdentifier>("index", index);
    readTypedChild.operator()<ASTConstraintDeclaration>("constraint_decl", constraint_decl);
    readTypedChild.operator()<ASTIdentifier>("constraint", constraint);
    readTypedChild.operator()<ASTProjectionDeclaration>("projection_decl", projection_decl);
    readTypedChild.operator()<ASTIdentifier>("projection", projection);
    readTypedChild.operator()<ASTStatisticsDeclaration>("statistics_decl", statistics_decl);
    /// `partition` is not an arbitrary expression slot: `ParserAlterQuery` builds it with
    /// `ParserPartition` for the `... PARTITION ...` forms and with a string literal or query
    /// parameter (`ParserStringAndSubstitution`) for the `... PART ...` forms — the 'part' flag,
    /// which the parser produces only for the `DROP`/`DROP DETACHED`/`ATTACH`/`MOVE`/`FETCH`
    /// `PART` commands. Execution relies on those shapes: `MergeTreeData::getPartitionIDFromQuery`
    /// downcasts the `PARTITION` forms with `->as<ASTPartition &>()` and `getPartNameFromAST`
    /// requires a string `ASTLiteral` for `PART`. Restoring the slot generically would let
    /// malformed `clickhouse_json` reach those internal casts and could format parser-impossible
    /// SQL such as `DROP PART PARTITION 1`, so validate the node shape against the 'part' flag.
    if (part)
    {
        switch (type)
        {
            case ASTAlterCommand::DROP_PARTITION:
            case ASTAlterCommand::DROP_DETACHED_PARTITION:
            case ASTAlterCommand::ATTACH_PARTITION:
            case ASTAlterCommand::MOVE_PARTITION:
            case ASTAlterCommand::FETCH_PARTITION:
                break;
            default:
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "'part' is only valid for the DROP/DROP DETACHED/ATTACH/MOVE/FETCH PART commands, "
                    "not '{}', during AST JSON deserialization",
                    magic_enum::enum_name(type));
        }
    }
    if (auto partition_child = r.readChild("partition"))
    {
        if (part)
        {
            const auto * partition_literal = partition_child->as<ASTLiteral>();
            if ((!partition_literal || partition_literal->value.getType() != Field::Types::String)
                && !partition_child->as<ASTQueryParameter>())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "'partition' must be a string literal or query parameter for the PART form "
                    "of an ALTER command during AST JSON deserialization");
        }
        else if (!partition_child->as<ASTPartition>())
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'partition' must be a `Partition` node for the PARTITION form of an ALTER command "
                "during AST JSON deserialization");
        }
        partition = partition_child.get();
        children.push_back(std::move(partition_child));
    }
    /// `partitions` is the multi-partition `IN PARTITION p1, p2, ...` form, which `ParserAlterQuery`
    /// produces only for `DELETE` and `UPDATE` and never together with the single-partition `partition`
    /// slot.
    if (auto partitions_child = r.readPartitionListChild("partitions"))
    {
        if (type != ASTAlterCommand::DELETE && type != ASTAlterCommand::UPDATE)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'partitions' (a multi-partition IN PARTITION) is only valid for the DELETE and UPDATE commands, "
                "not '{}', during AST JSON deserialization",
                magic_enum::enum_name(type));
        if (partition)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'partition' and 'partitions' cannot be set at the same time during AST JSON deserialization");
        partitions = partitions_child.get();
        children.push_back(std::move(partitions_child));
    }
    readExprChild("predicate", predicate);
    /// `update_assignments` is an `ASTExpressionList` of `ASTAssignment` (`MutationCommand::parse`
    /// downcasts each child to `ASTAssignment`).
    readTypedChild.operator()<ASTExpressionList>("update_assignments", update_assignments);
    if (update_assignments)
        for (const auto & assignment : update_assignments->children)
            if (!assignment || !assignment->as<ASTAssignment>())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "ALTER UPDATE 'update_assignments' must contain only assignments during AST JSON deserialization");
    /// `comment` (COMMENT COLUMN / MODIFY COMMENT / MODIFY DATABASE COMMENT) is parsed by
    /// `ParserStringLiteral`; `AlterCommands` reads `comment->as<ASTLiteral &>().value.safeGet<String>()`,
    /// so require a string literal (not merely an `ASTLiteral`) here.
    if (auto comment_child = r.readStringLiteralChild("comment"))
    {
        comment = comment_child.get();
        children.push_back(std::move(comment_child));
    }
    readExprChild("ttl", ttl);
    /// `TTLDescription::getTTLFromAST` reads a child that is not an `ASTTTLElement` as a column TTL,
    /// so `ttl` carries the same list-of-`ASTTTLElement` contract as `ASTStorage`'s `ttl_table`.
    if (ttl)
    {
        const auto * ttl_list = ttl->as<ASTExpressionList>();
        if (!ttl_list)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'ttl' must be a list of TTL elements during AST JSON deserialization");
        if (ttl_list->children.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'ttl' must not be an empty list during AST JSON deserialization");
        for (const auto & ttl_element : ttl_list->children)
            if (!ttl_element || !ttl_element->as<ASTTTLElement>())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "'ttl' must be a list of TTL elements during AST JSON deserialization");
    }
    readTypedChild.operator()<ASTSetQuery>("settings_changes", settings_changes);
    /// `settings_resets` is an `ASTExpressionList` of `ASTIdentifier` (the reset setting names).
    readTypedChild.operator()<ASTExpressionList>("settings_resets", settings_resets);
    if (settings_resets)
        for (const auto & setting : settings_resets->children)
            if (!setting || !setting->as<ASTIdentifier>())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "ALTER 'settings_resets' must contain only setting identifiers during AST JSON deserialization");
    /// `select` (MODIFY QUERY) is an `ASTSelectWithUnionQuery`; `refresh` (MODIFY REFRESH) an `ASTRefreshStrategy`.
    if (auto select_child = r.readScreenedChildOfType<ASTSelectWithUnionQuery>("select"))
    {
        select = select_child.get();
        children.push_back(std::move(select_child));
    }
    readTypedChild.operator()<ASTSQLSecurity>("sql_security", sql_security);
    readTypedChild.operator()<ASTIdentifier>("rename_to", rename_to);
    readRawChild("snapshot_desc", snapshot_desc);
    readRawChild("execute_args", execute_args);

    readTypedChild.operator()<ASTRefreshStrategy>("refresh", refresh);

    /// `ADD ENUM VALUES (...)` is parser-produced as an `ASTExpressionList`; `formatImpl` emits it
    /// for `MODIFY_COLUMN`, so it must round-trip through JSON (see `writeJSON`).
    add_enum_values = r.readChildOfType<ASTExpressionList>("add_enum_values");
    if (add_enum_values)
        children.push_back(add_enum_values);

    /// Validate that all children required by `formatImpl` for this command type are present.
    /// Without this, a malformed JSON could produce a command whose `formatImpl` dereferences a null member.
    auto require = [&](const IAST * field, const char * field_name)
    {
        if (!field)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Missing required '{}' field for ALTER command of type '{}' during AST JSON deserialization",
                field_name, magic_enum::enum_name(type));
    };

    switch (type)
    {
        case ASTAlterCommand::ADD_COLUMN:
            require(col_decl, "col_decl");
            break;
        case ASTAlterCommand::DROP_COLUMN:
            require(column, "column");
            break;
        case ASTAlterCommand::MODIFY_COLUMN:
        {
            require(col_decl, "col_decl");
            /// `MODIFY COLUMN` has exactly one parser sub-form: `REMOVE <prop>`, `MODIFY SETTING ...`,
            /// `RESET SETTING ...`, `ADD ENUM VALUES (...)`, or the plain modify (optionally `FIRST`/
            /// `AFTER`). `formatImpl` prints only the first matching sub-form, but `AlterCommand::parse`
            /// still copies the hidden fields (`metadata.columns.modify` applies `first`/`after_column`,
            /// `settings_changes`, `settings_resets`), so a payload could execute a reorder or setting
            /// reset that the formatted SQL hides. Reject parser-impossible combinations: at most one
            /// sub-form, and `first`/`column` (AFTER) only for the plain modify form.
            const int sub_forms = static_cast<int>(!remove_property.empty()) + static_cast<int>(settings_changes != nullptr)
                + static_cast<int>(settings_resets != nullptr) + static_cast<int>(add_enum_values != nullptr);
            if (sub_forms > 1)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "`MODIFY COLUMN` cannot combine REMOVE / MODIFY SETTING / RESET SETTING / ADD ENUM VALUES during AST JSON deserialization");
            if (sub_forms == 1 && (first || column))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "`MODIFY COLUMN` 'first'/'column' (AFTER) are only valid for the plain modify form during AST JSON deserialization");
            if (first && column)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "`MODIFY COLUMN` cannot set both 'first' (FIRST) and 'column' (AFTER) during AST JSON deserialization");
            break;
        }
        case ASTAlterCommand::MATERIALIZE_COLUMN:
            require(column, "column");
            break;
        case ASTAlterCommand::COMMENT_COLUMN:
            require(column, "column");
            require(comment, "comment");
            break;
        case ASTAlterCommand::MODIFY_COMMENT:
        case ASTAlterCommand::MODIFY_DATABASE_COMMENT:
            require(comment, "comment");
            break;
        case ASTAlterCommand::MODIFY_ORDER_BY:
            require(order_by, "order_by");
            break;
        case ASTAlterCommand::MODIFY_SAMPLE_BY:
            require(sample_by, "sample_by");
            break;
        case ASTAlterCommand::ADD_INDEX:
        case ASTAlterCommand::ADD_LOOKUP_INDEX:
            require(index_decl, "index_decl");
            /// The parser produces either `FIRST` or `AFTER <index>`, never both. `formatImpl` prints
            /// only `FIRST`, but `AlterCommand::apply` lets `after_index_name` override the `first`
            /// insertion position, so a payload with both would format as `ADD INDEX ... FIRST` while
            /// inserting after another index. Reject the parser-impossible combination.
            if (first && index)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "`ADD INDEX`/`ADD LOOKUP INDEX` cannot set both 'first' (FIRST) and 'column' (AFTER) during AST JSON deserialization");
            /// `part_of_create_index_query` is parser-private state of `CREATE INDEX` (cleared when it is converted
            /// to an `ALTER` command). It makes `formatImpl` omit the index name, so the DDL replayed by `ON CLUSTER`
            /// or a `Replicated` database, and the persisted metadata, would become unparsable.
            if (const auto * index_declaration = index_decl->as<ASTIndexDeclaration>();
                index_declaration && index_declaration->part_of_create_index_query)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "`ADD INDEX`/`ADD LOOKUP INDEX` cannot set 'part_of_create_index_query' during AST JSON deserialization");
            /// `formatImpl` prints `ADD LOOKUP INDEX` from the command type, and the declaration prints `GRANULARITY`
            /// unless `is_lookup_index` is set, while the parser forbids `GRANULARITY` for a lookup index. A mismatch
            /// would format into SQL that does not parse, breaking `ON CLUSTER` and `Replicated` database replay.
            if (const auto * index_declaration = index_decl->as<ASTIndexDeclaration>();
                index_declaration && index_declaration->is_lookup_index != (type == ASTAlterCommand::ADD_LOOKUP_INDEX))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "'is_lookup_index' must be set exactly for `ADD LOOKUP INDEX` during AST JSON deserialization");
            break;
        case ASTAlterCommand::DROP_INDEX:
        case ASTAlterCommand::MATERIALIZE_INDEX:
        case ASTAlterCommand::DROP_LOOKUP_INDEX:
            require(index, "index");
            break;
        case ASTAlterCommand::ADD_STATISTICS:
        case ASTAlterCommand::MODIFY_STATISTICS:
            require(statistics_decl, "statistics_decl");
            /// `ADD`/`MODIFY STATISTICS` are parsed with `ParserStatisticsDeclaration` (a `TYPE` list);
            /// `AlterCommand::parse` unconditionally calls `ASTStatisticsDeclaration::getTypeNames`, which
            /// asserts `types != nullptr`. Reject the no-types declaration shape here.
            if (!statistics_decl->as<ASTStatisticsDeclaration &>().types)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "ADD/MODIFY STATISTICS requires a TYPE list ('statistics_decl' must have 'types') during AST JSON deserialization");
            break;
        case ASTAlterCommand::MATERIALIZE_STATISTICS:
            /// `MATERIALIZE STATISTICS ALL` is parser-produced with a null declaration (`writeJSON` omits
            /// it and `formatImpl` emits `ALL`); the column-list form carries one. Allow the null form, but
            /// reject a `TYPE` list when a declaration is present (parser-impossible:
            /// `ParserStatisticsDeclarationWithoutTypes`).
            if (statistics_decl && statistics_decl->as<ASTStatisticsDeclaration &>().types)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "MATERIALIZE STATISTICS must not carry a TYPE list ('statistics_decl' 'types') during AST JSON deserialization");
            /// `IF EXISTS` and `IN PARTITION` are parsed only in the column-list branch, so the `ALL` form
            /// (null declaration) never carries either, and `formatImpl` has nowhere to print them.
            if (if_exists && !statistics_decl)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "MATERIALIZE STATISTICS ALL (no 'statistics_decl') must not set 'if_exists' during AST JSON deserialization");
            if (partition && !statistics_decl)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "MATERIALIZE STATISTICS ALL (no 'statistics_decl') must not set 'partition' during AST JSON deserialization");
            break;
        case ASTAlterCommand::DROP_STATISTICS:
            /// `CLEAR STATISTICS ALL` (`clear_statistics`) is parser-produced with a null declaration; plain
            /// `DROP STATISTICS` and the non-`ALL` `CLEAR STATISTICS <cols>` form always carry a column-list
            /// declaration. A `TYPE` list is parser-impossible for any of them.
            if (!clear_statistics)
                require(statistics_decl, "statistics_decl");
            if (statistics_decl && statistics_decl->as<ASTStatisticsDeclaration &>().types)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "DROP/CLEAR STATISTICS must not carry a TYPE list ('statistics_decl' 'types') during AST JSON deserialization");
            /// `IF EXISTS` and `IN PARTITION` are parsed only where a column-list declaration is also
            /// required, so the `CLEAR STATISTICS ALL` form (null declaration) never carries either:
            /// `IF EXISTS ALL` reparses as a column named `ALL`, `ALL IN PARTITION p` not at all.
            if (if_exists && !statistics_decl)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "CLEAR STATISTICS ALL (no 'statistics_decl') must not set 'if_exists' during AST JSON deserialization");
            if (partition && !statistics_decl)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "CLEAR STATISTICS ALL (no 'statistics_decl') must not set 'partition' during AST JSON deserialization");
            break;
        case ASTAlterCommand::ADD_CONSTRAINT:
        case ASTAlterCommand::MODIFY_CONSTRAINT:
            require(constraint_decl, "constraint_decl");
            break;
        case ASTAlterCommand::DROP_CONSTRAINT:
            require(constraint, "constraint");
            break;
        case ASTAlterCommand::ADD_PROJECTION:
        case ASTAlterCommand::MODIFY_PROJECTION:
            require(projection_decl, "projection_decl");
            break;
        case ASTAlterCommand::DROP_PROJECTION:
        case ASTAlterCommand::MATERIALIZE_PROJECTION:
            require(projection, "projection");
            break;
        case ASTAlterCommand::DROP_PARTITION:
        case ASTAlterCommand::DROP_DETACHED_PARTITION:
        case ASTAlterCommand::FORGET_PARTITION:
        case ASTAlterCommand::ATTACH_PARTITION:
        case ASTAlterCommand::FREEZE_PARTITION:
            require(partition, "partition");
            break;
        case ASTAlterCommand::REPLACE_PARTITION:
            /// `[ATTACH|REPLACE] PARTITION ... FROM [db.]table` — the parser always parses a source table
            /// (`from_database` is optional, defaulting to the current database). `formatImpl` emits
            /// `FROM <from_table>`, so an empty `from_table` would format a parser-impossible `FROM `.
            require(partition, "partition");
            if (from_table.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "REPLACE/ATTACH PARTITION FROM requires a non-empty 'from_table' during AST JSON deserialization");
            break;
        case ASTAlterCommand::FETCH_PARTITION:
            /// `FETCH PART[ITION] ... FROM '<path>'` — the parser always requires the `FROM` path; an empty
            /// path is never a valid source. `formatImpl` emits `FROM <from>`.
            require(partition, "partition");
            if (from.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "FETCH PARTITION requires a non-empty 'from' (FROM path) during AST JSON deserialization");
            break;
        case ASTAlterCommand::UNFREEZE_PARTITION:
            /// `UNFREEZE PARTITION ... WITH NAME '<name>'` — unlike `FREEZE`, the parser requires `WITH NAME`,
            /// so the backup name must be present. `formatImpl` only emits `WITH NAME` for a non-empty name.
            require(partition, "partition");
            if (with_name.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "UNFREEZE PARTITION requires a non-empty 'with_name' (WITH NAME) during AST JSON deserialization");
            break;
        case ASTAlterCommand::UNFREEZE_ALL:
            /// `UNFREEZE WITH NAME '<name>'` — the parser requires `WITH NAME` for the all-partitions form too.
            if (with_name.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "UNFREEZE requires a non-empty 'with_name' (WITH NAME) during AST JSON deserialization");
            break;
        case ASTAlterCommand::MOVE_PARTITION:
            require(partition, "partition");
            /// `writeJSON` only emits `move_destination_type` for `MOVE_PARTITION`, so it must be present here.
            if (!r.has("move_destination_type"))
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Missing required 'move_destination_type' field for ALTER command of type 'MOVE_PARTITION' "
                    "during AST JSON deserialization");
            switch (move_destination_type)
            {
                case DataDestinationType::DISK:
                case DataDestinationType::VOLUME:
                case DataDestinationType::SHARD:
                    /// `TO SHARD` exists only in the `MOVE PART` grammar branch, and
                    /// `movePartitionToShard` reads the part name off an `ASTLiteral`.
                    if (move_destination_type == DataDestinationType::SHARD && !part)
                        throw Exception(
                            ErrorCodes::BAD_ARGUMENTS,
                            "move_destination_type 'SHARD' requires the PART form ('part' set) of MOVE "
                            "during AST JSON deserialization");
                    if (move_destination_name.empty())
                        throw Exception(
                            ErrorCodes::BAD_ARGUMENTS,
                            "Missing required 'move_destination_name' field for ALTER command of type 'MOVE_PARTITION' "
                            "with move_destination_type '{}' during AST JSON deserialization",
                            magic_enum::enum_name(move_destination_type));
                    break;
                case DataDestinationType::TABLE:
                    /// `TO TABLE` exists only in the `MOVE PARTITION` grammar branch, and
                    /// `getPartitionIDFromQuery` downcasts `partition` to `ASTPartition`.
                    if (part)
                        throw Exception(
                            ErrorCodes::BAD_ARGUMENTS,
                            "move_destination_type 'TABLE' requires the PARTITION form ('part' unset) of MOVE "
                            "during AST JSON deserialization");
                    if (to_table.empty())
                        throw Exception(
                            ErrorCodes::BAD_ARGUMENTS,
                            "Missing required 'to_table' field for ALTER command of type 'MOVE_PARTITION' "
                            "with move_destination_type 'TABLE' during AST JSON deserialization");
                    break;
                default:
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "Unsupported move_destination_type '{}' for ALTER command of type 'MOVE_PARTITION' "
                        "during AST JSON deserialization",
                        magic_enum::enum_name(move_destination_type));
            }
            break;
        case ASTAlterCommand::DELETE:
            require(predicate, "predicate");
            break;
        case ASTAlterCommand::UPDATE:
            require(update_assignments, "update_assignments");
            require(predicate, "predicate");
            break;
        case ASTAlterCommand::MODIFY_TTL:
            require(ttl, "ttl");
            break;
        case ASTAlterCommand::MODIFY_SETTING:
        case ASTAlterCommand::MODIFY_DATABASE_SETTING:
            require(settings_changes, "settings_changes");
            break;
        case ASTAlterCommand::RESET_SETTING:
            require(settings_resets, "settings_resets");
            break;
        case ASTAlterCommand::MODIFY_QUERY:
            require(select, "select");
            break;
        case ASTAlterCommand::MODIFY_REFRESH:
            require(refresh, "refresh");
            break;
        case ASTAlterCommand::RENAME_COLUMN:
            require(column, "column");
            require(rename_to, "rename_to");
            break;
        case ASTAlterCommand::MODIFY_SQL_SECURITY:
            require(sql_security, "sql_security");
            break;
        default:
            break;
    }

    /// `IN PARTITION` is parser-produced only for the `CLEAR` forms (and the materialize forms), never for
    /// the metadata-only `DROP COLUMN/INDEX/STATISTICS/PROJECTION` variants. `formatImpl` would emit a
    /// parser-impossible `DROP ... IN PARTITION`, and `AlterCommand::apply` skips metadata removal whenever
    /// a partition is present (and `tryConvertToMutationCommand` reparses the formatted text). Reject a
    /// `partition` on the drop variants (`clear_*` flag false); `CLEAR`/materialize forms keep it.
    if (partition)
    {
        if ((type == ASTAlterCommand::DROP_COLUMN && !clear_column)
            || (type == ASTAlterCommand::DROP_INDEX && !clear_index)
            || (type == ASTAlterCommand::DROP_STATISTICS && !clear_statistics)
            || (type == ASTAlterCommand::DROP_PROJECTION && !clear_projection))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'partition' (IN PARTITION) is only valid for the CLEAR/MATERIALIZE forms, not a metadata DROP, during AST JSON deserialization");
    }
}


void ASTAlterCommand::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    ostr << "(";
    auto closing_bracket_guard = make_scope_guard(std::function<void()>([&ostr]() { ostr << ")"; }));

    if (type == ASTAlterCommand::ADD_COLUMN)
    {
        ostr << "ADD COLUMN " << (if_not_exists ? "IF NOT EXISTS " : "")
                     ;
        col_decl->format(ostr, settings, state, frame);

        if (first)
            ostr << " FIRST ";
        else if (column) /// AFTER
        {
            ostr << " AFTER ";
            column->format(ostr, settings, state, frame);
        }
    }
    else if (type == ASTAlterCommand::DROP_COLUMN)
    {
        ostr << (clear_column ? "CLEAR " : "DROP ") << "COLUMN "
                      << (if_exists ? "IF EXISTS " : "");
        column->format(ostr, settings, state, frame);
        if (partition)
        {
            ostr << " IN PARTITION ";
            partition->format(ostr, settings, state, frame);
        }
    }
    else if (type == ASTAlterCommand::MODIFY_COLUMN)
    {
        ostr << "MODIFY COLUMN " << (if_exists ? "IF EXISTS " : "")
                     ;
        col_decl->format(ostr, settings, state, frame);

        if (!remove_property.empty())
        {
            ostr << " REMOVE " << remove_property;
        }
        else if (settings_changes)
        {
            ostr << " MODIFY SETTING ";
            settings_changes->format(ostr, settings, state, frame);
        }
        else if (settings_resets)
        {
            ostr << " RESET SETTING ";
            settings_resets->format(ostr, settings, state, frame);
        }
        else if (add_enum_values)
        {
            ostr << " ADD ENUM VALUES (";
            ostr << " ";
            add_enum_values->format(ostr, settings, state, frame);
            ostr << " )";
            ostr << " ";
        }
        else
        {
            if (first)
                ostr << " FIRST ";
            else if (column) /// AFTER
            {
                ostr << " AFTER ";
                column->format(ostr, settings, state, frame);
            }
        }
    }
    else if (type == ASTAlterCommand::MATERIALIZE_COLUMN)
    {
        ostr << "MATERIALIZE COLUMN ";
        column->format(ostr, settings, state, frame);
        if (partition)
        {
            ostr << " IN PARTITION ";
            partition->format(ostr, settings, state, frame);
        }
    }
    else if (type == ASTAlterCommand::COMMENT_COLUMN)
    {
        ostr << "COMMENT COLUMN " << (if_exists ? "IF EXISTS " : "")
                     ;
        column->format(ostr, settings, state, frame);
        ostr << " ";
        comment->format(ostr, settings, state, frame);
    }
    else if (type == ASTAlterCommand::MODIFY_COMMENT || type == ASTAlterCommand::MODIFY_DATABASE_COMMENT)
    {
        ostr << "MODIFY COMMENT";
        ostr << " ";
        comment->format(ostr, settings, state, frame);
    }
    else if (type == ASTAlterCommand::MODIFY_ORDER_BY)
    {
        ostr << "MODIFY ORDER BY ";
        order_by->format(ostr, settings, state, frame);
    }
    else if (type == ASTAlterCommand::MODIFY_SAMPLE_BY)
    {
        ostr << "MODIFY SAMPLE BY ";
        sample_by->format(ostr, settings, state, frame);
    }
    else if (type == ASTAlterCommand::REMOVE_SAMPLE_BY)
    {
        ostr << "REMOVE SAMPLE BY";
    }
    else if (type == ASTAlterCommand::ADD_INDEX)
    {
        ostr << "ADD INDEX " << (if_not_exists ? "IF NOT EXISTS " : "")
                     ;
        index_decl->format(ostr, settings, state, frame);

        if (first)
            ostr << " FIRST ";
        else if (index) /// AFTER
        {
            ostr << " AFTER ";
            index->format(ostr, settings, state, frame);
        }
    }
    else if (type == ASTAlterCommand::ADD_LOOKUP_INDEX)
    {
        ostr << "ADD LOOKUP INDEX " << (if_not_exists ? "IF NOT EXISTS " : "")
                     ;
        index_decl->format(ostr, settings, state, frame);

        if (first)
            ostr << " FIRST ";
        else if (index) /// AFTER
        {
            ostr << " AFTER ";
            index->format(ostr, settings, state, frame);
        }
    }
    else if (type == ASTAlterCommand::DROP_INDEX)
    {
        ostr << (clear_index ? "CLEAR " : "DROP ") << "INDEX "
                      << (if_exists ? "IF EXISTS " : "");
        index->format(ostr, settings, state, frame);
        if (partition)
        {
            ostr << " IN PARTITION ";
            partition->format(ostr, settings, state, frame);
        }
    }
    else if (type == ASTAlterCommand::DROP_LOOKUP_INDEX)
    {
        ostr << "DROP LOOKUP INDEX " << (if_exists ? "IF EXISTS " : "");
        index->format(ostr, settings, state, frame);
    }
    else if (type == ASTAlterCommand::MATERIALIZE_INDEX)
    {
        ostr << "MATERIALIZE INDEX " << (if_exists ? "IF EXISTS " : "");
        index->format(ostr, settings, state, frame);
        if (partition)
        {
            ostr << " IN PARTITION ";
            partition->format(ostr, settings, state, frame);
        }
    }
    else if (type == ASTAlterCommand::ADD_STATISTICS)
    {
        ostr << "ADD STATISTICS " << (if_not_exists ? "IF NOT EXISTS " : "")
                     ;
        statistics_decl->format(ostr, settings, state, frame);
    }
    else if (type == ASTAlterCommand::MODIFY_STATISTICS)
    {
        ostr << "MODIFY STATISTICS "
                     ;
        statistics_decl->format(ostr, settings, state, frame);
    }
    else if (type == ASTAlterCommand::DROP_STATISTICS)
    {
        ostr << (clear_statistics ? "CLEAR " : "DROP ") << "STATISTICS "
                      << (if_exists ? "IF EXISTS " : "");

        if (statistics_decl)
            statistics_decl->format(ostr, settings, state, frame);
        else
            ostr << " ALL";

        if (partition)
        {
            ostr << " IN PARTITION ";
            partition->format(ostr, settings, state, frame);
        }
    }
    else if (type == ASTAlterCommand::MATERIALIZE_STATISTICS)
    {
        ostr << "MATERIALIZE STATISTICS ";
        if (statistics_decl)
        {
            /// Only the column-list form accepts `IF EXISTS`; on the `ALL` form the clause would
            /// reparse as a column named `ALL`.
            ostr << (if_exists ? "IF EXISTS " : "");
            statistics_decl->format(ostr, settings, state, frame);
            if (partition)
            {
                ostr << " IN PARTITION ";
                partition->format(ostr, settings, state, frame);
            }
        }
        else
            ostr << " ALL";
    }
    else if (type == ASTAlterCommand::UNLOCK_SNAPSHOT)
    {
        ostr << "UNLOCK SNAPSHOT ";
        ostr << quoteString(snapshot_name);
        if (snapshot_desc != nullptr)
        {
            ostr << " FROM ";
            snapshot_desc->format(ostr, settings, state, frame);
        }
    }
    else if (type == ASTAlterCommand::ADD_CONSTRAINT)
    {
        ostr << "ADD CONSTRAINT " << (if_not_exists ? "IF NOT EXISTS " : "")
                     ;
        constraint_decl->format(ostr, settings, state, frame);
    }
    else if (type == ASTAlterCommand::DROP_CONSTRAINT)
    {
        ostr << "DROP CONSTRAINT " << (if_exists ? "IF EXISTS " : "")
                     ;
        constraint->format(ostr, settings, state, frame);
    }
    else if (type == ASTAlterCommand::MODIFY_CONSTRAINT)
    {
        ostr << "MODIFY CONSTRAINT " << (if_exists ? "IF EXISTS " : "")
                     ;
        constraint_decl->format(ostr, settings, state, frame);
    }
    else if (type == ASTAlterCommand::ADD_PROJECTION)
    {
        ostr << "ADD PROJECTION " << (if_not_exists ? "IF NOT EXISTS " : "")
                     ;
        projection_decl->format(ostr, settings, state, frame);

        if (first)
            ostr << " FIRST ";
        else if (projection)
        {
            ostr << " AFTER ";
            projection->format(ostr, settings, state, frame);
        }
    }
    else if (type == ASTAlterCommand::MODIFY_PROJECTION)
    {
        ostr << "MODIFY PROJECTION " << (if_exists ? "IF EXISTS " : "");
        projection_decl->format(ostr, settings, state, frame);
    }
    else if (type == ASTAlterCommand::DROP_PROJECTION)
    {
        ostr << (clear_projection ? "CLEAR " : "DROP ") << "PROJECTION "
                      << (if_exists ? "IF EXISTS " : "");
        projection->format(ostr, settings, state, frame);
        if (partition)
        {
            ostr << " IN PARTITION ";
            partition->format(ostr, settings, state, frame);
        }
    }
    else if (type == ASTAlterCommand::MATERIALIZE_PROJECTION)
    {
        ostr << "MATERIALIZE PROJECTION " << (if_exists ? "IF EXISTS " : "");
        projection->format(ostr, settings, state, frame);
        if (partition)
        {
            ostr << " IN PARTITION ";
            partition->format(ostr, settings, state, frame);
        }
    }
    else if (type == ASTAlterCommand::DROP_PARTITION)
    {
        ostr << (detach ? "DETACH" : "DROP") << (part ? " PART " : " PARTITION ")
                     ;
        partition->format(ostr, settings, state, frame);
    }
    else if (type == ASTAlterCommand::DROP_DETACHED_PARTITION)
    {
        ostr << "DROP DETACHED" << (part ? " PART " : " PARTITION ");
        if (part_like)
            ostr << "LIKE ";
        partition->format(ostr, settings, state, frame);
    }
    else if (type == ASTAlterCommand::FORGET_PARTITION)
    {
        ostr << "FORGET PARTITION "
                     ;
        partition->format(ostr, settings, state, frame);
    }
    else if (type == ASTAlterCommand::ATTACH_PARTITION)
    {
        ostr << "ATTACH " << (part ? "PART " : "PARTITION ")
                     ;
        partition->format(ostr, settings, state, frame);
        /// `ATTACH PART '...' FROM '<path>'` stores the source path in `from` (the parser only sets it for
        /// the PART form). `PartitionCommand::parse` consumes it as `from_path`, so the path must be emitted
        /// for the JSON round trip; otherwise the formatted SQL would hide the source the command uses.
        if (part && !from.empty())
            ostr << " FROM " << DB::quote << from;
    }
    else if (type == ASTAlterCommand::MOVE_PARTITION)
    {
        ostr << "MOVE " << (part ? "PART " : "PARTITION ")
                     ;
        partition->format(ostr, settings, state, frame);
        ostr << " TO ";
        switch (move_destination_type)
        {
            case DataDestinationType::DISK:
                ostr << "DISK ";
                break;
            case DataDestinationType::VOLUME:
                ostr << "VOLUME ";
                break;
            case DataDestinationType::SHARD:
                ostr << "SHARD ";
                break;
            case DataDestinationType::TABLE:
                ostr << "TABLE ";
                if (!to_database.empty())
                {
                    ostr << backQuoteIfNeed(to_database)
                                  << ".";
                }
                ostr << backQuoteIfNeed(to_table)
                             ;
                return;
            default:
                break;
        }
        if (move_destination_type != DataDestinationType::TABLE)
        {
            ostr << quoteString(move_destination_name);
        }
    }
    else if (type == ASTAlterCommand::REPLACE_PARTITION)
    {
        ostr << (replace ? "REPLACE" : "ATTACH") << " PARTITION "
                     ;
        partition->format(ostr, settings, state, frame);
        ostr << " FROM ";
        if (!from_database.empty())
        {
            ostr << backQuoteIfNeed(from_database)
                          << ".";
        }
        ostr << backQuoteIfNeed(from_table);
    }
    else if (type == ASTAlterCommand::FETCH_PARTITION)
    {
        ostr << "FETCH " << (part ? "PART " : "PARTITION ")
                     ;
        partition->format(ostr, settings, state, frame);
        ostr << " FROM " << DB::quote << from;
    }
    else if (type == ASTAlterCommand::FREEZE_PARTITION)
    {
        ostr << "FREEZE PARTITION ";
        partition->format(ostr, settings, state, frame);

        if (!with_name.empty())
        {
            ostr << " " << "WITH NAME" << " "
                          << DB::quote << with_name;
        }
    }
    else if (type == ASTAlterCommand::FREEZE_ALL)
    {
        ostr << "FREEZE";

        if (!with_name.empty())
        {
            ostr << " " << "WITH NAME" << " "
                          << DB::quote << with_name;
        }
    }
    else if (type == ASTAlterCommand::UNFREEZE_PARTITION)
    {
        ostr << "UNFREEZE PARTITION ";
        partition->format(ostr, settings, state, frame);

        if (!with_name.empty())
        {
            ostr << " " << "WITH NAME" << " "
                          << DB::quote << with_name;
        }
    }
    else if (type == ASTAlterCommand::UNFREEZE_ALL)
    {
        ostr << "UNFREEZE";

        if (!with_name.empty())
        {
            ostr << " " << "WITH NAME" << " "
                          << DB::quote << with_name;
        }
    }
    else if (type == ASTAlterCommand::DELETE)
    {
        ostr << "DELETE";

        if (partitions)
        {
            ostr << " IN PARTITION ";
            /// The `ALTER` command list is formatted with a prepended whitespace; the flag must not leak
            /// into the partition list, or it would emit a second space after `IN PARTITION`.
            auto nested_frame = frame;
            nested_frame.expression_list_prepend_whitespace = false;
            partitions->format(ostr, settings, state, nested_frame);
        }
        else if (partition)
        {
            ostr << " IN PARTITION ";
            partition->format(ostr, settings, state, frame);
        }

        ostr << " WHERE ";
        predicate->format(ostr, settings, state, frame);
    }
    else if (type == ASTAlterCommand::UPDATE)
    {
        ostr << "UPDATE ";
        update_assignments->format(ostr, settings, state, frame);

        if (partitions)
        {
            ostr << " IN PARTITION ";
            /// See the `DELETE` branch above.
            auto nested_frame = frame;
            nested_frame.expression_list_prepend_whitespace = false;
            partitions->format(ostr, settings, state, nested_frame);
        }
        else if (partition)
        {
            ostr << " IN PARTITION ";
            partition->format(ostr, settings, state, frame);
        }

        ostr << " WHERE ";
        predicate->format(ostr, settings, state, frame);
    }
    else if (type == ASTAlterCommand::MODIFY_TTL)
    {
        ostr << "MODIFY TTL ";
        auto nested_frame = frame;
        nested_frame.expression_list_prepend_whitespace = false;
        nested_frame.modify_ttl_list = true;
        ttl->format(ostr, settings, state, nested_frame);
    }
    else if (type == ASTAlterCommand::REMOVE_TTL)
    {
        ostr << "REMOVE TTL";
    }
    else if (type == ASTAlterCommand::MATERIALIZE_TTL)
    {
        ostr << "MATERIALIZE TTL";
        if (partition)
        {
            ostr << " IN PARTITION ";
            partition->format(ostr, settings, state, frame);
        }
    }
    else if (type == ASTAlterCommand::REWRITE_PARTS)
    {
        ostr << "REWRITE PARTS";
        if (partition)
        {
            ostr << " IN PARTITION ";
            partition->format(ostr, settings, state, frame);
        }
    }
    else if (type == ASTAlterCommand::MODIFY_SETTING)
    {
        ostr << "MODIFY SETTING ";
        settings_changes->format(ostr, settings, state, frame);
        if (on_local_group)
            ostr << " ON LOCAL GROUP";
    }
    else if (type == ASTAlterCommand::RESET_SETTING)
    {
        ostr << "RESET SETTING ";
        settings_resets->format(ostr, settings, state, frame);
        if (on_local_group)
            ostr << " ON LOCAL GROUP";
    }
    else if (type == ASTAlterCommand::MODIFY_DATABASE_SETTING)
    {
        ostr << "MODIFY SETTING ";
        auto modified_frame{frame};
        modified_frame.create_engine_name = DataLake::DATABASE_ENGINE_NAME;
        settings_changes->format(ostr, settings, state, modified_frame);
    }
    else if (type == ASTAlterCommand::MODIFY_QUERY)
    {
        ostr << "MODIFY QUERY" << settings.nl_or_ws;

        /// When the ALTER query has trailing SETTINGS (inherited from ASTQueryWithOutput),
        /// we must wrap the MODIFY QUERY select in parentheses. Otherwise the trailing
        /// SETTINGS clause would be consumed by `ParserSelectQuery` as part of the
        /// last SELECT during re-parsing, instead of remaining on the ALTER query.
        /// Clear the flags to prevent inner nodes from adding redundant parentheses.
        if (frame.parent_has_trailing_settings)
        {
            ostr << "(";
            frame.parent_has_trailing_settings = false;
            select->format(ostr, settings, state, frame);
            ostr << ")";
        }
        else
        {
            select->format(ostr, settings, state, frame);
        }
    }
    else if (type == ASTAlterCommand::MODIFY_REFRESH)
    {
        ostr << "MODIFY" << settings.nl_or_ws
                     ;
        refresh->format(ostr, settings, state, frame);
    }
    else if (type == ASTAlterCommand::RENAME_COLUMN)
    {
        ostr << "RENAME COLUMN " << (if_exists ? "IF EXISTS " : "")
                     ;
        column->format(ostr, settings, state, frame);

        ostr << " TO ";
        rename_to->format(ostr, settings, state, frame);
    }
    else if (type == ASTAlterCommand::MODIFY_SQL_SECURITY)
    {
        ostr << "MODIFY ";
        sql_security->format(ostr, settings, state, frame);
    }
    else if (type == ASTAlterCommand::APPLY_DELETED_MASK)
    {
        ostr << "APPLY DELETED MASK";

        if (partition)
        {
            ostr << " IN PARTITION ";
            partition->format(ostr, settings, state, frame);
        }
    }
    else if (type == ASTAlterCommand::APPLY_PATCHES)
    {
        ostr << "APPLY PATCHES";

        if (partition)
        {
            ostr << " IN PARTITION ";
            partition->format(ostr, settings, state, frame);
        }
    }
    else if (type == ASTAlterCommand::EXECUTE_COMMAND)
    {
        /// The parser reads the command name as one identifier.
        ostr << "EXECUTE " << backQuoteIfNeed(execute_command_name) << "(";
        if (execute_args)
            execute_args->format(ostr, settings, state, frame);
        ostr << ")";
    }
    else
        throw Exception(ErrorCodes::UNEXPECTED_AST_STRUCTURE, "Unexpected type of ALTER");
}

void ASTAlterCommand::forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f)
{
    f(&col_decl, nullptr);
    f(&column, nullptr);
    f(&order_by, nullptr);
    f(&sample_by, nullptr);
    f(&index_decl, nullptr);
    f(&index, nullptr);
    f(&constraint_decl, nullptr);
    f(&constraint, nullptr);
    f(&projection_decl, nullptr);
    f(&projection, nullptr);
    f(&statistics_decl, nullptr);
    f(&partition, nullptr);
    f(&partitions, nullptr);
    f(&predicate, nullptr);
    f(&update_assignments, nullptr);
    f(&comment, nullptr);
    f(&ttl, nullptr);
    f(&settings_changes, nullptr);
    f(&settings_resets, nullptr);
    f(nullptr, &add_enum_values);
    f(&select, nullptr);
    f(&sql_security, nullptr);
    f(&rename_to, nullptr);
    f(&snapshot_desc, nullptr);
    f(&execute_args, nullptr);
    f(&refresh, nullptr);
}


bool ASTAlterQuery::isOneCommandTypeOnly(const ASTAlterCommand::Type & type) const
{
    if (command_list)
    {
        if (command_list->children.empty())
            return false;
        for (const auto & child : command_list->children)
        {
            const auto & command = child->as<const ASTAlterCommand &>();
            if (command.type != type)
                return false;
        }
        return true;
    }
    return false;
}

bool ASTAlterQuery::isSettingsAlter() const
{
    return isOneCommandTypeOnly(ASTAlterCommand::MODIFY_SETTING) || isOneCommandTypeOnly(ASTAlterCommand::RESET_SETTING);
}

bool ASTAlterQuery::isFreezeAlter() const
{
    return isOneCommandTypeOnly(ASTAlterCommand::FREEZE_PARTITION) || isOneCommandTypeOnly(ASTAlterCommand::FREEZE_ALL)
        || isOneCommandTypeOnly(ASTAlterCommand::UNFREEZE_PARTITION) || isOneCommandTypeOnly(ASTAlterCommand::UNFREEZE_ALL);
}

bool ASTAlterQuery::isUnlockSnapshot() const
{
    return isOneCommandTypeOnly(ASTAlterCommand::UNLOCK_SNAPSHOT);
}

bool ASTAlterQuery::isAttachAlter() const
{
    return isOneCommandTypeOnly(ASTAlterCommand::ATTACH_PARTITION);
}

bool ASTAlterQuery::isFetchAlter() const
{
    return isOneCommandTypeOnly(ASTAlterCommand::FETCH_PARTITION);
}

bool ASTAlterQuery::isDropPartitionAlter() const
{
    return isOneCommandTypeOnly(ASTAlterCommand::DROP_PARTITION) || isOneCommandTypeOnly(ASTAlterCommand::DROP_DETACHED_PARTITION);
}

bool ASTAlterQuery::isReplacePartitionAlter() const
{
    return isOneCommandTypeOnly(ASTAlterCommand::REPLACE_PARTITION);
}

bool ASTAlterQuery::isCommentAlter() const
{
    return isOneCommandTypeOnly(ASTAlterCommand::COMMENT_COLUMN) || isOneCommandTypeOnly(ASTAlterCommand::MODIFY_COMMENT);
}

namespace
{

/// True only for a pure comment-only `MODIFY COLUMN c COMMENT 'x'`, mirroring the
/// resolved `AlterCommand::isCommentAlter` (Storages/AlterCommands.cpp) so DDL
/// routing and the storage fast path agree. Placement (FIRST/AFTER), per-column
/// SETTINGS and STATISTICS are excluded: they alter the replicated /columns and
/// must take the full replicated path. COLLATE and PRIMARY KEY are excluded too:
/// they parse but are rejected by `AlterCommand::parse`, and the rejection must not
/// happen after the query has already been routed as a comment-only alter.
bool isCommentOnlyModifyColumn(const ASTAlterCommand & command)
{
    if (command.type != ASTAlterCommand::MODIFY_COLUMN)
        return false;

    const auto * col_decl = command.col_decl ? command.col_decl->as<ASTColumnDeclaration>() : nullptr;
    if (!col_decl)
        return false;

    return col_decl->getComment() != nullptr
        && col_decl->getType() == nullptr
        && col_decl->getCodec() == nullptr
        && col_decl->getDefaultExpression() == nullptr
        && col_decl->getTTL() == nullptr
        && col_decl->getSettings() == nullptr
        && col_decl->getStatisticsDesc() == nullptr
        && col_decl->getCollation() == nullptr
        && !col_decl->primary_key_specifier
        && command.settings_changes == nullptr
        && command.settings_resets == nullptr
        && command.column == nullptr
        && !command.first;
}

}

bool ASTAlterQuery::isSettingsOrCommentAlter() const
{
    if (!command_list || command_list->children.empty())
        return false;
    for (const auto & child : command_list->children)
    {
        const auto & command = child->as<const ASTAlterCommand &>();
        switch (command.type)
        {
            case ASTAlterCommand::MODIFY_SETTING:
            case ASTAlterCommand::RESET_SETTING:
            case ASTAlterCommand::COMMENT_COLUMN:
            case ASTAlterCommand::MODIFY_COMMENT:
                break;
            case ASTAlterCommand::MODIFY_COLUMN:
                if (!isCommentOnlyModifyColumn(command))
                    return false;
                break;
            default:
                return false;
        }
    }
    return true;
}

bool ASTAlterQuery::isMovePartitionToDiskOrVolumeAlter() const
{
    if (command_list)
    {
        if (command_list->children.empty())
            return false;
        for (const auto & child : command_list->children)
        {
            const auto & command = child->as<const ASTAlterCommand &>();
            if (command.type != ASTAlterCommand::MOVE_PARTITION ||
                (command.move_destination_type != DataDestinationType::DISK && command.move_destination_type != DataDestinationType::VOLUME))
                return false;
        }
        return true;
    }
    return false;
}


/** Get the text that identifies this element. */
String ASTAlterQuery::getID(char delim) const
{
    return "AlterQuery" + (delim + getDatabase()) + delim + getTable();
}

void ASTAlterQuery::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    /// `alter_object` and `cluster` select the DDL target and execution scope, but are not
    /// children. `no_ddl_lock` is an internal execution detail, never represented in SQL.
    hash_state.update(static_cast<UInt8>(alter_object));
    hash_state.update(cluster.size());
    hash_state.update(cluster);
    ASTQueryWithTableAndOutput::updateTreeHashImpl(hash_state, ignore_aliases);
}

ASTPtr ASTAlterQuery::clone() const
{
    auto res = make_intrusive<ASTAlterQuery>(*this);
    res->children.clear();

    if (command_list)
        res->set(res->command_list, command_list->clone());

    /// `ParserAlterQuery` adds the command list child first, then the database/table, and
    /// `ParserQueryWithOutput` appends the output options last; reproduce that order so the clone
    /// has the same tree hash.
    cloneTableOptions(*res);
    cloneOutputOptions(*res);

    return res;
}

void ASTAlterQuery::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "AlterQuery");

    w.writeString("database", getDatabase());
    w.writeString("table", getTable());

    /// Also serialize the database/table ASTPtr members so that parameterized targets
    /// such as `ALTER TABLE {tbl:Identifier} ...` are preserved (the string form above
    /// only captures plain identifiers).
    w.writeChild("database_ast", database);
    w.writeChild("table_ast", table);

    if (!cluster.empty())
        w.writeString("cluster", cluster);

    const char * obj_type = "UNKNOWN";
    if (alter_object == AlterObjectType::TABLE)
        obj_type = "TABLE";
    else if (alter_object == AlterObjectType::DATABASE)
        obj_type = "DATABASE";
    w.writeString("alter_object", std::string_view(obj_type));

    w.writeChild("command_list", command_list);
    writeOutputOptionsJSON(w);
}

void ASTAlterQuery::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);

    /// Prefer the full AST form of the database/table targets when present, so that
    /// parameterized targets such as `ALTER TABLE {tbl:Identifier} ...` are preserved.
    /// Fall back to the plain-identifier string form otherwise. These slots are parser-produced
    /// identifiers; `getDatabase`/`getTable` read them via `tryGetIdentifierNameInto`, so reject
    /// other node types here.
    if (auto database_ast = r.readIdentifierChild("database_ast"))
        set(database, database_ast);
    else
    {
        String db = r.getString("database");
        if (!db.empty())
            setDatabase(db);
    }

    if (auto table_ast = r.readIdentifierChild("table_ast"))
        set(table, table_ast);
    else
    {
        String tbl = r.getString("table");
        if (!tbl.empty())
            setTable(tbl);
    }

    cluster = r.getString("cluster");

    if (!r.has("alter_object"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'alter_object' field in `AlterQuery` during AST JSON deserialization");
    String obj_type = r.getString("alter_object");
    if (obj_type == "TABLE")
        alter_object = AlterObjectType::TABLE;
    else if (obj_type == "DATABASE")
        alter_object = AlterObjectType::DATABASE;
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown alter_object value: '{}'", obj_type);

    auto child = r.readChild("command_list");
    if (!child)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'command_list' field in `AlterQuery` during AST JSON deserialization");
    /// `formatQueryImpl` and `forEachPointerToChild` both cast `command_list` to `ASTExpressionList`,
    /// and later ALTER handling downcasts every element to `ASTAlterCommand`.
    if (!child->as<ASTExpressionList>())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'command_list' of `AlterQuery` must be an ExpressionList during AST JSON deserialization");
    for (const auto & command : child->children)
        if (!command || !command->as<ASTAlterCommand>())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'command_list' of `AlterQuery` must contain only alter commands during AST JSON deserialization");
    set(command_list, child);

    /// Validate the target against the parser invariants: `ALTER TABLE` always has a table
    /// target, while `ALTER DATABASE` has only a database target and never a table.
    if (alter_object == AlterObjectType::TABLE)
    {
        if (!table)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "`AlterQuery` with alter_object 'TABLE' must specify a target table during AST JSON deserialization");
    }
    else if (alter_object == AlterObjectType::DATABASE)
    {
        if (!database)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "`AlterQuery` with alter_object 'DATABASE' must specify a target database during AST JSON deserialization");
        if (table)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "`AlterQuery` with alter_object 'DATABASE' must not specify a target table during AST JSON deserialization");
    }

    readOutputOptionsJSON(r);
}

void ASTAlterQuery::formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    std::string indent_str = settings.one_line ? "" : std::string(4u * frame.indent, ' ');
    ostr << indent_str;

    switch (alter_object)
    {
        case AlterObjectType::TABLE:
            ostr << "ALTER TABLE ";
            break;
        case AlterObjectType::DATABASE:
            ostr << "ALTER DATABASE ";
            break;
        default:
            break;
    }

    if (table)
    {
        ostr << indent_str;
        if (database)
        {
            database->format(ostr, settings, state, frame);
            ostr << '.';
        }

        chassert(table);
        table->format(ostr, settings, state, frame);
    }
    else if (alter_object == AlterObjectType::DATABASE && database)
    {
        ostr << indent_str;
        database->format(ostr, settings, state, frame);
    }

    formatOnCluster(ostr, settings);

    FormatStateStacked frame_nested = frame;
    if (settings.one_line)
    {
        frame_nested.expression_list_prepend_whitespace = true;
        command_list->format(ostr, settings, state, frame_nested);
    }
    else
    {
        frame_nested.expression_list_always_start_on_new_line = true;
        command_list->as<ASTExpressionList &>().formatImplMultiline(ostr, settings, state, frame_nested);
    }
}

void ASTAlterQuery::forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f)
{
    for (const auto & child : command_list->children)
        child->as<ASTAlterCommand &>().forEachPointerToChild(f);
    f(reinterpret_cast<IAST **>(&command_list), nullptr);
}

}
