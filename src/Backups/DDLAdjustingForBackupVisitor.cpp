#include <Backups/DDLAdjustingForBackupVisitor.h>
#include <Core/ServerSettings.h>
#include <Core/UUID.h>
#include <Databases/DatabaseReplicatedSettings.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTRefreshStrategy.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Storages/StorageReplicatedMergeTree.h>


namespace DB
{

namespace ServerSetting
{
    extern const ServerSettingsString default_replica_name;
    extern const ServerSettingsString default_replica_path;
}

namespace
{
    void visitStorageSystemTableEngine(ASTCreateQuery & create)
    {
        /// Precondition: storage.engine && storage.engine->name.starts_with("System"))

        /// If this is a definition of a system table we'll remove columns and comment because they're redundant for backups.
        create.reset(create.columns_list);
        create.reset(create.comment);
    }

    void visitStorageAliasTableEngine(ASTCreateQuery & create)
    {
        /// Precondition: engine_name == "Alias"

        /// An `Alias` has no schema of its own, it always resolves the columns of its target table.
        /// Servers before 26.10 inlined the resolved columns into the stored definition, newer ones don't.
        /// Remove them so that a definition written by an older server compares equal to a definition
        /// written by a newer one, and so that a new backup doesn't carry a schema which doesn't belong to it.
        create.reset(create.columns_list);
    }

    void visitStorageReplicatedTableEngine(ASTCreateQuery & create, const DDLAdjustingForBackupVisitor::Data & data)
    {
        /// Precondition: engine_name.starts_with("Replicated") && engine_name.ends_with("MergeTree")

        /// Before storing the metadata in a backup we have to find a zookeeper path in its definition and turn the table's UUID in there
        /// back into "{uuid}", and also we probably can remove the zookeeper path and replica name if they're default.
        /// So we're kind of reverting what we had done to the table's definition in registerStorageMergeTree.cpp before we created this table.
        const auto * engine_args_ast = typeid_cast<const ASTExpressionList *>(create.storage->engine->arguments.get());
        if (!engine_args_ast)
            return;

        if (engine_args_ast->children.size() < 2)
            return;

        const auto * zookeeper_path_ast = typeid_cast<const ASTLiteral *>(engine_args_ast->children[0].get());
        const auto * replica_name_ast = typeid_cast<const ASTLiteral *>(engine_args_ast->children[1].get());
        if (zookeeper_path_ast && (zookeeper_path_ast->value.getType() == Field::Types::String) &&
            replica_name_ast && (replica_name_ast->value.getType() == Field::Types::String))
        {
            auto & storage = create.mutableChild(create.storage);
            auto & engine = storage.mutableChild(storage.engine);
            auto & engine_args_list = engine.mutableChild(engine.arguments);
            auto & engine_args = engine_args_list.children;

            String & zookeeper_path_arg = engine_args_list.mutableChild(0).as<ASTLiteral &>().value.safeGet<String>();
            const String & replica_name_arg = engine_args[1]->as<const ASTLiteral &>().value.safeGet<String>();
            if (create.uuid != UUIDHelpers::Nil)
            {
                String table_uuid_str = toString(create.uuid);
                if (size_t uuid_pos = zookeeper_path_arg.find(table_uuid_str); uuid_pos != String::npos)
                    zookeeper_path_arg.replace(uuid_pos, table_uuid_str.size(), "{uuid}");
            }
            const auto & server_settings = data.global_context->getServerSettings();
            if ((zookeeper_path_arg == server_settings[ServerSetting::default_replica_path].value)
                && (replica_name_arg == server_settings[ServerSetting::default_replica_name].value)
                && ((engine_args.size() == 2) || !engine_args[2]->as<ASTLiteral>()))
            {
                engine_args.erase(engine_args.begin(), engine_args.begin() + 2);
                engine.setNoEmptyArgs(true);
            }
        }
    }

    void visitStorageReplicatedDatabaseEngine(ASTStorage & storage)
    {
        chassert(storage.engine->name == "Replicated");

        /// A definition written by an older server may hold `logs_to_keep` above `MAX_LOGS_TO_KEEP`, which `CREATE` now
        /// rejects. Store the clamped value, the one the database actually runs with, so that the definition in the
        /// backup is accepted back, and so that a definition from an older backup compares equal to the definition
        /// of the database restored from it.
        if (storage.settings)
            DatabaseReplicatedSettings::checkOrClampLogsToKeep(storage.mutableChild(storage.settings), /*clamp_on_overflow=*/ true);
    }

    void visitStorage(ASTCreateQuery & create, const DDLAdjustingForBackupVisitor::Data & data)
    {
        if (!create.storage->engine)
            return;

        const String & engine_name = create.storage->engine->name;
        if (engine_name.starts_with("System"))
            visitStorageSystemTableEngine(create);
        else if (engine_name == "Alias")
            visitStorageAliasTableEngine(create);
        else if (engine_name.starts_with("Replicated") && engine_name.ends_with("MergeTree"))
            visitStorageReplicatedTableEngine(create, data);
        else if (engine_name == "Replicated")
            visitStorageReplicatedDatabaseEngine(create.mutableChild(create.storage));
    }

    /// A backed-up definition names its references instead of pinning them: restoring mints fresh
    /// UUIDs and remaps only `ASTCreateQuery::uuid` and the view-target UUIDs.
    bool hasTableReferenceUUIDClauses(const IAST & ast)
    {
        if (const auto * identifier = ast.as<ASTTableIdentifier>(); identifier && (identifier->has_uuid || identifier->uuid != UUIDHelpers::Nil))
            return true;

        for (const auto & child : ast.children)
        {
            if (child && hasTableReferenceUUIDClauses(*child))
                return true;
        }
        return false;
    }

    /// Only the subtrees that contain such a clause are modified, so the rest of the tree stays shared.
    void dropTableReferenceUUIDClauses(IAST & ast)
    {
        if (auto * identifier = ast.as<ASTTableIdentifier>())
        {
            identifier->uuid = UUIDHelpers::Nil;
            identifier->has_uuid = false;
        }

        for (size_t i = 0; i < ast.children.size(); ++i)
        {
            if (ast.children[i] && hasTableReferenceUUIDClauses(*ast.children[i]))
                dropTableReferenceUUIDClauses(ast.mutableChild(i));
        }
    }

    void visitCreateQuery(ASTCreateQuery & create, const DDLAdjustingForBackupVisitor::Data & data)
    {
        if (create.select && hasTableReferenceUUIDClauses(*create.select))
            dropTableReferenceUUIDClauses(create.mutableChild(create.select));
        if (create.refresh_strategy && hasTableReferenceUUIDClauses(*create.refresh_strategy))
            dropTableReferenceUUIDClauses(create.mutableChild(create.refresh_strategy));

        if (create.storage)
            visitStorage(create, data);
    }
}


bool DDLAdjustingForBackupVisitor::needChildVisit(const ASTPtr &, const ASTPtr &)
{
    return false;
}

void DDLAdjustingForBackupVisitor::visit(ASTPtr ast, const Data & data)
{
    /// The query is adjusted in place: whoever runs the visitor owns the tree as a whole.
    if (auto * create = ast->assumeMutableRef().as<ASTCreateQuery>())
        visitCreateQuery(*create, data);
}

void adjustCreateQueryForBackup(IAST & ast, const ContextPtr & global_context)
{
    ASTPtr ast_ptr = ast.ptr();
    DDLAdjustingForBackupVisitor::Data data{ast_ptr, global_context};
    DDLAdjustingForBackupVisitor::Visitor{data}.visit(ast_ptr);
}

}
