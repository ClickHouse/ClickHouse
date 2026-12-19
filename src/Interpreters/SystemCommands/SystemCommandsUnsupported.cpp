#include <Interpreters/SystemCommands/SystemCommandHelpers.h>

#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
}

/// The commands that the parser accepts but this server does not implement.
void registerSystemCommandsUnsupported(SystemCommandFactory & factory)
{
    using Type = ASTSystemQuery::Type;

    auto register_unknown = [&](Type type, SystemCommandFactory::AccessOnClusterFn access_on_cluster)
    {
        factory.registerCommand(type, std::move(access_on_cluster), [](const ASTSystemQuery &, SystemCommandContext &) -> BlockIO
        {
            throwUnknownSystemQueryType();
        });
    };

    register_unknown(Type::DROP_CATALOG_REPLICA, globalAccessOnCluster(AccessType::SYSTEM_DROP_REPLICA));
    register_unknown(Type::UNLOCK_SNAPSHOT, globalAccessOnCluster(AccessType::BACKUP));

    /// The parser cases of the Amber statements never read an `ON CLUSTER` clause, so those cluster spellings
    /// do not parse and reach no host.
    register_unknown(Type::DROP_AMBER_NODE, noAccessOnCluster());
    register_unknown(Type::ALLOCATE_AMBER_VOLUME, noAccessOnCluster());
    register_unknown(Type::CREATE_AMBER_VOLUME, noAccessOnCluster());
    register_unknown(Type::DROP_AMBER_VOLUME, noAccessOnCluster());

    for (const auto type : {Type::REPLICA_READY, Type::REPLICA_UNREADY})
    {
        factory.registerCommand(
            type,
            globalAccessOnCluster(AccessType::SYSTEM_REPLICA_READINESS),
            [](const ASTSystemQuery &, SystemCommandContext &) -> BlockIO
            {
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Not implemented");
            });
    }
}

}
