#pragma once

#include <Core/QualifiedTableName.h>
#include <Interpreters/Context_fwd.h>

#include <Poco/AutoPtr.h>

namespace Poco
{
namespace Util
{
class AbstractConfiguration;
}
}

namespace DB
{

class ASTCreateQuery;
class NamedCollection;
using DictionaryConfigurationPtr = Poco::AutoPtr<Poco::Util::AbstractConfiguration>;

/// Convert dictionary AST to Poco::AbstractConfiguration
/// This function is necessary because all loadable objects configuration are Poco::AbstractConfiguration
/// Can throw exception if query is ill-formed
DictionaryConfigurationPtr
getDictionaryConfigurationFromAST(const ASTCreateQuery & query, ContextPtr context, const std::string & database_ = "");

/// A dictionary with a composite key, or with a key that is not a number, needs a layout with a complex key.
/// If its layout has a simple key, `getDictionaryConfigurationFromAST` replaces the layout in the configuration
/// with its variant with a complex key, if there is one: `HASHED` -> `COMPLEX_KEY_HASHED`.
/// This function makes the same replacement in the definition of the dictionary,
/// so that the definition that is stored names the layout that the dictionary uses.
void convertDictionaryLayoutToComplexIfNeeded(ASTCreateQuery & query);

struct ClickHouseDictionarySourceInfo
{
    QualifiedTableName table_name;
    String query;
    bool is_local = false;
    /// The host did not resolve, so locality is unknown rather than remote.
    bool host_unresolved = false;
};

std::optional<ClickHouseDictionarySourceInfo>
getInfoIfClickHouseDictionarySource(DictionaryConfigurationPtr & config, ContextPtr global_context);

/// Whether the dictionary may read from this server, so its source would read as the user it names.
/// Unknown counts as local: an unresolved host, or one hidden in a named collection.
bool mayBeLocalClickHouseDictionarySource(const ASTCreateQuery & query, ContextPtr context, const std::string & database_ = "");

/// Whether the definition has the `ClickHouse` source and names no credentials (`user`, `password`) in it.
/// The queries that such a source runs on this server have no user to authenticate as, so the SQL security
/// of the dictionary says who runs them. A named collection can still bring credentials, and the source can
/// still be another server: see `getClickHouseDictionarySourceEndpoint`.
bool isClickHouseDictionarySourceWithoutCredentials(const ASTCreateQuery & query);

/// Where the `ClickHouse` source of a dictionary reads from and whether it authenticates, by its effective
/// configuration: the keys of the definition, or the keys of its named collection with the overrides of the definition.
struct ClickHouseDictionarySourceEndpoint
{
    String host;
    UInt16 port = 0;
    bool secure = false;
    /// The source is this server: its queries run inside the server, without a connection.
    bool is_local = false;
    /// `user` or `password` is specified, so the source authenticates this user.
    bool has_credentials = false;

    /// The SQL security of the dictionary applies: nobody authenticates, and the queries run on this server.
    [[nodiscard]] bool readsFromThisServerWithoutCredentials() const { return is_local && !has_credentials; }
};

/// `settings_config_prefix` is the `clickhouse` element of the source. `named_collection` is the resolved collection
/// of the source if it has one. Throws if the host cannot be resolved.
ClickHouseDictionarySourceEndpoint getClickHouseDictionarySourceEndpoint(
    const Poco::Util::AbstractConfiguration & config,
    const std::string & settings_config_prefix,
    const NamedCollection * named_collection,
    const ContextPtr & global_context);

/// The same for the definition of a dictionary with the `ClickHouse` source, as the source will see it when it is created.
ClickHouseDictionarySourceEndpoint
getClickHouseDictionarySourceEndpoint(const ASTCreateQuery & query, ContextPtr context, const std::string & database_);

/// The SQL security of a dictionary created by a query, as `getDictionaryConfigurationFromAST` writes it, relative
/// to the dictionary. It is outside of the `source` element, whose keys are the ones written in the definition.
inline constexpr auto dictionary_sql_security_type_key = "sql_security.type";
inline constexpr auto dictionary_sql_security_definer_key = "sql_security.definer";

}
