#pragma once

#include <Dictionaries/IDictionarySource.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/SecretArgumentsSpec.h>
#include <Common/Documentation.h>
#include <Common/Logger_fwd.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <boost/noncopyable.hpp>

namespace Poco
{
namespace Util
{
    class AbstractConfiguration;
}
}

namespace DB
{

class Block;
struct DictionaryStructure;

/// creates IDictionarySource instance from config and DictionaryStructure
class DictionarySourceFactory : private boost::noncopyable
{
public:
    static DictionarySourceFactory & instance();

    /// 'default_database' - the database where dictionary itself was created.
    /// It is used as default_database for ClickHouse dictionary source when no explicit database was specified.
    /// Does not make sense for other sources.
    using Creator = std::function<DictionarySourcePtr(
        const String & name,
        const DictionaryStructure & dict_struct,
        const Poco::Util::AbstractConfiguration & config,
        const std::string & config_prefix,
        Block & sample_block,
        ContextPtr global_context,
        const std::string & default_database,
        bool check_config)>;

    DictionarySourceFactory();

    void registerSource(const std::string & source_type, Creator create_source, SecretArgumentsSpec secret_arguments, Documentation documentation = {});

    [[nodiscard]] std::vector<String> getAllRegisteredNames() const; // STYLE_CHECK_ALLOW_STD_CONTAINERS

    /// Returns the embedded documentation for a dictionary source (empty if none was registered).
    [[nodiscard]] Documentation getDocumentation(const std::string & source_type) const;

    /// The secret keys of every source, see `SecretArgumentsRegistry::maskDictionarySourceValue`.
    [[nodiscard]] const UnorderedMapWithMemoryTracking<std::string, SecretArgumentsSpec> & getSecretArgumentsSpecs() const { return source_secret_arguments; }

    /// Throws `UNKNOWN_ELEMENT_IN_CONFIG` if `source_type` is not registered.
    [[nodiscard]] const SecretArgumentsSpec & getSecretArgumentsSpec(const std::string & source_type) const;

    [[nodiscard]] DictionarySourcePtr create(
        const std::string & name,
        const Poco::Util::AbstractConfiguration & config,
        const std::string & config_prefix,
        const DictionaryStructure & dict_struct,
        ContextPtr global_context,
        const std::string & default_database,
        bool check_config) const;

    /// Checks that a specified source exists and available for the current user.
    void checkSourceAvailable(const std::string & source_type, const std::string & dictionary_name, const ContextPtr & context) const;

private:
    using SourceRegistry = UnorderedMapWithMemoryTracking<std::string, Creator>;
    SourceRegistry registered_sources;

    /// Embedded documentation, keyed by dictionary source type.
    UnorderedMapWithMemoryTracking<std::string, Documentation> source_documentations;

    UnorderedMapWithMemoryTracking<std::string, SecretArgumentsSpec> source_secret_arguments;

    LoggerPtr log;
};

}
