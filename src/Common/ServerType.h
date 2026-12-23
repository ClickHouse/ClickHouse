#pragma once

#include <base/types.h>
#include <set>

namespace DB
{

class ServerType
{
public:
    enum Type
    {
        TCP_WITH_PROXY,
        TCP_SECURE,
        TCP_SSH,
        TCP,
        HTTP,
        HTTPS,
        MYSQL,
        GRPC,
        ARROW_FLIGHT,
        POSTGRESQL,
        PROMETHEUS,
        CUSTOM,
        INTERSERVER_HTTP,
        INTERSERVER_HTTPS,
        QUERIES_ALL,
        QUERIES_DEFAULT,
        QUERIES_CUSTOM,
        CLOUD,
        ICEBERG_REST_CATALOG,
        /// Before `KAFKA`: the parser of `SYSTEM START LISTEN` takes the first type whose name matches.
        KAFKA_SECURE,
        KAFKA,
        END
    };

    /// Use ordered sets so iteration is deterministic across runs and across
    /// `format → parse → format` roundtrips (the debug-build sanity check in
    /// `executeQueryImpl` compares the second formatting against the first).
    using Types = std::set<Type>;
    using CustomNames = std::set<String>;

    ServerType() = default;

    explicit ServerType(
        Type type_,
        const std::string & custom_name_ = "",
        const Types & exclude_types_ = {},
        const CustomNames & exclude_custom_names_ = {})
        : type(type_),
          custom_name(custom_name_),
          exclude_types(exclude_types_),
          exclude_custom_names(exclude_custom_names_) {}

    static const char * serverTypeToString(Type type);

    /// Checks whether provided in the arguments type should be started or stopped based on current server type.
    [[nodiscard]] bool shouldStart(Type server_type, const std::string & server_custom_name = "") const;
    [[nodiscard]] bool shouldStop(const std::string & port_name) const;

    Type type{};
    std::string custom_name;

    Types exclude_types;
    CustomNames exclude_custom_names;
};

}
