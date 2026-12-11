#include <Server/StatelessWorker/StatelessWorkersProviderRegistry.h>
#include <Server/StatelessWorker/StatelessWorkersProviderFactory.h>
#include <Interpreters/Context.h>
#include <Common/Exception.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <fmt/ranges.h>

#include <map>

namespace DB
{

namespace ErrorCodes
{
    extern const int NO_ELEMENTS_IN_CONFIG;
    extern const int LOGICAL_ERROR;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int SUPPORT_IS_DISABLED;
}

StatelessWorkersProviderRegistry::StatelessWorkersProviderRegistry()
    : log(getLogger("StatelessWorkersProviderRegistry"))
{
}

StatelessWorkersProviderRegistry::~StatelessWorkersProviderRegistry() = default;

namespace
{
    /// Exactly one worker source is required per cluster: zero cannot provide workers, and more than one
    /// is an ambiguous config that would silently pick a single source (wrong-pool risk).
    Strings getWorkerSources(const Poco::Util::AbstractConfiguration & config, const String & prefix)
    {
        return StatelessWorkersProviderFactory::instance().getWorkerSources(config, prefix);
    }

    /// A block without a worker source is not a cluster: neither its name nor its alias selects it.
    bool hasWorkerSource(const Poco::Util::AbstractConfiguration & config, const String & canonical_cluster_name)
    {
        return !getWorkerSources(config, StatelessWorkersProviderRegistry::clusterConfigPrefix(canonical_cluster_name)).empty();
    }

    String describeCluster(const String & canonical_cluster_name)
    {
        return canonical_cluster_name.empty() ? "the default cluster" : fmt::format("cluster '{}'", canonical_cluster_name);
    }

    /// A value that cannot be read (e.g. a circular `${...}` reference) counts as no alias.
    String tryReadAlias(const Poco::Util::AbstractConfiguration & config, const String & alias_key, const String & cluster_key, LoggerPtr log)
    {
        try
        {
            return config.getString(alias_key, "");
        }
        catch (const Poco::Exception & e)
        {
            if (log)
                LOG_ERROR(log, "Stateless worker alias of {} cannot be read ({}); ignoring it", describeCluster(cluster_key), e.displayText());
            return "";
        }
    }

    /// Maps each alias to its cluster's registry key (empty for the default cluster). An alias that
    /// several clusters share goes to the first of them, which is logged when `log` is given. The
    /// alias of a block without a worker source is skipped.
    std::map<String, String> buildClusterAliases(const Poco::Util::AbstractConfiguration & config, LoggerPtr log)
    {
        Strings cluster_names;
        config.keys("stateless_worker_client.clusters", cluster_names);

        std::map<String, String> aliases;
        auto add = [&](const String & alias, const String & cluster_key)
        {
            if (alias.empty() || !hasWorkerSource(config, cluster_key))
                return;

            auto [it, inserted] = aliases.emplace(alias, cluster_key);
            if (!inserted && log)
                LOG_WARNING(log, "Stateless worker alias '{}' is configured for {} and {}; it selects {}",
                    alias, describeCluster(it->second), describeCluster(cluster_key), describeCluster(it->second));
        };

        add(tryReadAlias(config, "stateless_worker_client.alias", "", log), "");
        for (const auto & name : cluster_names)
            add(tryReadAlias(config, "stateless_worker_client.clusters." + name + ".alias", name, log), name);

        return aliases;
    }
}

String StatelessWorkersProviderRegistry::clusterConfigPrefix(const String & canonical_cluster_name)
{
    if (canonical_cluster_name.empty())
        return "stateless_worker_client";
    return "stateless_worker_client.clusters." + canonical_cluster_name;
}

String StatelessWorkersProviderRegistry::canonicalizeClusterName(
    const Poco::Util::AbstractConfiguration & config, const String & worker_cluster)
{
    /// The default cluster is the flat `stateless_worker_client` block. It is selected by an empty
    /// value, or by the optional name it is given via `default_cluster_name`.
    const String default_cluster_name = config.getString("stateless_worker_client.default_cluster_name", "");

    /// The first match wins: the default cluster by its name, then a cluster under `clusters`, then an
    /// alias. A block without a worker source is skipped. An alias gives a registry key, not a name to
    /// resolve again.
    bool selects_default = worker_cluster.empty();
    String resolved_cluster = worker_cluster;
    if (!worker_cluster.empty())
    {
        if (worker_cluster == default_cluster_name && hasWorkerSource(config, ""))
        {
            selects_default = true;
        }
        else if (!hasWorkerSource(config, worker_cluster))
        {
            const auto aliases = buildClusterAliases(config, nullptr);
            if (auto it = aliases.find(worker_cluster); it != aliases.end())
            {
                resolved_cluster = it->second;
                selects_default = resolved_cluster.empty();
            }
        }
    }

    if (selects_default)
    {
        /// A default exists only when the flat block names a worker source; otherwise a query must
        /// name its cluster.
        const Strings sources = getWorkerSources(config, "stateless_worker_client");
        if (sources.empty())
        {
            Poco::Util::AbstractConfiguration::Keys names;
            config.keys("stateless_worker_client.clusters", names);
            for (auto & name : names)
            {
                const String alias = getClusterAlias(config, name);
                if (!alias.empty())
                    name = fmt::format("{} (alias {})", name, alias);
            }
            throw Exception(ErrorCodes::NO_ELEMENTS_IN_CONFIG,
                "No default stateless worker cluster is configured; set `distributed_plan_worker_cluster` to one of: {}",
                fmt::join(names, ", "));
        }
        if (sources.size() > 1)
            throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
                "The default stateless worker cluster configures multiple worker sources ({}); set exactly one",
                fmt::join(sources, ", "));
        return {};
    }

    /// A named cluster must exist under `clusters` and name a worker source of its own.
    const String prefix = "stateless_worker_client.clusters." + resolved_cluster;
    if (!config.has(prefix))
        throw Exception(ErrorCodes::NO_ELEMENTS_IN_CONFIG,
            "Stateless worker cluster '{}' is not configured", resolved_cluster);
    const Strings sources = getWorkerSources(config, prefix);
    if (sources.empty())
        throw Exception(ErrorCodes::NO_ELEMENTS_IN_CONFIG,
            "Stateless worker cluster '{}' configures no worker source",
            resolved_cluster);
    if (sources.size() > 1)
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
            "Stateless worker cluster '{}' configures multiple worker sources ({}); set exactly one",
            resolved_cluster, fmt::join(sources, ", "));
    return resolved_cluster;
}

StatelessWorkersProviderPtr StatelessWorkersProviderRegistry::getProvider(const String & cluster_name)
{
    auto global_context = Context::getGlobalContextInstance();
    if (!global_context)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No global context to resolve a stateless worker cluster");
    /// One configuration for the whole lookup, so the selection, the signature and the build agree.
    const auto & config = global_context->getConfigRef();
    if (!config.getBool("stateless_worker_client.enabled", false))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Stateless worker client is not enabled in configuration");
    /// The default cluster is cached under one key whether it was selected by an empty value or by name.
    const String canonical = canonicalizeClusterName(config, cluster_name);

    /// Sign before building, so a reload published in between can only cause a rebuild, never keep a
    /// stale provider under a newer signature. Signing reads only the configuration, so it runs outside
    /// the lock and concurrent queries do not serialize on it.
    String signature = computeConfigSignatureForCluster(config, canonical);

    std::lock_guard lock(mutex);
    if (auto it = providers.find(canonical); it != providers.end())
    {
        /// The server publishes a new configuration before it reloads the registry; a cached provider
        /// built from the previous one is replaced here, so a query started after the change never
        /// resolves to it. Queries already holding it drain on it.
        if (it->second.config_signature == signature)
            return it->second.provider;
        retireProvider(it->second.provider);
        providers.erase(it);
    }

    auto provider = buildProvider(config, canonical);
    providers.emplace(canonical, ProviderEntry{provider, std::move(signature)});
    return provider;
}

StatelessWorkersProviderPtr StatelessWorkersProviderRegistry::tryGetProvider(const String & cluster_name)
{
    auto global_context = Context::getGlobalContextInstance();
    if (!global_context)
        return nullptr;
    /// Introspection reports no provider for a selection it cannot resolve instead of throwing.
    String canonical;
    try
    {
        canonical = canonicalizeClusterName(global_context->getConfigRef(), cluster_name);
    }
    catch (const Exception &)
    {
        return nullptr;
    }

    std::lock_guard lock(mutex);
    if (auto it = providers.find(canonical); it != providers.end())
        return it->second.provider;
    return nullptr;
}

std::vector<StatelessWorkersProviderPtr> StatelessWorkersProviderRegistry::getBuiltProviders()
{
    std::lock_guard lock(mutex);
    std::vector<StatelessWorkersProviderPtr> result = lockRetiredProviders();
    result.reserve(result.size() + providers.size());
    for (const auto & [key, entry] : providers)
        result.push_back(entry.provider);
    return result;
}

String StatelessWorkersProviderRegistry::getClusterDisplayName(const Poco::Util::AbstractConfiguration & config, const String & cluster_name)
{
    if (!cluster_name.empty())
        return cluster_name;
    return config.getString("stateless_worker_client.default_cluster_name", "");
}

String StatelessWorkersProviderRegistry::getClusterLogName(const Poco::Util::AbstractConfiguration & config, const String & cluster_name)
{
    const String alias = getClusterAlias(config, cluster_name);
    return alias.empty() ? getClusterDisplayName(config, cluster_name) : alias;
}

String StatelessWorkersProviderRegistry::getClusterAlias(const Poco::Util::AbstractConfiguration & config, const String & cluster_name)
{
    for (const auto & [alias, key] : buildClusterAliases(config, nullptr))
    {
        if (key != cluster_name)
            continue;

        /// A name is resolved before an alias, so an alias equal to a name selects the cluster of that name.
        const bool is_name_of_default = alias == config.getString("stateless_worker_client.default_cluster_name", "") && hasWorkerSource(config, "");
        if (is_name_of_default || hasWorkerSource(config, alias))
            return "";

        return alias;
    }

    return "";
}

StatelessWorkersProviderPtr StatelessWorkersProviderRegistry::buildProvider(
    const Poco::Util::AbstractConfiguration & config, const String & cluster_name)
{
    const String config_prefix = clusterConfigPrefix(cluster_name);
    const Strings sources = getWorkerSources(config, config_prefix);
    if (sources.size() != 1)
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
            "Stateless worker cluster '{}' must configure exactly one worker source, got {}", cluster_name, sources.size());
    LOG_DEBUG(log, "Building stateless worker provider for cluster '{}' from `{}`", cluster_name, sources.front());
    auto provider = StatelessWorkersProviderFactory::instance().get(sources.front()).create(config, config_prefix);
    provider->setClusterName(cluster_name);
    return provider;
}

String StatelessWorkersProviderRegistry::computeConfigSignatureForCluster(const Poco::Util::AbstractConfiguration & config, const String & cluster_name)
{
    if (!config.getBool("stateless_worker_client.enabled", false))
        return {};

    String config_prefix = "stateless_worker_client";
    if (!cluster_name.empty())
    {
        config_prefix += ".clusters." + cluster_name;
        if (!config.has(config_prefix))
            return {};
    }

    /// Only a cluster with exactly one worker source can be rebuilt unchanged.
    const Strings sources = getWorkerSources(config, config_prefix);
    if (sources.size() != 1)
        return {};
    return sources.front() + "|" + StatelessWorkersProviderFactory::instance().get(sources.front()).config_signature(config, config_prefix);
}

void StatelessWorkersProviderRegistry::reloadConfig(const Poco::Util::AbstractConfiguration & config)
{
    /// A name or alias that several clusters carry selects the first of them. Queries still run, so
    /// the only notice of such a configuration is this log, written once per configuration.
    if (config.getBool("stateless_worker_client.enabled", false))
    {
        try
        {
            const String default_cluster_name = config.getString("stateless_worker_client.default_cluster_name", "");
            if (!default_cluster_name.empty() && config.has("stateless_worker_client.clusters." + default_cluster_name))
                LOG_WARNING(log,
                    "Stateless worker `default_cluster_name` '{}' also names a cluster under `clusters`; the name selects the default cluster",
                    default_cluster_name);

            buildClusterAliases(config, log);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot check the stateless worker cluster names and aliases");
        }
    }

    std::vector<StatelessWorkersProviderPtr> retired;
    {
        std::lock_guard lock(mutex);
        for (auto it = providers.begin(); it != providers.end();)
        {
            try
            {
                if (computeConfigSignatureForCluster(config, it->first) == it->second.config_signature)
                {
                    /// Unchanged: refresh in place (e.g. re-read a token file).
                    it->second.provider->reloadConfig(config, clusterConfigPrefix(it->first));
                    ++it;
                    continue;
                }
                /// Removed or reconfigured: queries holding the provider drain on it, and the cluster is
                /// rebuilt on its next use.
                LOG_INFO(log, "Retiring stateless worker provider for cluster '{}' after a configuration change", it->first);
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("Retiring stateless worker provider for cluster '{}': cannot apply its new configuration", it->first));
            }
            retireProvider(it->second.provider);
            it = providers.erase(it);
        }
        retired = lockRetiredProviders();
    }

    /// A draining query keeps renewing its leases, which needs a valid credential after a rotation. Runs
    /// outside the lock, because dropping the last reference to a provider here stops its thread.
    for (const auto & provider : retired)
    {
        try
        {
            provider->refreshSharedCredentials(config);
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format(
                "Cannot refresh the credentials of the retired stateless worker provider for cluster '{}'", provider->getClusterName()));
        }
    }
}

void StatelessWorkersProviderRegistry::retireProvider(const StatelessWorkersProviderPtr & provider)
{
    std::erase_if(retired_providers, [](const auto & retired) { return retired.expired(); });
    provider->markRetired();
    retired_providers.push_back(provider);
}

std::vector<StatelessWorkersProviderPtr> StatelessWorkersProviderRegistry::lockRetiredProviders()
{
    std::vector<StatelessWorkersProviderPtr> result;
    std::erase_if(retired_providers, [&](const auto & retired)
    {
        auto provider = retired.lock();
        if (!provider)
            return true;
        result.push_back(std::move(provider));
        return false;
    });
    return result;
}

void StatelessWorkersProviderRegistry::shutdown()
{
    std::lock_guard lock(mutex);
    for (auto & [name, entry] : providers)
        entry.provider->shutdown();
    providers.clear();
    for (const auto & provider : lockRetiredProviders())
        provider->shutdown();
    retired_providers.clear();
}

}
