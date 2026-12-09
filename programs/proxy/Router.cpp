#include "config.h"

#if USE_SILK

#include <Router.h>

#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/ShellCommand.h>
#include <Common/logger_useful.h>

#include <base/scope_guard.h>

#include <silk/fibers/event.h>
#include <silk/fibers/fiber.h>

#include <fmt/format.h>

#include <chrono>
#include <csignal>
#include <iterator>
#include <unordered_set>

#include <sys/wait.h>


namespace DB::ErrorCodes
{
    extern const int CANNOT_WAITPID;
}

namespace DB::Proxy
{

namespace
{

/// The fields of `siginfo_t` are macros that expand to themselves through unions.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"

/// Whether `waitid` with `WNOHANG` found a child that has ended.
bool childEnded(const siginfo_t & info)
{
    return info.si_pid != 0;
}

/// Whether the ended child did not exit with code zero.
bool childFailed(const siginfo_t & info)
{
    return info.si_code != CLD_EXITED || info.si_status != 0;
}

#pragma clang diagnostic pop

String shellQuote(const String & value)
{
    String res = "'";
    for (char c : value)
    {
        if (c == '\'')
            res += "'\\''";
        else
            res += c;
    }
    res += "'";
    return res;
}

}

Router::Router(const ProxyConfiguration & config, bool passive_marking_down_)
    : hooks(config.hooks)
    , stickiness(config.stickiness)
    , passive_marking_down(passive_marking_down_)
    , failures_to_mark_down(config.health_check.failures_to_mark_down)
    , table(std::make_unique<ConfigRoutingTable>(config.rules))
    , max_dynamic_backends(config.max_dynamic_backends)
    , log(getLogger("ProxyRouter"))
{
    for (const auto & [name, pool_config] : config.pools)
        pools.emplace(name, std::make_shared<BackendPool>(pool_config, stickiness));
}

std::vector<BackendPoolPtr> Router::dynamicPoolsSnapshot() const
{
    std::vector<BackendPoolPtr> res;
    std::lock_guard lock(dynamic_mutex);
    res.reserve(dynamic_pools.size());
    for (const auto & [_, entry] : dynamic_pools)
        res.push_back(entry.pool);
    return res;
}

std::vector<BackendPtr> Router::reachableBackends(const ListenerConfig & listener) const
{
    std::vector<BackendPtr> res;
    std::unordered_set<Backend *> seen;
    const auto add = [&](const BackendPool & pool)
    {
        for (const auto & backend : pool.backends())
            if (seen.insert(backend.get()).second)
                res.push_back(backend);
    };

    if (!listener.default_pool.empty())
        add(*pools.at(listener.default_pool));
    for (const auto & name : table->poolNames(listener.protocol))
        add(*pools.at(name));

    std::lock_guard lock(dynamic_mutex);
    for (const auto & [_, entry] : dynamic_pools)
        if (entry.protocol == listener.protocol && entry.listener_port == listener.port)
            add(*entry.pool);
    return res;
}

bool Router::runHook(const String & command, const char * kind, const RouteAttributes & attributes)
{
    const String line = fmt::format("{} {} {} {} {} {}",
        command, kind, toString(attributes.protocol),
        shellQuote(attributes.host), shellQuote(attributes.user), shellQuote(attributes.database));

    LOG_INFO(log, "Running hook: {}", line);

    try
    {
        std::unique_ptr<ShellCommand> process;
        {
            /// Spawning a process is a blocking system call: leave the cooperative scheduler for it.
            silk::FiberScheduler::ThreadModeScope thread_mode;
            ShellCommand::Config config(line);
            /// Hooks do not consume their output. Let it inherit the proxy's standard streams
            /// instead of creating unread pipes that can block a verbose hook on write(2).
            config.pipe_stdin_only = true;
            /// A hook is run by `/bin/sh -c`, which may be waiting for other processes (`provision.py && true`):
            /// a timed out hook is killed with all of them, so it cannot act after it was reported as failed.
            config.new_process_group = true;
            /// Nor may it inherit the sockets of the connections (some, like those of libssh, are not close-on-exec):
            /// a long-lived process started by a hook would keep them open.
            config.close_inherited_descriptors = true;
            process = ShellCommand::execute(config);
        }

        /// The hook runs on a live connection path, so it must not hang it: poll for its exit without
        /// blocking the scheduler thread, and kill it after `timeout_ms`. A non-zero exit code throws.
        static constexpr UInt64 poll_period_ms = 50;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(hooks.timeout_ms);
        while (true)
        {
            /// Look at the exit of the shell without reaping it: while the leader is a zombie, the ID of its
            /// process group cannot be reused, so a failed hook can still be killed with all of its processes.
            siginfo_t info{};
            if (0 != ::waitid(P_PID, static_cast<id_t>(process->getPid()), &info, WEXITED | WNOHANG | WNOWAIT))
            {
                if (errno == EINTR)
                    continue;
                throw ErrnoException(ErrorCodes::CANNOT_WAITPID, "Cannot wait for the hook {}", kind);
            }
            if (childEnded(info))
            {
                /// A failed hook must not act after it was reported as failed, as a timed out one below.
                /// The processes that a successful hook leaves behind are its own business.
                if (childFailed(info))
                    ::kill(-process->getPid(), SIGKILL);
                /// Reaps the shell, and throws if it failed.
                process->wait();
                return true;
            }

            if (std::chrono::steady_clock::now() >= deadline)
            {
                LOG_WARNING(log, "Hook {} did not finish in {} ms; killing it", kind, hooks.timeout_ms);
                /// The process group of the hook: the shell is its leader, and it is not reaped yet,
                /// so the group ID cannot have been reused.
                ::kill(-process->getPid(), SIGKILL);
                /// Reap the killed child; its killed descendants are reaped by `init`.
                silk::FiberScheduler::ThreadModeScope thread_mode;
                process->tryWait();
                return false;
            }
            silk::FiberScheduler::sleep(poll_period_ms * 1'000'000);
        }
    }
    catch (...)
    {
        LOG_ERROR(log, "Hook {} failed: {}", kind, getCurrentExceptionMessage(/*with_stacktrace=*/ false));
        return false;
    }
}

void Router::runFirstSeenHook(const String & command, const char * kind, const String & target_identity, const String & value,
    std::map<SeenKey, SeenEntry> & seen, const RouteAttributes & attributes)
{
    if (command.empty() || value.empty())
        return;

    const SeenKey key{target_identity, value};
    std::shared_ptr<silk::FiberEvent> finished;

    /// The waits below are cooperative and happen with the mutex released: a fiber waiting for another
    /// hook must not occupy a thread (of the fixed pool of the scheduler), or hold the mutex that the
    /// hook's connection needs to report its completion.
    while (!finished)
    {
        std::shared_ptr<silk::FiberEvent> wait_for;
        bool wait_for_same_key = false;
        {
            std::lock_guard lock(first_seen_mutex);
            if (seen.size() >= max_seen_names && !seen.contains(key))
            {
                std::erase_if(seen, [](const auto & entry) { return entry.second.done; });
                /// Every entry is a hook in flight, so nothing can be evicted: wait for one of them to finish
                /// (each is bounded by `timeout_ms`) instead of growing the map beyond the limit.
                if (seen.size() >= max_seen_names)
                    wait_for = seen.begin()->second.finished;
            }

            if (!wait_for)
            {
                auto it = seen.find(key);
                if (it == seen.end())
                {
                    /// The entry is published complete, with its event: the other connections wait on it.
                    auto event = std::make_shared<silk::FiberEvent>();
                    seen.emplace(key, SeenEntry{.done = false, .finished = event});
                    finished = std::move(event);
                }
                else if (it->second.done)
                {
                    return;
                }
                else
                {
                    /// Another connection is running the hook right now: wait for it to finish (successfully,
                    /// or by removing the entry on failure, in which case a later connection retries it).
                    wait_for = it->second.finished;
                    wait_for_same_key = true;
                }
            }
        }

        if (wait_for)
        {
            wait_for->wait();
            if (wait_for_same_key)
                return;
        }
    }

    /// The entry is published, and other connections may wait for its event. Whatever happens to the hook,
    /// including an exception before it is started, the entry is completed or removed and the waiters are woken up:
    /// an unfinished entry left behind would suspend every later connection with this name forever.
    bool success = false;
    SCOPE_EXIT({
        {
            std::lock_guard lock(first_seen_mutex);
            /// An entry of a hook in flight is never evicted, so it is still there.
            if (auto it = seen.find(key); it != seen.end())
            {
                if (success)
                    it->second.done = true;
                else
                    seen.erase(it);
            }
        }
        finished->set();
    });

    success = runHook(command, kind, attributes);
}

BackendPoolPtr Router::poolForDynamicBackend(const BackendConfig & backend_config, const ListenerConfig & listener, String & identity)
{
    /// Dynamic pools may only be shared by configurations with identical behavior.
    /// Length-prefix strings so that delimiters in names, hosts, or credentials cannot alias.
    String key;
    const auto append = [&key](const auto & value)
    {
        const String text = fmt::format("{}", value);
        fmt::format_to(std::back_inserter(key), "{}:{}", text.size(), text);
    };

    append(backend_config.name);
    append(backend_config.host);
    append(backend_config.tcp_port);
    append(backend_config.http_port);
    append(backend_config.mysql_port);
    append(backend_config.postgresql_port);
    append(backend_config.ssh_port);
    append(backend_config.raw_port);
    append(backend_config.health_check_port);
    append(backend_config.secure);
    append(backend_config.weight);
    append(backend_config.monitor_user);
    append(backend_config.monitor_password);
    append(toString(listener.protocol));
    append(listener.port);
    append(backendPortFor(listener.protocol, backend_config, listener.port));
    identity = "dynamic:" + key;

    std::lock_guard lock(dynamic_mutex);
    auto it = dynamic_pools.find(key);
    if (it == dynamic_pools.end())
    {
        if (dynamic_pools.size() >= max_dynamic_backends)
        {
            /// Forget the idle dynamic backends: no connection uses them and no routing decision holds
            /// them (the map holds the only reference). They are re-created on demand.
            std::erase_if(dynamic_pools, [](const auto & entry)
            {
                const auto & pool = entry.second.pool;
                if (pool.use_count() != 1)
                    return false;
                for (const auto & backend : pool->backends())
                    if (backend->activeConnections() != 0)
                        return false;
                return true;
            });

            if (dynamic_pools.size() >= max_dynamic_backends)
            {
                LOG_WARNING(log, "Cannot create a dynamic backend {}: the limit of {} dynamic backends is reached",
                    backend_config.name, max_dynamic_backends);
                return nullptr;
            }
        }

        LOG_INFO(log, "Creating a dynamic backend {}", backend_config.name);
        auto pool = std::make_shared<BackendPool>(
            "dynamic:" + backend_config.name, std::make_shared<Backend>(backend_config), stickiness);
        it = dynamic_pools.emplace(key, DynamicPool{std::move(pool), listener.protocol, listener.port}).first;
    }
    return it->second.pool;
}

Router::Decision Router::resolvePool(const RouteAttributes & attributes, const ListenerConfig & listener)
{
    Decision decision;
    if (auto target = table->resolve(attributes))
    {
        /// Not routed to the listener's default pool: the session could authenticate as a user
        /// that the rule routes elsewhere.
        if (target->user_unknown)
        {
            decision.user_unknown = true;
            return decision;
        }
        decision.authorized_key_matched = target->authorized_key_matched;
        if (target->backend)
        {
            decision.pool = poolForDynamicBackend(*target->backend, listener, decision.target_identity);
            decision.dynamic_backends_exhausted = !decision.pool;
            return decision;
        }

        auto it = pools.find(target->pool_name);
        chassert(it != pools.end());    /// Pool names are validated when the configuration is loaded.
        decision.pool = it->second;
        decision.target_identity = "pool:" + target->pool_name;
        return decision;
    }

    if (!listener.default_pool.empty())
    {
        decision.pool = pools.at(listener.default_pool);
        decision.target_identity = "pool:" + listener.default_pool;
    }

    return decision;
}

Router::Decision Router::routeStatic(const RouteAttributes & attributes, const ListenerConfig & listener)
{
    Decision decision = resolvePool(attributes, listener);
    if (decision.pool)
        decision.backend = decision.pool->choose(attributes, listener);
    return decision;
}

bool Router::keyIsAcceptable(const RouteAttributes & attributes, const ListenerConfig & listener)
{
    if (auto target = table->resolve(attributes))
    {
        if (target->user_unknown || !target->authorized_key_matched)
            return false;
        /// Whether the dynamic backend can be created and is alive is checked once the key is proven.
        if (target->backend)
            return true;
        /// Not `choose`: it advances the load balancing state, so every probe would consume a slot.
        return pools.at(target->pool_name)->hasAliveBackends(listener);
    }
    /// The listener's default pool does not authorize anyone.
    return false;
}

Router::Decision Router::route(const RouteAttributes & attributes, const ListenerConfig & listener)
{
    Decision decision = resolvePool(attributes, listener);
    if (!decision.pool)
    {
        /// A notification only: the routing table is static, so the hook cannot make a route appear,
        /// and the connection is rejected regardless of its outcome. Not run when a rule matched,
        /// but the limit of dynamic backends prevented creating its backend.
        if (!decision.dynamic_backends_exhausted && !hooks.on_unknown.empty())
            runHook(hooks.on_unknown, "unknown", attributes);
        return decision;
    }

    const BackendPoolPtr & pool = decision.pool;
    BackendPtr backend = pool->choose(attributes, listener);
    if (!backend && !hooks.on_no_backends.empty() && runHook(hooks.on_no_backends, "no_backends", attributes))
    {
        /// The hook reported success: wait for the health checker to see the backends up.
        static constexpr UInt64 retry_period_ms = 250;
        for (UInt64 waited_ms = 0; waited_ms < hooks.timeout_ms; waited_ms += retry_period_ms)
        {
            backend = pool->choose(attributes, listener);
            if (backend)
                break;
            silk::FiberScheduler::sleep(retry_period_ms * 1'000'000);
        }
    }

    /// Provisioning hooks run only for a connection that is actually routed to a backend,
    /// so unroutable traffic with arbitrary names has no side effects.
    if (backend)
    {
        runFirstSeenHook(hooks.on_first_seen_user, "first_seen_user", decision.target_identity, attributes.user, seen_users, attributes);
        runFirstSeenHook(hooks.on_first_seen_database, "first_seen_database", decision.target_identity, attributes.database, seen_databases, attributes);
    }

    decision.backend = backend;
    return decision;
}

}

#endif
