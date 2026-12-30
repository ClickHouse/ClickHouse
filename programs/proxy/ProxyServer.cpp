#include <ProxyServer.h>

#if USE_SILK

#include <Relay.h>
#include <SocketIO.h>
#include <TLSSupport.h>

#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/ThreadPool.h>
#include <Common/logger_useful.h>

#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Util/AbstractConfiguration.h>

#include <silk/fibers/fiber.h>
#include <silk/fibers/future.h>
#include <silk/util/init.h>

#include <base/errnoToString.h>

#include <algorithm>
#include <memory>
#include <cerrno>
#include <sched.h>
#include <sys/socket.h>

#if USE_SSL
#include <Poco/Net/Context.h>
#endif


namespace DB
{
namespace ErrorCodes
{
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int SUPPORT_IS_DISABLED;
    extern const int SYSTEM_ERROR;
}
}

namespace DB::Proxy
{

namespace
{

/// Trivially copyable parameters for the accept-loop fiber (silk copies them into the fiber).
struct AcceptParams
{
    int listen_fd;
    const FrontendContext * ctx;
    std::atomic<bool> * stopped;
    ConnectionRegistry * connections;
};

void dispatch(FiberSocket & client, const FrontendContext & ctx)
{
    switch (ctx.listener.protocol)
    {
        case ListenerProtocol::HTTP: handleHTTP(client, ctx); break;
        case ListenerProtocol::Native: handleNative(client, ctx); break;
        case ListenerProtocol::MySQL: handleMySQL(client, ctx); break;
        case ListenerProtocol::PostgreSQL: handlePostgreSQL(client, ctx); break;
        case ListenerProtocol::TLS:
        case ListenerProtocol::Stream: handlePassthrough(client, ctx); break;
        case ListenerProtocol::SSH: break;    /// Handled before dispatch, on the raw fd.
    }
}

struct HandlerParams
{
    int fd;
    const FrontendContext * ctx;
};

int connectionFiber(HandlerParams * params) noexcept
{
    const FrontendContext & ctx = *params->ctx;
    try
    {
        if (ctx.listener.protocol == ListenerProtocol::SSH)
        {
            /// SSH is terminated with libssh, which owns the raw fd and drives its own I/O.
            handleSSH(params->fd, ctx);
            return 0;
        }

#if !USE_SSL
        if (ctx.listener.secure)
        {
            [[maybe_unused]] int err = ::close(params->fd);
            return 0;
        }
#endif

        /// Nothing is allocated before the descriptor is adopted: the adoption closes it if it fails.
#if USE_SSL
        FiberSocket client = ctx.listener.secure
            ? FiberSocket::adoptTLS(params->fd, ctx.server_tls_context)
            : FiberSocket::adopt(params->fd);
#else
        FiberSocket client = FiberSocket::adopt(params->fd);
#endif
        /// Bounds everything up to `runRelay`, including the TLS handshake of a secure listener.
        client.armHandshakeDeadline(ctx.config.handshake_timeout_ms);

        dispatch(client, ctx);
    }
    catch (...)
    {
        LOG_DEBUG(ctx.log, "Connection handler failed: {}", getCurrentExceptionMessage(/*with_stacktrace=*/ false));
    }
    return 0;
}

/// The future of a connection handler, which unregisters the connection once the handler's fiber completes.
struct HandlerFuture : silk::FiberFuture
{
    ConnectionRegistry * connections = nullptr;
    int fd = -1;
};

void onHandlerFinished(silk::FiberFuture * future) noexcept
{
    auto * handler = static_cast<HandlerFuture *>(future);
    handler->connections->remove(handler->fd);
    delete handler;
}

/// Spawn a connection handler. It is registered until its fiber completes, so that the server can end it and wait for it.
/// Called from the `noexcept` accept loop: a failure to admit the connection drops only this connection.
void spawnConnection(int fd, const FrontendContext * ctx, ConnectionRegistry * connections) noexcept
{
    std::unique_ptr<HandlerFuture> future;
    try
    {
        future = std::make_unique<HandlerFuture>();
        future->connections = connections;
        future->fd = fd;
        connections->add(fd);
    }
    catch (...)
    {
        [[maybe_unused]] int err = ::close(fd);
        LOG_WARNING(ctx->log, "Cannot admit a new connection; dropping it: {}", getCurrentExceptionMessage(/*with_stacktrace=*/ false));
        return;
    }

    int run_result = silk::FiberScheduler::run(connectionFiber, HandlerParams{fd, ctx}, future.get());
    if (run_result != 0)
    {
        LOG_WARNING(ctx->log, "Cannot allocate a fiber for a new connection; dropping it");
        connections->remove(fd);
        [[maybe_unused]] int err = ::close(fd);
        return;
    }

    /// From now on the future is owned by `onHandlerFinished`.
    auto * handler = future.release();
    if (!handler->subscribe(onHandlerFinished))
    {
        /// The handler already finished; clean up now. `subscribe` reads the state of the future with a relaxed load,
        /// so it does not synchronize with the scheduler thread that set the future, which may still be in `set`.
        /// `wait` reads it with an acquire load (and returns at once), so the future is deleted only after `set` is done
        /// with it. Without it, TSan reports a data race between the deletion and `FiberFuture::extractWaitingFiber`.
        [[maybe_unused]] int err = handler->wait();
        onHandlerFinished(handler);
    }
}

/// Errors that persist until some resource is released. Retrying them without a pause busy-spins a scheduler thread.
bool isResourceExhaustion(int err)
{
    return err == EMFILE || err == ENFILE || err == ENOMEM || err == ENOBUFS;
}

int acceptLoop(AcceptParams * params) noexcept
{
    /// Pause before retrying `accept` after a resource-exhaustion error, so the listener does not busy-spin.
    static constexpr UInt64 resource_backoff_ms = 100;

    while (!params->stopped->load(std::memory_order_relaxed))
    {
        uint64_t client_fd = 0;
        int r = silk::FiberScheduler::accept(params->listen_fd, nullptr, nullptr, SOCK_CLOEXEC, &client_fd);
        if (r != 0)
        {
            if (params->stopped->load(std::memory_order_relaxed))
                break;
            if (isResourceExhaustion(r))
            {
                LOG_WARNING(
                    params->ctx->log,
                    "Cannot accept a connection: {}. Pausing the listener for {} ms.",
                    errnoToString(r),
                    resource_backoff_ms);
                silk::FiberScheduler::sleep(resource_backoff_ms * 1'000'000);
                continue;
            }
            /// Transient error (e.g. the peer aborted before accept): keep listening.
            continue;
        }
        spawnConnection(static_cast<int>(client_fd), params->ctx, params->connections);
    }
    return 0;
}

}

void ConnectionRegistry::add(int fd)
{
    std::lock_guard lock(mutex);
    ++fds[fd];
    ++handlers;
}

void ConnectionRegistry::remove(int fd)
{
    std::lock_guard lock(mutex);
    if (auto it = fds.find(fd); it != fds.end())
    {
        --it->second;
        if (it->second == 0)
            fds.erase(it);
    }
    --handlers;
    /// Under the lock: once `waitAll` can observe zero handlers, the registry may be destroyed.
    if (handlers == 0)
        all_finished.notify_all();
}

void ConnectionRegistry::shutdownAll()
{
    std::lock_guard lock(mutex);
    /// A handler closes its client socket before its fiber completes, so the descriptor may have been reused
    /// in the meantime, but only by the proxy itself, while it is ending every connection anyway.
    for (const auto & [fd, _] : fds)
        ::shutdown(fd, SHUT_RDWR);
}

void ConnectionRegistry::waitAll()
{
    std::unique_lock lock(mutex);
    all_finished.wait(lock, [&] { return handlers == 0; });
}

/// Owns a running accept loop: the parameters copied into its fiber and the future it completes on.
struct ProxyServer::AcceptState
{
    AcceptParams params {};
    silk::FiberFuture future;
};

ProxyServer::ProxyServer(const Poco::Util::AbstractConfiguration & abstract_config, LoggerPtr log_)
    : config(ProxyConfiguration::load(abstract_config))
    , log(log_)
{
}

ProxyServer::~ProxyServer()
{
    stop();
}

bool ProxyServer::anySecureListener() const
{
    for (const auto & listener : config.listeners)
        if (listener.secure)
            return true;
    return false;
}

bool ProxyServer::anyBackendSecure() const
{
    for (const auto & [_, pool] : config.pools)
        for (const auto & backend : pool.backends)
            if (backend.secure)
                return true;
    /// Backends materialized from a `backend_template` are not part of any pool, but they need
    /// the client TLS context just the same, and it can only be created before the scheduler starts.
    for (const auto & rule : config.rules)
        if (rule.backend_template && rule.backend_template->secure)
            return true;
    return false;
}

void ProxyServer::resolveSSHMaxSessions()
{
    /// libssh drives blocking I/O, so an SSH session occupies a thread of the scheduler's blocking-work pool
    /// for its whole duration. The scheduler starts one such thread per CPU of the affinity mask of the thread
    /// that initializes it, which is this one; the scheduler threads themselves are pinned to one CPU each later,
    /// so this cannot be computed from a connection handler. At least one thread must stay available for
    /// the rest of the blocking work: resolving backend host names, running hooks, health probes.
    /// `cpu_set_t` holds only 1024 CPUs, and `sched_getaffinity` fails with EINVAL when the kernel mask is wider.
    /// 8192 is the largest `NR_CPUS` of the supported architectures.
    UInt64 mask[8192 / 64] = {};
    auto * cpus = reinterpret_cast<cpu_set_t *>(mask);
    if (0 != sched_getaffinity(0, sizeof(mask), cpus))
        throw ErrnoException(ErrorCodes::INVALID_CONFIG_PARAMETER, "Cannot get the CPU affinity of the proxy");
    const size_t blocking_threads = CPU_COUNT_S(sizeof(mask), cpus);

    if (blocking_threads < 2)
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
            "An SSH listener needs at least two CPUs: every SSH session occupies one of the threads for blocking work, "
            "of which the proxy has one per CPU ({} here), and at least one has to stay available for other work",
            blocking_threads);

    const size_t max_sessions = blocking_threads - 1;
    if (config.ssh.max_sessions == 0)
        config.ssh.max_sessions = std::max<size_t>(1, blocking_threads / 2);
    else if (config.ssh.max_sessions > max_sessions)
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
            "<proxy><ssh><max_sessions> is {}, but it can be at most {}: every SSH session occupies one of the threads "
            "for blocking work, of which the proxy has one per CPU ({} here), and at least one has to stay available "
            "for other work", config.ssh.max_sessions, max_sessions, blocking_threads);
}

void ProxyServer::bindAndListen()
{
    for (const auto & listener : config.listeners)
    {
        const String host = listener.host.empty() ? config.listen_host : listener.host;
        auto socket = std::make_unique<Poco::Net::ServerSocket>();
        /// `SO_REUSEPORT` is not set: with it, a second proxy (or any process of the same user) could bind
        /// the same port and silently take a share of the connections instead of failing to start.
        socket->bind(Poco::Net::SocketAddress(host, listener.port), /*reuseAddress=*/ true, /*reusePort=*/ false);
        socket->listen(config.listen_backlog);
        LOG_INFO(log, "Listening for {} on {}:{}{}",
            toString(listener.protocol), host, listener.port, listener.secure ? " (TLS)" : "");
        listen_sockets.push_back(std::move(socket));
    }
}

void ProxyServer::start(const Poco::Util::AbstractConfiguration & abstract_config)
{
    /// The ACME client of `clickhouse-server` depends on the server's `http_port`, its HTTP handler for
    /// `/.well-known/acme-challenge/` and ZooKeeper coordination, none of which the proxy has.
    /// Refuse the section instead of starting with certificate provisioning that cannot work.
    if (abstract_config.has("acme"))
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "ACME certificate provisioning is not supported by clickhouse-proxy; remove the 'acme' section "
            "and provide the certificates in the 'openSSL.server' section");

#if USE_SSL
    /// A `mysql` listener switches to TLS in-band when the proxy terminates the handshake,
    /// and offers it to the clients if a server certificate is configured.
    bool in_band_tls = false;
    for (const auto & listener : config.listeners)
        if (listener.protocol == ListenerProtocol::MySQL)
            in_band_tls = abstract_config.has("openSSL.server.certificateFile") || abstract_config.has("openSSL.server.privateKeyFile");
    if (anySecureListener() || in_band_tls)
        server_tls_context = makeServerTLSContext(abstract_config);
    if (anyBackendSecure())
        client_tls_context = makeClientTLSContext(abstract_config);
#else
    if (anySecureListener() || anyBackendSecure())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "TLS features require a build with SSL support");
#endif

    /// A broken SSH credential must fail startup, not every accepted connection.
    for (const auto & listener : config.listeners)
    {
        if (listener.protocol == ListenerProtocol::SSH)
        {
            validateSSHKeys(config);
            resolveSSHMaxSessions();
            break;
        }
    }

    /// Bind before starting the scheduler so a bind failure fails startup cleanly.
    bindAndListen();

    router = std::make_unique<Router>(config, config.health_check.enabled);
#if USE_SSL
    health = std::make_unique<HealthMonitor>(config, *router, client_tls_context);
#else
    health = std::make_unique<HealthMonitor>(config, *router);
#endif

    /// One shared, read-only handler context per listener.
    for (const auto & listener : config.listeners)
    {
#if USE_SSL
        auto ctx = std::make_unique<FrontendContext>(FrontendContext{
            .config = config,
            .listener = listener,
            .router = *router,
            .server_tls_context = server_tls_context,
            .client_tls_context = client_tls_context,
            .log = log,
        });
#else
        auto ctx = std::make_unique<FrontendContext>(FrontendContext{
            .config = config,
            .listener = listener,
            .router = *router,
            .log = log,
        });
#endif
        frontend_contexts.push_back(std::move(ctx));
    }

    /// Connection handlers parse queries on threads of the global pool (see `classifyWithQuery`). The pool is created
    /// on its first use, which is not synchronized: if the first uses come from handlers that run concurrently on
    /// several scheduler threads, they race on creating it. So it is created here, before any handler can run.
    GlobalThreadPool::instance();

    /// Start the fiber scheduler. OpenSSL handshakes run on fiber stacks and need extra room.
    silk::initialize();
    silk::FiberScheduler::Options options;
    options.fiberStackSize = config.fiber_stack_size;
    if (const int r = silk::FiberScheduler::initialize(&options))
        ErrnoException::throwWithErrno(ErrorCodes::SYSTEM_ERROR, r, "Cannot initialize the silk fiber scheduler");
    silk_initialized = true;

    health->start();

    /// A running accept loop holds the address of the future in its state, so the state has to be retained
    /// for `stop` to join the loop: make room for it before the fiber is started, not after.
    accept_states.reserve(listen_sockets.size());
    for (size_t i = 0; i < listen_sockets.size(); ++i)
    {
        auto state = std::make_unique<AcceptState>();
        state->params = AcceptParams{listen_sockets[i]->sockfd(), frontend_contexts[i].get(), &stopped, &connections};

        AcceptState * raw = state.get();
        if (silk::FiberScheduler::run(acceptLoop, AcceptParams(raw->params), &raw->future) != 0)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Cannot start the accept loop fiber");
        accept_states.push_back(std::move(state));
    }

    LOG_INFO(log, "Proxy started with {} listeners", listen_sockets.size());
}

void ProxyServer::stop()
{
    if (stopped.exchange(true))
        return;

    if (health)
        health->stop();

    /// Unblock the accept loops by shutting down and closing the listening sockets.
    for (auto & socket : listen_sockets)
    {
        try
        {
            ::shutdown(socket->sockfd(), SHUT_RDWR);
            socket->close();
        }
        catch (...)  // NOLINT(bugprone-empty-catch)
        {
            /// The socket may already be closed; that is Ok, we are shutting down anyway.
        }
    }

    /// Wait for the accept loops to observe the stop flag and finish.
    for (auto & state : accept_states)
        state->future.wait();

    LOG_INFO(log, "Proxy stopped accepting connections");

    /// End the connections in flight: shutting down their client sockets ends their handshakes and relays.
    /// The scheduler can only be destroyed with no fibers, so wait for their handlers to complete.
    /// The other waits of a handler (connecting to a backend, a hook, waiting for a backend) are bounded by timeouts.
    /// A relay is torn down as a whole, as its backend may keep its side open after the client socket ends.
    connections.shutdownAll();
    abortAllRelays();
    connections.waitAll();

    /// Join the health supervisor so no fiber remains scheduled, then stop the scheduler threads.
    /// Doing this before returning avoids a race between the still-running scheduler threads and
    /// process teardown.
    if (health)
        health->join();

    if (silk_initialized)
    {
        silk::FiberScheduler::destroy();
        silk::destroy();
        silk_initialized = false;
    }
}

}

#endif
