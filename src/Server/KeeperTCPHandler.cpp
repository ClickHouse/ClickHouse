#include <Server/KeeperTCPHandler.h>
#include <Common/ErrnoException.h>
#include <Common/saturatedWaitDuration.h>

#if USE_NURAFT

#    include <mutex>
#    include <Coordination/CoordinationSettings.h>
#    include <Coordination/FourLetterCommand.h>
#    include <Core/Types.h>
#    include <IO/CompressionMethod.h>
#    include <IO/ReadBufferFromFileDescriptor.h>
#    include <IO/ReadBufferFromPocoSocket.h>
#    include <IO/WriteBufferFromPocoSocket.h>
#    include <IO/LimitReadBuffer.h>
#    include <base/defines.h>
#    include <Common/Hex.h>
#    include <Poco/Net/NetException.h>
#    include <Poco/Util/AbstractConfiguration.h>
#    include <Common/CurrentThread.h>
#    include <Common/NetException.h>
#    include <Common/PipeFDs.h>
#    include <Common/Stopwatch.h>
#    include <Common/VectorWithMemoryTracking.h>
#    include <Common/ZooKeeper/ZooKeeperCommon.h>
#    include <Common/ZooKeeper/ZooKeeperConstants.h>
#    include <Common/ZooKeeper/ZooKeeperIO.h>
#    include <Common/logger_useful.h>
#    include <Common/setThreadName.h>
#    include <Common/HistogramMetrics.h>
#    include <Common/OpenTelemetryTracingContext.h>
#    include <Coordination/KeeperCommon.h>
#    include <Common/ZooKeeper/KeeperSpans.h>
#    include <Server/KeeperTCPHandlerFraming.h>

#    include <Compression/CompressionFactory.h>

#    include <boost/algorithm/string/trim.hpp>

#    include <sys/socket.h>


#    ifdef POCO_HAVE_FD_EPOLL
#        include <sys/epoll.h>
#    endif
#    include <poll.h>

namespace ProfileEvents
{
    extern const Event KeeperTotalElapsedMicroseconds;
    extern const Event KeeperPacketsSent;
    extern const Event KeeperPacketsReceived;
    extern const Event KeeperHandlerBufferedRequests;
    extern const Event KeeperRequestTotal;
    extern const Event KeeperRequestTotalWithSubrequests;
    extern const Event KeeperLatency;
}

namespace DB
{

namespace CoordinationSetting
{
    extern const CoordinationSettingsUInt64 log_slow_connection_operation_threshold_ms;
    extern const CoordinationSettingsUInt64 log_slow_total_threshold_ms;
    extern const CoordinationSettingsUInt64 max_request_size;
    extern const CoordinationSettingsMilliseconds operation_timeout_ms;
    extern const CoordinationSettingsBool use_xid_64;
}

struct LastOp
{
public:
    String name{"NA"};
    int64_t last_cxid{-1};
    int64_t last_zxid{-1};
    int64_t last_response_time{0};
};

static const LastOp EMPTY_LAST_OP {"NA", -1, -1, 0};

namespace ErrorCodes
{
    extern const int SYSTEM_ERROR;
    extern const int LOGICAL_ERROR;
    extern const int UNEXPECTED_PACKET_FROM_CLIENT;
    extern const int TIMEOUT_EXCEEDED;
    extern const int BAD_ARGUMENTS;
    extern const int LIMIT_EXCEEDED;
    extern const int AUTHENTICATION_FAILED;
    extern const int SESSION_REFUSED;
}

struct PollResult
{
    bool has_requests{false};
    bool error{false};
};

struct SocketInterruptablePollWrapper
{
    int sockfd;
    PipeFDs pipe;
    ReadBufferFromFileDescriptor response_in;
    bool poll_socket = true;

#if defined(POCO_HAVE_FD_EPOLL)
    int epollfd;
    epoll_event socket_event{};
    epoll_event pipe_event{};
#endif

    using InterruptCallback = std::function<void()>;

    explicit SocketInterruptablePollWrapper(const Poco::Net::StreamSocket & poco_socket_)
        : sockfd(poco_socket_.impl()->sockfd())
        , response_in(pipe.fds_rw[0])
    {
        pipe.setNonBlockingReadWrite();

#if defined(POCO_HAVE_FD_EPOLL)
        epollfd = epoll_create(2);
        if (epollfd < 0)
            throw ErrnoException(ErrorCodes::SYSTEM_ERROR, "Cannot epoll_create");

        socket_event.events = EPOLLIN | EPOLLERR | EPOLLPRI;
        socket_event.data.fd = sockfd;
        if (epoll_ctl(epollfd, EPOLL_CTL_ADD, sockfd, &socket_event) < 0)
        {
            [[maybe_unused]] int err = ::close(epollfd);
            chassert(!err || errno == EINTR);

            throw ErrnoException(ErrorCodes::SYSTEM_ERROR, "Cannot insert socket into epoll queue");
        }
        pipe_event.events = EPOLLIN | EPOLLERR | EPOLLPRI;
        pipe_event.data.fd = pipe.fds_rw[0];
        if (epoll_ctl(epollfd, EPOLL_CTL_ADD, pipe.fds_rw[0], &pipe_event) < 0)
        {
            [[maybe_unused]] int err = ::close(epollfd);
            chassert(!err || errno == EINTR);

            throw ErrnoException(ErrorCodes::SYSTEM_ERROR, "Cannot insert socket into epoll queue");
        }
#endif
    }

    int getResponseFD() const
    {
        return pipe.fds_rw[1];
    }

    void stopPollingSocket()
    {
        /// The half-closed socket stays readable, so this is called again on every later wake.
        if (!poll_socket)
            return;
#if defined(POCO_HAVE_FD_EPOLL)
        if (epoll_ctl(epollfd, EPOLL_CTL_DEL, sockfd, nullptr) < 0)
            throw ErrnoException(ErrorCodes::SYSTEM_ERROR, "Cannot remove socket from epoll queue");
#endif
        poll_socket = false;
    }

    /// Poll of a legacy connection: the handler reads one request per wake-up.
    PollResult poll(Poco::Timespan remaining_time, ReadBuffer & in)
    {

        bool socket_ready = false;
        bool fd_ready = false;

        if (in.poll(0))
            socket_ready = true;

        if (response_in.available() != 0)
            fd_ready = true;

        int rc = 0;
        if (!fd_ready)
            rc = wait(remaining_time, socket_ready, fd_ready);

        return makeResult(socket_ready, fd_ready, rc);
    }

    /// Poll of a pipelined connection: the handler reads every whole buffered request in one wake-up.
    /// `request_ready` tells that the read buffers of the handler hold a whole request. `tls_has_decrypted_bytes` tells that
    /// OpenSSL holds decrypted bytes that `epoll` cannot see (`SSL_pending`); it is always false for a plain socket,
    /// where `epoll_wait` sees all the data that is not in our buffers yet.
    ///
    /// The socket is ready before the wait only when a whole request is buffered or TLS has decrypted bytes.
    /// A part of a request alone does not make it ready: the handler reads it only after `epoll_wait` reports new
    /// socket data, so a blocking read of the rest does not hold back the responses that are ready.
    PollResult pollPipelined(Poco::Timespan remaining_time, bool request_ready, bool tls_has_decrypted_bytes)
    {
        bool socket_ready = request_ready || tls_has_decrypted_bytes;
        bool fd_ready = response_in.available() != 0;

        /// When the socket or a response is ready, only collect what is ready now, without waiting.
        /// The wait is also done when a response is ready, so a steady stream of responses does not hide new requests.
        if (fd_ready || socket_ready)
            remaining_time = 0;

        int rc = wait(remaining_time, socket_ready, fd_ready);
        return makeResult(socket_ready, fd_ready, rc);
    }

    /// Poll of a connection that holds a request the dispatcher did not take yet: waits only on the response pipe, because
    /// the socket may have unread bytes, and the handler must not read the next request yet.
    PollResult pollResponses(Poco::Timespan remaining_time)
    {
        bool fd_ready = response_in.available() != 0;
        int rc = 0;
        if (!fd_ready)
        {
            pollfd poll_buf{.fd = pipe.fds_rw[0], .events = POLLIN, .revents = 0};
            do
            {
                rc = ::poll(&poll_buf, 1, static_cast<int>(remaining_time.totalMilliseconds()));
            }
            while (rc < 0 && errno == EINTR);

            fd_ready = rc >= 1 && (poll_buf.revents & POLLIN);
        }
        return makeResult(/* socket_ready = */ false, fd_ready, rc);
    }

private:
    /// Waits until the socket or the response pipe is ready, or until `remaining_time` passes.
    /// Returns the result of `epoll_wait` (or `poll`).
    int wait(Poco::Timespan remaining_time, bool & socket_ready, bool & fd_ready)
    {
        int rc = 0;
        {
#if defined(POCO_HAVE_FD_EPOLL)
            epoll_event evout[2];
            evout[0].data.fd = evout[1].data.fd = -1;
            do
            {
                Poco::Timestamp start;
                /// TODO: use epoll_pwait() for more precise timers
                rc = epoll_wait(epollfd, evout, 2, static_cast<int>(remaining_time.totalMilliseconds()));
                if (rc < 0 && errno == EINTR)
                {
                    Poco::Timestamp end;
                    Poco::Timespan waited = end - start;
                    if (waited < remaining_time)
                        remaining_time -= waited;
                    else
                        remaining_time = 0;
                }
            }
            while (rc < 0 && errno == EINTR);

            for (int i = 0; i < rc; ++i)
            {
                if (evout[i].data.fd == sockfd)
                    socket_ready = true;
                if (evout[i].data.fd == pipe.fds_rw[0])
                    fd_ready = true;
            }
#else
            pollfd poll_buf[2];
            poll_buf[0].fd = poll_socket ? sockfd : -1;
            poll_buf[0].events = POLLIN;
            poll_buf[1].fd = pipe.fds_rw[0];
            poll_buf[1].events = POLLIN;

            do
            {
                Poco::Timestamp start;
                rc = ::poll(poll_buf, 2, static_cast<int>(remaining_time.totalMilliseconds()));
                if (rc < 0 && errno == POCO_EINTR)
                {
                    Poco::Timestamp end;
                    Poco::Timespan waited = end - start;
                    if (waited < remaining_time)
                        remaining_time -= waited;
                    else
                        remaining_time = 0;
                }
            }
            while (rc < 0 && errno == POCO_EINTR);

            if (rc >= 1)
            {
                if (poll_buf[0].revents & POLLIN)
                    socket_ready = true;
                if (poll_buf[1].revents & POLLIN)
                    fd_ready = true;
            }
#endif
        }
        return rc;
    }

    PollResult makeResult(bool socket_ready, bool fd_ready, int rc)
    {
        PollResult result{};
        result.has_requests = socket_ready;
        if (fd_ready)
        {
            /// The bytes only wake the handler up: a write to a full pipe is dropped, so they do not count the responses.
            UInt8 dummy = 0;
            readIntBinary(dummy, response_in);
            response_in.ignore(response_in.available());
        }

        if (rc < 0)
            result.error = true;

        return result;
    }

public:
#if defined(POCO_HAVE_FD_EPOLL)
    ~SocketInterruptablePollWrapper()
    {
        [[maybe_unused]] int err = ::close(epollfd);
        chassert(!err || errno == EINTR);
    }
#endif
};

KeeperTCPHandler::KeeperTCPHandler(
    const Poco::Util::AbstractConfiguration & config_ref,
    std::shared_ptr<KeeperDispatcher> keeper_dispatcher_,
    Poco::Timespan receive_timeout_,
    Poco::Timespan send_timeout_,
    const Poco::Net::StreamSocket & socket_)
    : Poco::Net::TCPServerConnection(socket_)
    , log(getLogger("KeeperTCPHandler"))
    , keeper_dispatcher(keeper_dispatcher_)
    , keeper_context(keeper_dispatcher->getKeeperContext())
    /// Poco::Timespan counts microseconds, so the ms value is multiplied by 1000. Saturate that
    /// product: this value is the session TTL and is reported to the client, so its magnitude is
    /// preserved up to the full Poco::Timespan::TimeDiff (Int64) range rather than clamped to a
    /// wait bound. The wait itself is bounded inside KeeperDispatcher::getSessionID.
    , min_session_timeout(saturatedMicrosecondsFromMilliseconds(
          config_ref.getInt64("keeper_server.coordination_settings.min_session_timeout_ms", Coordination::DEFAULT_MIN_SESSION_TIMEOUT_MS)))
    , max_session_timeout(saturatedMicrosecondsFromMilliseconds(
          config_ref.getInt64("keeper_server.coordination_settings.session_timeout_ms", Coordination::DEFAULT_MAX_SESSION_TIMEOUT_MS)))
    , poll_wrapper(std::make_shared<SocketInterruptablePollWrapper>(socket_))
    , send_timeout(send_timeout_)
    , receive_timeout(receive_timeout_)
    , responses(std::make_unique<ThreadSafeResponseQueue>(std::numeric_limits<size_t>::max()))
    , last_op(std::make_unique<LastOp>(EMPTY_LAST_OP))
{
    KeeperTCPHandler::registerConnection(this);

    /// A handler accepted while the listener is stopping can register after the shutdown sweep.
    if (keeper_dispatcher->isTCPConnectionDrainStarted() || keeper_dispatcher->isShuttingDown())
    {
        try
        {
            socket().shutdown();
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to close late Keeper connection during TCP drain");
        }
    }
}

void KeeperTCPHandler::sendHandshake(HandshakeResult result, bool & use_compression)
{
    Coordination::write(Coordination::SERVER_HANDSHAKE_LENGTH, *out);
    if (result != HandshakeResult::Rejected)
    {
        if (expect_opentelemetry_tracing_context)
            Coordination::write(Coordination::ZOOKEEPER_PROTOCOL_VERSION_WITH_TRACING, *out);
        else if (use_xid_64)
            Coordination::write(Coordination::ZOOKEEPER_PROTOCOL_VERSION_WITH_XID_64, *out);
        else if (use_compression)
            Coordination::write(Coordination::ZOOKEEPER_PROTOCOL_VERSION_WITH_COMPRESSION, *out);
        else
            Coordination::write(Coordination::ZOOKEEPER_PROTOCOL_VERSION, *out);
    }
    else
    {
        /// Ignore connections if we are not leader, client will throw exception
        /// and reconnect to another replica faster. ClickHouse client provide
        /// clear message for such protocol version.
        Coordination::write(Coordination::KEEPER_PROTOCOL_VERSION_CONNECTION_REJECT, *out);
    }

    /// A zero timeout with a zero session id tells a ZooKeeper client that its session has expired.
    const bool expired = result == HandshakeResult::SessionExpired;
    Coordination::write(expired ? int32_t{0} : static_cast<int32_t>(session_timeout.totalMilliseconds()), *out);
    /// A rejected client has no session, and would send any non-zero id back as the session to continue.
    Coordination::write(result == HandshakeResult::Accepted ? session_id : int64_t{0}, *out);
    std::array<char, Coordination::PASSWORD_LENGTH> passwd{};
    Coordination::write(passwd, *out);
    out->next();
}

void KeeperTCPHandler::run()
{
    runImpl();
}

Poco::Timespan KeeperTCPHandler::receiveHandshake(int32_t handshake_length, bool & use_compression)
{
    int32_t protocol_version = 0;
    int64_t last_zxid_seen = 0;
    int32_t timeout_ms = 0;
    std::array<char, Coordination::PASSWORD_LENGTH> passwd {};

    if (!isHandShake(handshake_length))
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT, "Unexpected handshake length received: {}", toString(handshake_length));

    Coordination::read(protocol_version, *in);

    if (protocol_version > Coordination::ZOOKEEPER_PROTOCOL_VERSION
        && protocol_version < Coordination::ZOOKEEPER_PROTOCOL_VERSION_WITH_COMPRESSION)
    {
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT, "Unexpected protocol version: {}", toString(protocol_version));
    }

    if (protocol_version == Coordination::ZOOKEEPER_PROTOCOL_VERSION_WITH_COMPRESSION)
    {
        use_compression = true;
    }
    else if (protocol_version >= Coordination::ZOOKEEPER_PROTOCOL_VERSION_WITH_TRACING)
    {
        expect_opentelemetry_tracing_context = true;

        Coordination::read(use_xid_64, *in);
        if (use_xid_64)
        {
            close_xid = Coordination::CLOSE_XID_64;
        }
        if (use_xid_64 && !keeper_context->getCoordinationSettings()[CoordinationSetting::use_xid_64])
        {
            throw Exception(
                ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT,
                "keeper_server.coordination_settings.use_xid_64 is set to 'false' while client has it enabled");
        }

        Coordination::read(use_compression, *in);
    }
    else if (protocol_version >= Coordination::ZOOKEEPER_PROTOCOL_VERSION_WITH_XID_64)
    {
        if (!keeper_context->getCoordinationSettings()[CoordinationSetting::use_xid_64])
            throw Exception(
                ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT,
                "keeper_server.coordination_settings.use_xid_64 is set to 'false' while client has it enabled");
        close_xid = Coordination::CLOSE_XID_64;
        use_xid_64 = true;
        Coordination::read(use_compression, *in);
    }

    Coordination::read(last_zxid_seen, *in);
    const int64_t last_processed_zxid = keeper_dispatcher->getStateMachine().getLastProcessedZxid();
    if (last_zxid_seen > last_processed_zxid)
    {
        throw Exception(
            ErrorCodes::SESSION_REFUSED,
            "Refusing session as the client has seen zxid {} while our last processed zxid is {}. The client should try another server.",
            last_zxid_seen,
            last_processed_zxid
        );
    }

    Coordination::read(timeout_ms, *in);

    Coordination::read(previous_session_id, *in);
    Coordination::read(passwd, *in);


    auto auth_data = keeper_dispatcher->getAuthenticationData();
    if (auth_data)
    {
        String password{std::begin(passwd), std::end(passwd)};
        /// It was padded to Coordination::PASSWORD_LENGTH with '\0'
        boost::trim_right_if(password, [](char c) { return c == '\0'; });
        AuthenticationData client_auth_data(auth_data->getType());
        client_auth_data.setPassword(password, /* second_factor */ {}, /* validate */ true);
        if (client_auth_data != *auth_data)
            throw Exception(ErrorCodes::AUTHENTICATION_FAILED, "Wrong password specified, authentication failed");
    }

    int8_t readonly = 0;
    if (handshake_length == Coordination::CLIENT_HANDSHAKE_LENGTH_WITH_READONLY)
        Coordination::read(readonly, *in);

    return Poco::Timespan(static_cast<Poco::Timespan::TimeDiff>(timeout_ms) * 1000);
}


void KeeperTCPHandler::runImpl()
{
    DB::setThreadName(ThreadName::KEEPER_HANDLER);

    socket().setReceiveTimeout(receive_timeout);
    socket().setSendTimeout(send_timeout);
    socket().setNoDelay(true);

    in.emplace(socket());
    out.emplace(socket());
    compressed_in.reset();
    compressed_out.reset();

    if (keeper_dispatcher->isTCPConnectionDrainStarted() || keeper_dispatcher->isShuttingDown())
        return;

    bool use_compression = false;

    if (in->eof())
    {
        LOG_INFO(log, "Client has not sent any data. peer address = {} address = {}", socket().peerAddress().toString(), socket().address().toString());
        return;
    }

    int32_t header = 0;
    try
    {
        Coordination::read(header, *in);
    }
    catch (const Exception & e)
    {
        LOG_WARNING(log, "Error while read connection header {}", e.displayText());
        return;
    }

    /// All four letter word command code is larger than 2^24 or lower than 0.
    /// Hand shake package length must be lower than 2^24 and larger than 0.
    /// So collision never happens.
    int32_t four_letter_cmd = header;
    if (!isHandShake(four_letter_cmd))
    {
        connected.store(true, std::memory_order_relaxed);
        tryExecuteFourLetterWordCmd(four_letter_cmd, *in);
        return;
    }

    try
    {
        int32_t handshake_length = header;
        auto client_timeout = receiveHandshake(handshake_length, use_compression);

        if (client_timeout.totalMilliseconds() == 0)
            client_timeout = Poco::Timespan(Coordination::DEFAULT_SESSION_TIMEOUT_MS * Poco::Timespan::MILLISECONDS);
        session_timeout = std::max(client_timeout, min_session_timeout);
        session_timeout = std::min(session_timeout, max_session_timeout);
        if (session_timeout != client_timeout)
            LOG_INFO(
                log,
                "Client requested session timeout {} ms was adjusted to {} ms by keeper settings "
                "(min_session_timeout_ms={}, session_timeout_ms={}). "
                "If this is unintended, adjust keeper_server.coordination_settings on the server side",
                client_timeout.totalMilliseconds(),
                session_timeout.totalMilliseconds(),
                min_session_timeout.totalMilliseconds(),
                max_session_timeout.totalMilliseconds());
    }
    catch (const Exception & e) /// Typical for an incorrect username, password, or address.
    {
        LOG_WARNING(log, "Cannot receive handshake {}", e.displayText());
        return;
    }

    if (keeper_dispatcher->isTCPConnectionDrainStarted() || keeper_dispatcher->isShuttingDown())
        return;

    /// Keeper cannot restore sessions, and a new session in place of the old one would go unnoticed by the client.
    if (previous_session_id != 0)
    {
        LOG_INFO(log, "Client asked to continue session {}, which cannot be restored, replying that it has expired", previous_session_id);
        sendHandshake(HandshakeResult::SessionExpired, use_compression);
        return;
    }

    if (keeper_dispatcher->isServerActive())
    {
        try
        {
            LOG_INFO(log, "Requesting session ID for the new client");
            session_id = keeper_dispatcher->getSessionID(session_timeout.totalMilliseconds());
            LOG_INFO(log, "Received session ID {}", session_id);
        }
        catch (const Exception & e)
        {
            LOG_WARNING(log, "Cannot receive session id {}", e.displayText());
            sendHandshake(HandshakeResult::Rejected, use_compression);
            return;

        }

        if (keeper_dispatcher->isTCPConnectionDrainStarted() || keeper_dispatcher->isShuttingDown())
        {
            keeper_dispatcher->registerSession(
                session_id,
                [](const Coordination::ZooKeeperResponsePtr &, Coordination::ZooKeeperRequestPtr) { return false; });
            return;
        }

        sendHandshake(HandshakeResult::Accepted, use_compression);
    }
    else
    {
        LOG_WARNING(log, "Ignoring user request, because the server is not active yet");
        sendHandshake(HandshakeResult::Rejected, use_compression);
        return;
    }

    if (use_compression)
    {
        compressed_in.emplace(*in);
        compressed_out.emplace(*out, CompressionCodecFactory::instance().get("LZ4",{}));
    }

    auto response_callback = [my_responses = this->responses, my_poll_wrapper = this->poll_wrapper](
                                 const Coordination::ZooKeeperResponsePtr & response, Coordination::ZooKeeperRequestPtr request) -> bool
    {
        if (request)
            request->spans.maybeInitialize(KeeperSpan::SendResponse, request->tracing_context.get());

        if (!my_responses->push(RequestWithResponse{response, std::move(request)}))
        {
            if (!my_responses->isFinished())
                throw Exception(ErrorCodes::SYSTEM_ERROR, "Could not push response with xid {} and zxid {}", response->xid, response->zxid);
            return false;
        }

        UInt8 single_byte = 1;
        [[maybe_unused]] ssize_t result = write(my_poll_wrapper->getResponseFD(), &single_byte, sizeof(single_byte));

        return true; // will call onResponseDeallocated on dequeue
    };
    keeper_dispatcher->registerSession(session_id, response_callback);

    if (keeper_dispatcher->isTCPConnectionDrainStarted() || keeper_dispatcher->isShuttingDown())
        return;

    Stopwatch logging_stopwatch;
    auto operation_max_ms = keeper_context->getCoordinationSettings()[CoordinationSetting::log_slow_connection_operation_threshold_ms];
    auto log_long_operation = [&](const String & operation)
    {
        auto elapsed_ms = logging_stopwatch.elapsedMilliseconds();
        if (operation_max_ms < elapsed_ms)
            LOG_INFO(log, "{} for session {} took {} ms", operation, session_id, elapsed_ms);
        logging_stopwatch.restart();
    };

    session_stopwatch.start();
    connected.store(true, std::memory_order_release);
    bool close_received = false;

    SCOPE_EXIT({
        responses->finish();

        /// If the session is closed by shutdown, don't report it to keeper_dispatcher.
        /// It has separate logic to send Close requests for remaining sessions on shutdown.
        if (!closing_for_shutdown.load(std::memory_order_acquire)
            && !keeper_dispatcher->isTCPConnectionDrainStarted()
            && !keeper_dispatcher->isShuttingDown())
        {
            try
            {
                keeper_dispatcher->finishSession(session_id);
            }
            catch (...)
            {
                tryLogCurrentException("KeeperTCPHandler");
            }
        }

        RequestWithResponse request_with_response;
        while (responses->tryPop(request_with_response))
        {
            keeper_dispatcher->onResponseDeallocated(*request_with_response.response);
        }
    });

    /// Requests of the responses that are written to the buffers, but not yet flushed to the socket.
    VectorWithMemoryTracking<Coordination::ZooKeeperRequestPtr> unflushed_requests;
    bool has_unflushed_responses = false;

    /// Ends the `SendResponse` span (and observes `KeeperSendResponseTime`) of each unflushed request at most once.
    const auto finalize_unflushed_spans = [&](OpenTelemetry::SpanStatus status, const std::string & error_message)
    {
        SCOPE_EXIT({ unflushed_requests.clear(); });
        for (const auto & request : unflushed_requests)
        {
            request->spans.maybeFinalize(
                KeeperSpan::SendResponse,
                [&]
                {
                    return std::vector<OpenTelemetry::SpanAttribute>{
                        {"keeper.operation", Coordination::opNumToString(request->getOpNum())},
                        {"keeper.session_id", session_id},
                        {"keeper.xid", request->xid},
                    };
                },
                status,
                error_message);
        }
    };

    /// Requests that a pipelined connection reads in one wake-up, before it sends the responses that are ready.
    static constexpr size_t max_buffered_requests_per_wakeup = 64;

    /// Sends everything that was written in this wake-up with a single flush of the socket.
    const auto flush_responses = [&]
    {
        if (!has_unflushed_responses)
            return;

        flushWriteBuffer();
        has_unflushed_responses = false;
        finalize_unflushed_spans(OpenTelemetry::SpanStatus::OK, "");
        log_long_operation("Sending responses");
    };

    try
    {
        while (true)
        {
            using namespace std::chrono_literals;

            /// Do not wait while responses are left in the queue.
            const Poco::Timespan poll_timeout = responses->empty() ? session_timeout : Poco::Timespan();

            PollResult result;
            if (pending_request)
                result = poll_wrapper->pollResponses(Poco::Timespan(0, 1000));
            else if (!pipelined_requests)
                result = poll_wrapper->poll(poll_timeout, getReadBuffer());
            else if (close_received)
                /// The read loop stops at `Close`, so bytes that the client sent after it stay buffered and must not make the
                /// poll return at once. The end of the stream still does, as on a legacy connection, until the close response
                /// is sent.
                result = poll_wrapper->pollPipelined(poll_timeout, /* request_ready = */ false, /* tls_has_decrypted_bytes = */ false);
            else
                result = poll_wrapper->pollPipelined(
                    poll_timeout, isNextRequestReady(), socket().secure() && socket().impl()->available() > 0);

            if (keeper_dispatcher->isTCPConnectionDrainStarted() || keeper_dispatcher->isShuttingDown())
            {
                LOG_DEBUG(log, "Keeper TCP drain started, closing session #{}", session_id);
                break;
            }

            /// Restart the stopwatch after poll() returns so that the time spent
            /// waiting inside poll() (which can be up to session_timeout, e.g. 10s
            /// between heartbeats) is not attributed to the next operation.
            logging_stopwatch.restart();
            if (result.has_requests && !close_received && !pending_request)
            {
                if (getReadBuffer().eof())
                {
                    LOG_DEBUG(log, "Client closed connection, session id #{}", session_id);
                    break;
                }

                /// A legacy connection reads one request per wake-up. A pipelined connection also reads the requests
                /// that are already buffered whole, up to `max_buffered_requests_per_wakeup`, so the responses keep
                /// flowing when the client sends faster than the handler reads.
                size_t requests_read = 0;
                do
                {
                    auto [received_op, received_xid] = receiveRequest();
                    ++requests_read;
                    packageReceived();
                    log_long_operation("Receiving request");

                    if (received_op == Coordination::OpNum::Close)
                    {
                        LOG_DEBUG(log, "Received close event with xid {} for session id #{}", received_xid, session_id);
                        close_xid = received_xid;
                        close_received = true;
                    }
                    else if (received_op == Coordination::OpNum::Heartbeat)
                    {
                        LOG_TRACE(log, "Received heartbeat for session #{}", session_id);
                    }
                    else if (received_op == Coordination::OpNum::EnablePipelinedRequests)
                    {
                        /// The response goes into the write buffer directly, not through `responses`: the dispatcher did not
                        /// count it, so `onResponseDeallocated` must not be called for it. It is sent with the flush of this wake-up.
                        writeEnablePipelinedRequestsResponse(received_xid);
                        has_unflushed_responses = true;
                    }
                    else
                        operations[received_xid] = Poco::Timestamp();

                    /// Each request restarts session stopwatch
                    session_stopwatch.restart();
                }
                while (pipelined_requests && !close_received && !pending_request && requests_read < max_buffered_requests_per_wakeup
                       && isNextRequestReady());

                if (requests_read > 1)
                    ProfileEvents::increment(ProfileEvents::KeeperHandlerBufferedRequests, requests_read - 1);
            }
            else if (result.has_requests)
            {
                /// Drop post-`Close` requests so the next poll reaches EOF; buffers are drained first, so `eof` never blocks.
                if (getReadBuffer().available())
                    getReadBuffer().ignore(getReadBuffer().available());
                else if (in->available())
                    in->ignore(in->available());
                else if (in->eof())
                {
                    LOG_DEBUG(log, "Client closed connection after close request, session id #{}", session_id);
                    if (operations.empty())
                        break;
                    /// Requests sent before `Close` still get their responses, so wait for them without polling the socket.
                    poll_wrapper->stopPollingSocket();
                }
            }

            /// A response pushed after this point signals the pipe or finds it full, so the next poll returns for it.
            /// The batch is bounded, so requests and heartbeats are read while a long queue is being sent.
            ///
            /// The responses are written to the buffers one by one, but the socket is flushed once for all of them.
            size_t responses_count = std::min<size_t>(responses->size(), 10000);
            while (responses_count != 0)
            {
                RequestWithResponse request_with_response;

                if (!responses->tryPop(request_with_response))
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "We must have ready response, but queue is empty. It's a bug.");

                /// (Not quite deallocated yet, but close enough for our purposes.)
                keeper_dispatcher->onResponseDeallocated(*request_with_response.response);

                auto & response = request_with_response.response;
                auto & request = request_with_response.request;

                log_long_operation("Waiting for response to be ready");

                if (response->xid == close_xid)
                {
                    LOG_DEBUG(log, "Session #{} successfully closed", session_id);
                    /// The write buffers are canceled in the destructor, so the responses of this wake-up must be sent now.
                    flush_responses();
                    return;
                }

                updateStats(response, request_with_response.request);
                packageSent();

                /// The span ends when the socket is flushed, or with an error if writing or flushing throws.
                if (request)
                    unflushed_requests.push_back(std::move(request));

                response->write(getWriteBuffer(), use_xid_64);
                endCompressedBlock();
                has_unflushed_responses = true;

                log_long_operation("Writing response");
                if (response->error == Coordination::Error::ZSESSIONEXPIRED)
                {
                    LOG_DEBUG(log, "Session #{} expired because server shutting down or quorum is not alive", session_id);
                    flush_responses();
                    return;
                }

                responses_count--;
            }

            flush_responses();

            if (pending_request)
                putRequest(pending_request, /* is_retry = */ true);

            if (result.error)
                throw Exception(ErrorCodes::SYSTEM_ERROR, "Exception happened while reading from socket");

            if (session_stopwatch.elapsedMicroseconds() > static_cast<UInt64>(session_timeout.totalMicroseconds()))
            {
                LOG_DEBUG(log, "Session #{} expired", session_id);
                break;
            }
        }
        finalizeWriteBuffer();
    }
    catch (const Exception & ex)
    {
        const auto message = getExceptionMessage(ex, true);
        finalize_unflushed_spans(OpenTelemetry::SpanStatus::ERROR, message);
        log_long_operation("Unknown operation");
        LOG_TRACE(log, "Has {} responses in the queue", responses->size());
        LOG_INFO(log, "Got exception processing session #{}: {}", session_id, message);
        cancelWriteBuffer();
    }
    catch (...)
    {
        finalize_unflushed_spans(OpenTelemetry::SpanStatus::ERROR, getCurrentExceptionMessage(true));
        throw;
    }
}

bool KeeperTCPHandler::isHandShake(int32_t handshake_length)
{
    return handshake_length == Coordination::CLIENT_HANDSHAKE_LENGTH
    || handshake_length == Coordination::CLIENT_HANDSHAKE_LENGTH_WITH_READONLY;
}

bool KeeperTCPHandler::tryExecuteFourLetterWordCmd(int32_t command, ReadBuffer & in_)
{
    if (!FourLetterCommandFactory::instance().isKnown(command))
    {
        LOG_WARNING(log, "invalid four letter command {}", IFourLetterCommand::toName(command));
        return false;
    }
    if (!FourLetterCommandFactory::instance().isEnabled(command))
    {
        LOG_WARNING(log, "Not enabled four letter command {}", IFourLetterCommand::toName(command));
        return false;
    }

    std::optional<std::string> maybe_argument;
    if (FourLetterCommandFactory::instance().supportArguments(command))
    {
        String argument;
        Coordination::read(argument, in_);
        maybe_argument = argument;
    }

    auto command_ptr = FourLetterCommandFactory::instance().get(command);
    LOG_DEBUG(log, "Receive four letter command {}", command_ptr->name());

    try
    {
        String res;
        if (!keeper_dispatcher->tryBeginFourLetterCommand())
            return false;

        {
            SCOPE_EXIT({ keeper_dispatcher->finishFourLetterCommand(); });

            res = maybe_argument ? command_ptr->runWithArgument(*maybe_argument) : command_ptr->run();
        }
        out->write(res.data(), res.size());
        out->next();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Error when executing four letter command " + command_ptr->name());
    }

    return true;
}

WriteBuffer & KeeperTCPHandler::getWriteBuffer()
{
    if (compressed_out)
        return *compressed_out;
    return *out;
}

void KeeperTCPHandler::endCompressedBlock()
{
    if (compressed_out)
        compressed_out->next();
}

void KeeperTCPHandler::flushWriteBuffer()
{
    endCompressedBlock();
    out->next();
}

void KeeperTCPHandler::finalizeWriteBuffer()
{
    if (compressed_out)
        compressed_out->finalize();
    out->finalize();
}

void KeeperTCPHandler::cancelWriteBuffer() noexcept
{
    if (compressed_out)
        compressed_out->cancel();
    if (out)
        out->cancel();
}

bool KeeperTCPHandler::isNextRequestReady()
{
    /// The bytes from the socket that are not read yet: compressed blocks in a compressed session, else the requests.
    const std::string_view raw{in->position(), in->available()};

    if (!compressed_in)
        return KeeperTCPFraming::isRequestReady(raw, expect_opentelemetry_tracing_context);

    /// The decompressed bytes of the current block that are not read yet.
    const std::string_view decompressed{compressed_in->position(), compressed_in->available()};
    if (KeeperTCPFraming::isRequestReady(decompressed, expect_opentelemetry_tracing_context))
        return true;

    /// The decompressed bytes hold no part of the next request, or only a part of it, and the rest is in the next
    /// compressed block. If that block is already buffered whole, the request is read now (see the comment of
    /// `isCompressedBlockReady`). Otherwise it is not ready: the poll waits until `epoll_wait` reports more bytes
    /// from the socket.
    return KeeperTCPFraming::isCompressedBlockReady(raw);
}

ReadBuffer & KeeperTCPHandler::getReadBuffer()
{
    if (compressed_in)
        return *compressed_in;
    return *in;
}

std::pair<Coordination::OpNum, Coordination::XID> KeeperTCPHandler::receiveRequest()
{
    const UInt64 receive_start_time = ZooKeeperOpentelemetrySpans::now();

    const size_t max_request_size = static_cast<size_t>(keeper_context->getCoordinationSettings()[CoordinationSetting::max_request_size]);

    std::optional<LimitReadBuffer> limited_buffer_holder;
    /// Wrap regular read buffer with LimitReadBuffer to apply max_request_size
    /// (this should be done on per-request basis)
    auto get_read_buffer_with_limit = [&]() -> ReadBuffer &
    {
        if (max_request_size == 0)
            return getReadBuffer();
        limited_buffer_holder.emplace(getReadBuffer(), LimitReadBuffer::Settings{.read_no_more = max_request_size, .expect_eof = false, .excetion_hint = "too long packet."});
        return *limited_buffer_holder;
    };
    auto & read_buffer = get_read_buffer_with_limit();
    int32_t length = 0;
    Coordination::read(length, read_buffer);
    if (length < 0 || (max_request_size > 0 && static_cast<uint32_t>(length) > max_request_size))
        throw Exception(ErrorCodes::LIMIT_EXCEEDED, "Request size {} is too big request (limit: {})", length, max_request_size);

    /// In a compressed session `count` counts the decompressed bytes, which is what `length` counts.
    const size_t request_start = read_buffer.count();

    int64_t xid = 0;
    if (use_xid_64)
        Coordination::read(xid, read_buffer);
    else
    {
        int32_t read_xid = 0;
        Coordination::read(read_xid, read_buffer);
        xid = read_xid;
    }

    Coordination::OpNum opnum = {};
    Coordination::read(opnum, read_buffer);

    Coordination::ZooKeeperRequestPtr request = Coordination::ZooKeeperRequestFactory::instance().get(opnum);
    request->xid = xid;

    auto request_validator = [&](const Coordination::ZooKeeperRequest & current_request)
    {
        if (!keeper_context->isOperationSupported(current_request.getOpNum()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported operation: {}, Path: '{}'", current_request.getOpNum(), current_request.getPath());
    };

    if (auto * multi_request = dynamic_cast<Coordination::ZooKeeperMultiRequest *>(request.get()))
    {
        multi_request->readImpl(read_buffer, request_validator);
    }
    else
    {
        request->readImpl(read_buffer);
        request_validator(*request);
    }

    /// On a pipelined connection the length decides when a buffered request is read (`isNextRequestReady`), so a wrong
    /// length must fail and not stall the request. The length does not cover the tracing context that follows.
    if (pipelined_requests)
    {
        const size_t request_bytes = read_buffer.count() - request_start;
        if (request_bytes != static_cast<size_t>(length))
            throw Exception(
                ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT,
                "Request length {} does not match the {} bytes of the request {} with xid {}",
                length, request_bytes, opnum, xid);
    }

    if (expect_opentelemetry_tracing_context)
    {
        uint8_t has_tracing_context = 0;
        Coordination::read(has_tracing_context, read_buffer);

        if (has_tracing_context)
        {
            request->tracing_context = std::make_shared<OpenTelemetry::TracingContext>();
            request->tracing_context->deserialize(read_buffer);

            ZooKeeperOpentelemetrySpans::record(
                KeeperSpan::ReceiveRequest,
                request->tracing_context.get(),
                receive_start_time,
                [&]
                {
                    return std::vector<OpenTelemetry::SpanAttribute>{
                        {"keeper.operation", Coordination::opNumToString(request->getOpNum())},
                        {"keeper.session_id", session_id},
                        {"keeper.xid", request->xid},
                    };
                });
        }
    }

    /// The handler answers `EnablePipelinedRequests` itself, it does not go to the dispatcher.
    if (opnum != Coordination::OpNum::EnablePipelinedRequests)
        putRequest(request, /* is_retry = */ false);

    if (keeper_context->shouldLogRequests())
        LOG_TRACE(log, "Received request:\n{}", request->toString(/*short_format=*/true));

    return std::make_pair(opnum, xid);
}

void KeeperTCPHandler::putRequest(const Coordination::ZooKeeperRequestPtr & request, bool is_retry)
{
    switch (keeper_dispatcher->tryPutRequest(request, session_id, use_xid_64, is_retry))
    {
        case PutRequestResult::Queued:
            pending_request = nullptr;
            return;
        case PutRequestResult::QueueFull:
        {
            /// The handler must not wait for the queue while it holds responses that the dispatcher waits for. So it keeps
            /// the request, reads no other request, writes its responses and tries again.
            if (!is_retry)
            {
                pending_request = request;
                pending_request_stopwatch.restart();
                return;
            }
            std::chrono::milliseconds operation_timeout = saturatedWaitMilliseconds(
                keeper_context->getCoordinationSettings()[CoordinationSetting::operation_timeout_ms].totalMilliseconds());
            if (pending_request_stopwatch.elapsedMilliseconds() > static_cast<UInt64>(operation_timeout.count()))
                throw Exception(
                    ErrorCodes::TIMEOUT_EXCEEDED,
                    "Cannot push request to queue within operation timeout ({} ms). "
                    "The request queue may be full or keeper is overloaded: "
                    "consider increasing operation_timeout_ms in keeper_server.coordination_settings "
                    "or checking keeper load",
                    operation_timeout.count());
            return;
        }
        case PutRequestResult::ShuttingDown:
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Session {} already disconnected", session_id);
    }
}

void KeeperTCPHandler::writeEnablePipelinedRequestsResponse(Coordination::XID xid)
{
    Coordination::ZooKeeperEnablePipelinedRequestsResponse response;
    response.xid = xid;
    response.zxid = 0;

    /// The client sends the request only when no other request is in flight (heartbeats are not in `operations`).
    /// A client that breaks this contract is refused, and the refusal does not change the mode of the connection.
    if (operations.empty())
    {
        if (!pipelined_requests)
            LOG_DEBUG(log, "Session #{} enabled pipelined requests", session_id);
        pipelined_requests = true;
        response.error = Coordination::Error::ZOK;
    }
    else
    {
        LOG_WARNING(
            log, "Session #{} sent `EnablePipelinedRequests` with {} requests in flight, refusing it", session_id, operations.size());
        response.error = Coordination::Error::ZBADARGUMENTS;
    }

    response.write(getWriteBuffer(), use_xid_64);
    endCompressedBlock();
    packageSent();
}

void KeeperTCPHandler::packageSent()
{
    conn_stats.incrementPacketsSent();
    keeper_dispatcher->incrementPacketsSent();
    ProfileEvents::increment(ProfileEvents::KeeperPacketsSent);
}

void KeeperTCPHandler::packageReceived()
{
    conn_stats.incrementPacketsReceived();
    keeper_dispatcher->incrementPacketsReceived();
    ProfileEvents::increment(ProfileEvents::KeeperPacketsReceived);
}

void KeeperTCPHandler::updateStats(Coordination::ZooKeeperResponsePtr & response, const Coordination::ZooKeeperRequestPtr & request)
{
    /// update statistics ignoring watch response and heartbeat.
    if (response->xid != Coordination::WATCH_XID && response->getOpNum() != Coordination::OpNum::Heartbeat)
    {
        Int64 elapsed = (Poco::Timestamp() - operations[response->xid]);
        ProfileEvents::increment(ProfileEvents::KeeperTotalElapsedMicroseconds, elapsed);
        Int64 elapsed_ms = elapsed / 1000;

        if (request && elapsed_ms > static_cast<Int64>(keeper_context->getCoordinationSettings()[CoordinationSetting::log_slow_total_threshold_ms]))
        {
            LOG_INFO(
                log,
                "Total time to process a request in session {} took too long ({}ms).\nRequest info:\n{}",
                session_id,
                elapsed_ms,
                request->toString(/*short_format=*/true));
        }

        uint64_t subrequest_count = 1;
        if (request)
        {
            auto op_num = request->getOpNum();
            if (op_num == Coordination::OpNum::Multi || op_num == Coordination::OpNum::MultiRead)
                subrequest_count = static_cast<const Coordination::ZooKeeperMultiRequest &>(*request).requests.size();
        }

        conn_stats.updateLatency(elapsed_ms);

        operations.erase(response->xid);
        keeper_dispatcher->updateKeeperStatLatency(elapsed_ms);
        ProfileEvents::increment(ProfileEvents::KeeperLatency, elapsed_ms);
        ProfileEvents::increment(ProfileEvents::KeeperRequestTotal);
        ProfileEvents::increment(ProfileEvents::KeeperRequestTotalWithSubrequests, subrequest_count);

        last_op.set(std::make_unique<LastOp>(LastOp{
            .name = Coordination::toString(response->getOpNum()),
            .last_cxid = response->xid,
            .last_zxid = response->zxid,
            .last_response_time = Poco::Timestamp().epochMicroseconds() / 1000,
        }));
    }

}

KeeperConnectionStats & KeeperTCPHandler::getConnectionStats()
{
    return conn_stats;
}

void KeeperTCPHandler::dumpStats(WriteBufferFromOwnString & buf, bool brief)
{
    if (!connected.load(std::memory_order_acquire))
        return;

    auto & stats = getConnectionStats();

    writeText(' ', buf);
    writeText(socket().peerAddress().toString(), buf);
    writeText("(recved=", buf);
    writeIntText(stats.getPacketsReceived(), buf);
    writeText(",sent=", buf);
    writeIntText(stats.getPacketsSent(), buf);
    if (!brief)
    {
        if (session_id != 0)
        {
            writeText(",sid=0x", buf);
            writeText(getHexUIntLowercase(session_id), buf);

            writeText(",lop=", buf);
            LastOpPtr op = last_op.get();
            writeText(op->name, buf);
            writeText(",est=", buf);
            writeIntText(established.epochMicroseconds() / 1000, buf);
            writeText(",to=", buf);
            writeIntText(session_timeout.totalMilliseconds(), buf);
            int64_t last_cxid = op->last_cxid;
            if (last_cxid >= 0)
            {
                writeText(",lcxid=0x", buf);
                writeText(getHexUIntLowercase(last_cxid), buf);
            }
            writeText(",lzxid=0x", buf);
            writeText(getHexUIntLowercase(op->last_zxid), buf);
            writeText(",lresp=", buf);
            writeIntText(op->last_response_time, buf);

            writeText(",llat=", buf);
            writeIntText(stats.getLastLatency(), buf);
            writeText(",minlat=", buf);
            writeIntText(stats.getMinLatency(), buf);
            writeText(",avglat=", buf);
            writeIntText(stats.getAvgLatency(), buf);
            writeText(",maxlat=", buf);
            writeIntText(stats.getMaxLatency(), buf);
        }
    }
    writeText(')', buf);
    writeText('\n', buf);
}

void KeeperTCPHandler::resetStats()
{
    conn_stats.reset();
    last_op.set(std::make_unique<LastOp>(EMPTY_LAST_OP));
}

KeeperTCPHandler::~KeeperTCPHandler()
{
    cancelWriteBuffer();
    KeeperTCPHandler::unregisterConnection(this);
}

std::mutex KeeperTCPHandler::conns_mutex;
[[clang::no_destroy]] std::unordered_set<KeeperTCPHandler *> KeeperTCPHandler::connections;

void KeeperTCPHandler::registerConnection(KeeperTCPHandler * conn)
{
    std::lock_guard lock(conns_mutex);
    connections.insert(conn);
}

void KeeperTCPHandler::unregisterConnection(KeeperTCPHandler * conn)
{
    std::lock_guard lock(conns_mutex);
    connections.erase(conn);
}

/// A TLS socket serialises every SSL-level operation, StreamSocket::shutdown() included, on a mutex that
/// the handler thread holds for the whole of a blocking read, so the SSL path cannot interrupt that read.
/// Shutting the descriptor down needs no lock, at the cost of closing TLS abortively: no close_notify.
static void shutdownSocketDescriptor(const Poco::Net::StreamSocket & socket)
{
    const auto fd = socket.impl()->sockfd();
    if (fd == POCO_INVALID_SOCKET)
        return;

    [[maybe_unused]] const int rc = ::shutdown(fd, SHUT_RDWR);
}

void KeeperTCPHandler::closeAllConnections()
{
    std::lock_guard lock(conns_mutex);
    for (auto * conn : connections)
    {
        conn->closing_for_shutdown.store(true, std::memory_order_release);
        shutdownSocketDescriptor(conn->socket());

        /// A handler that stopped polling its socket waits only on the response pipe, so wake it there.
        /// Safe because the drain flag is set first and checked right after `poll`, before any response is read.
        UInt8 single_byte = 1;
        [[maybe_unused]] ssize_t result = write(conn->poll_wrapper->getResponseFD(), &single_byte, sizeof(single_byte));
    }
}

void KeeperTCPHandler::dumpConnections(WriteBufferFromOwnString & buf, bool brief)
{
    std::lock_guard lock(conns_mutex);
    for (auto * conn : connections)
    {
        conn->dumpStats(buf, brief);
    }
}

void KeeperTCPHandler::resetConnsStats()
{
    std::lock_guard lock(conns_mutex);
    for (auto * conn : connections)
    {
        conn->resetStats();
    }
}

}

#endif
