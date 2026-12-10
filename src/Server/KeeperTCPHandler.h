#pragma once

#include "config.h"

#if USE_NURAFT

#include <Poco/Net/TCPServerConnection.h>
#include <Common/MultiVersion.h>
#include <Server/IServer.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperConstants.h>
#include <Common/ConcurrentBoundedQueue.h>
#include <Coordination/KeeperDispatcher.h>
#include <IO/WriteBufferFromPocoSocket.h>
#include <IO/ReadBufferFromPocoSocket.h>
#include <unordered_map>
#include <Coordination/KeeperConnectionStats.h>
#include <Poco/Timestamp.h>
#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressedWriteBuffer.h>

namespace DB
{

struct SocketInterruptablePollWrapper;
using SocketInterruptablePollWrapperPtr = std::shared_ptr<SocketInterruptablePollWrapper>;

struct RequestWithResponse
{
    Coordination::ZooKeeperResponsePtr response;
    Coordination::ZooKeeperRequestPtr request; /// it can be nullptr for some responses
};

using ThreadSafeResponseQueue = ConcurrentBoundedQueue<RequestWithResponse>;
using ThreadSafeResponseQueuePtr = std::shared_ptr<ThreadSafeResponseQueue>;

struct LastOp;
using LastOpMultiVersion = MultiVersion<LastOp>;
using LastOpPtr = LastOpMultiVersion::Version;

class KeeperTCPHandler : public Poco::Net::TCPServerConnection
{
public:
    static void registerConnection(KeeperTCPHandler * conn);
    static void unregisterConnection(KeeperTCPHandler * conn);
    static void closeAllConnections();
    /// dump all connections statistics
    static void dumpConnections(WriteBufferFromOwnString & buf, bool brief);
    static void resetConnsStats();

private:
    static std::mutex conns_mutex;
    /// all connections
    static std::unordered_set<KeeperTCPHandler *> connections;

public:
    KeeperTCPHandler(
        const Poco::Util::AbstractConfiguration & config_ref,
        std::shared_ptr<KeeperDispatcher> keeper_dispatcher_,
        Poco::Timespan receive_timeout_,
        Poco::Timespan send_timeout_,
        const Poco::Net::StreamSocket & socket_);
    void run() override;

    KeeperConnectionStats & getConnectionStats();
    void dumpStats(WriteBufferFromOwnString & buf, bool brief);
    void resetStats();

    ~KeeperTCPHandler() override;

private:
    LoggerPtr log;
    std::shared_ptr<KeeperDispatcher> keeper_dispatcher;
    KeeperContextPtr keeper_context;
    Poco::Timespan min_session_timeout;
    Poco::Timespan max_session_timeout;
    Poco::Timespan session_timeout;
    int64_t session_id{-1};
    /// Session the client asked to continue in its handshake, 0 for a new session.
    int64_t previous_session_id{0};
    Stopwatch session_stopwatch;
    SocketInterruptablePollWrapperPtr poll_wrapper;
    Poco::Timespan send_timeout;
    Poco::Timespan receive_timeout;

    ThreadSafeResponseQueuePtr responses;

    Coordination::XID close_xid = Coordination::CLOSE_XID;
    bool use_xid_64 = false;
    bool expect_opentelemetry_tracing_context = false;
    /// The client sent `EnablePipelinedRequests`: it may write several requests with one socket write, and the handler
    /// reads every whole buffered request in one wake-up.
    bool pipelined_requests = false;

    /// Streams for reading/writing from/to client connection socket.
    std::optional<ReadBufferFromPocoSocket> in;
    std::optional<WriteBufferFromPocoSocket> out;
    std::optional<CompressedReadBuffer> compressed_in;
    std::optional<CompressedWriteBuffer> compressed_out;

    std::atomic<bool> connected{false};
    std::atomic<bool> closing_for_shutdown{false};

    void runImpl();

    WriteBuffer & getWriteBuffer();
    /// Finishes the current compressed block (if the session is compressed), without flushing the socket.
    /// A client polls the raw socket buffer, not the decompressed one, so a response that shares a block with the
    /// previous responses would wait for the next packet. Each response must be its own block.
    void endCompressedBlock();
    void flushWriteBuffer();
    void finalizeWriteBuffer();
    void cancelWriteBuffer() noexcept;
    ReadBuffer & getReadBuffer();
    /// Whether the read buffers already hold the next request whole, without reading from the socket (for a compressed
    /// session: a whole compressed block, see `isCompressedBlockReady`). On a pipelined connection only a ready request
    /// makes the socket ready without a wait; a part of a request is read after `epoll_wait` reports new socket data.
    bool isNextRequestReady();

    enum class HandshakeResult
    {
        Accepted,
        Rejected,
        SessionExpired,
    };
    void sendHandshake(HandshakeResult result, bool & use_compression);
    Poco::Timespan receiveHandshake(int32_t handshake_length, bool & use_compression);

    static bool isHandShake(int32_t handshake_length);
    bool tryExecuteFourLetterWordCmd(int32_t command, ReadBuffer & in);

    std::pair<Coordination::OpNum, Coordination::XID> receiveRequest();

    /// Answers `EnablePipelinedRequests` and switches the connection to pipelined requests, if no request is in flight.
    /// The response is written to the buffers, but not flushed.
    void writeEnablePipelinedRequestsResponse(Coordination::XID xid);

    void packageSent();
    void packageReceived();

    void updateStats(Coordination::ZooKeeperResponsePtr & response, const Coordination::ZooKeeperRequestPtr & request);

    Poco::Timestamp established;

    using Operations = std::unordered_map<Coordination::XID, Poco::Timestamp>;
    Operations operations;

    LastOpMultiVersion last_op;

    KeeperConnectionStats conn_stats;

};

}
#endif
