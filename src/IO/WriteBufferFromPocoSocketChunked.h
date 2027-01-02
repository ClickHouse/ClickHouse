#pragma once

#include <Common/logger_useful.h>
#include <IO/WriteBufferFromPocoSocket.h>

#include <optional>


namespace DB
{

class WriteBufferFromPocoSocketChunked: public WriteBufferFromPocoSocket
{
public:
    explicit WriteBufferFromPocoSocketChunked(Poco::Net::Socket & socket_, size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE);
    explicit WriteBufferFromPocoSocketChunked(Poco::Net::Socket & socket_, const ProfileEvents::Event & write_event_, size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE);
    WriteBufferFromPocoSocketChunked(
        Poco::Net::Socket & socket_,
        const ProfileEvents::Event & write_event_,
        const ProfileEvents::Event & flush_event_,
        size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE);

    void enableChunked();
    void finishChunk();

    /// The writes made after the savepoint can be undone while none of them has been sent. One savepoint is kept.
    /// A flush that sends a byte written after it makes it lost, a flush that sends only bytes written before it
    /// moves it to where the next write goes.
    void setSavepoint();
    /// Undoes the writes made after the savepoint and returns true, or returns false if the savepoint is lost
    /// or the buffer is canceled. Removes the savepoint.
    bool rollbackToSavepoint();
    void releaseSavepoint() { savepoint.reset(); }

protected:
    void nextImpl() override;
    void finalizeImpl() override;
    Poco::Net::SocketAddress peerAddress() const { return peer_address; }
    Poco::Net::SocketAddress ourAddress() const { return our_address; }

private:
    struct Savepoint
    {
        Position pos;
        UInt32 * chunk_size_ptr;
        UInt32 * last_finish_chunk;
        bool chunk_started;
        size_t finishing;
    };

    void sendBuffer();

    LoggerPtr log;
    bool chunked = false;
    UInt32 * last_finish_chunk = nullptr;       // pointer to the last chunk header created by finishChunk
    bool chunk_started = false;                 // chunk started flag
    UInt32 * chunk_size_ptr = nullptr;          // pointer to the chunk size holder in the buffer
    size_t finishing = sizeof(*chunk_size_ptr); // indicates not enough buffer for end-of-chunk marker
    ProfileEvents::Event flush_event = ProfileEvents::end();
    std::optional<Savepoint> savepoint;
};

}
