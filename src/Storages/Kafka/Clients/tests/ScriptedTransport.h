#pragma once

/// In-memory Transport for deterministic connection tests: captures written
/// bytes, serves scripted response chunks (with configurable fragmentation),
/// injects EOF. No sockets, no threads — the synchronous design makes every
/// error path reachable without a simulator.

#include <Storages/Kafka/Clients/Net/Transport.h>

#include <base/types.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <thread>
#include <variant>
#include <vector>

namespace DB::Kafka::Tests
{

class ScriptedTransport final : public Net::Transport
{
public:
    /// Queue response bytes, delivered in chunks of at most `chunk_size`.
    void script(String bytes, size_t chunk_size = SIZE_MAX)
    {
        size_t pos = 0;
        while (pos < bytes.size())
        {
            const size_t n = std::min(chunk_size, bytes.size() - pos);
            actions.emplace_back(Chunk{bytes.substr(pos, n)});
            pos += n;
        }
    }

    void scriptEof() { actions.emplace_back(Eof{}); }

    [[nodiscard]] const String & getWritten() const { return written; }

    /// Written bytes split into frames (i32 size prefix stripped).
    [[nodiscard]] std::vector<String> writtenFrames() const
    {
        std::vector<String> frames;
        size_t pos = 0;
        while (pos + 4 <= written.size())
        {
            Int32 size = 0;
            for (int i = 0; i < 4; ++i)
                size = (size << 8) | static_cast<UInt8>(written[pos + i]);
            frames.push_back(written.substr(pos + 4, static_cast<size_t>(size)));
            pos += 4 + static_cast<size_t>(size);
        }
        return frames;
    }

    void connect(const String & host, UInt16 port, const Net::Deadline &) override
    {
        connected_host = host;
        connected_port = port;
        open = true;
    }

    void confirmPeer() override { ++confirmations; }

    String connected_host;
    UInt16 connected_port = 0;
    /// How many times the connection has told that the peer is a working broker.
    size_t confirmations = 0;

    /// How long every read that found no data would have waited for a broker that does not answer.
    std::vector<std::chrono::milliseconds> waits;
    /// Such a read waits for all that time, as a read from a socket does: for the tests of what the client
    /// does at the moment when the wait is over.
    bool wait_for_silent_broker = false;
    /// Called when such a read starts to wait: for what another thread does meanwhile.
    std::function<void()> on_wait;

    size_t readSome(char * data, size_t size, const Net::Deadline & deadline) override
    {
        if (actions.empty())
        {
            waits.push_back(deadline.remainingClamped(std::chrono::hours{24}));
            if (on_wait)
                on_wait();
            /// As with a socket: the wait of a thread that is being stopped ends with another error.
            Net::InterruptionScope::throwIfRequested("Read");
            while (wait_for_silent_broker && !deadline.expired())
                std::this_thread::sleep_for(deadline.remainingClamped(std::chrono::hours{24}));
            throw Exception(ErrorKind::Timeout, "Scripted transport has no more data");
        }
        /// As with a socket: a read that starts after its deadline fails, also when the data is there.
        if (deadline.expired())
            throw Exception(ErrorKind::Timeout, "Scripted transport: the deadline of the read has expired");
        if (std::holds_alternative<Eof>(actions.front()))
            throw Exception(ErrorKind::Connection, "Connection closed by broker");
        auto & chunk = std::get<Chunk>(actions.front());
        const size_t n = std::min(size, chunk.data.size());
        std::copy_n(chunk.data.data(), n, data);
        chunk.data.erase(0, n);
        if (chunk.data.empty())
            actions.pop_front();
        return n;
    }

    void writeAll(std::string_view data, const Net::Deadline &) override { written.append(data); }

    bool readable() override { return readable_enabled && !actions.empty(); }
    /// Hide scripted data from the readable() probe (blocking reads still see
    /// it) — lets tests force pure pipelining without opportunistic drains.
    void setReadableProbe(bool enabled) { readable_enabled = enabled; }

    void close() override { open = false; }
    [[nodiscard]] bool isOpen() const override { return open; }

private:
    struct Chunk
    {
        String data;
    };
    struct Eof
    {
    };

    std::deque<std::variant<Chunk, Eof>> actions;
    String written;
    bool open = false;
    bool readable_enabled = true;
};

/// What a connection owns when the test keeps the `ScriptedTransport`: a connection that fails
/// is destroyed together with its transport, and the test still looks at what was written to it.
class SharedScriptedTransport final : public Net::Transport
{
public:
    explicit SharedScriptedTransport(std::shared_ptr<ScriptedTransport> impl_)
        : impl(std::move(impl_))
    {
    }

    ~SharedScriptedTransport() override { impl->close(); }

    void connect(const String & host, UInt16 port, const Net::Deadline & deadline) override { impl->connect(host, port, deadline); }
    void confirmPeer() override { impl->confirmPeer(); }
    size_t readSome(char * data, size_t size, const Net::Deadline & deadline) override { return impl->readSome(data, size, deadline); }
    void writeAll(std::string_view data, const Net::Deadline & deadline) override { impl->writeAll(data, deadline); }
    bool readable() override { return impl->readable(); }
    void close() override { impl->close(); }
    [[nodiscard]] bool isOpen() const override { return impl->isOpen(); }

private:
    std::shared_ptr<ScriptedTransport> impl;
};

}
