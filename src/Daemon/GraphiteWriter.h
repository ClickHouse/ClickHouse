#pragma once

#include <string>
#include <time.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>
#include <Poco/Util/Application.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <IO/WriteBufferFromPocoSocket.h>
#include <IO/WriteHelpers.h>


/// Writes to Graphite in the following format
/// path value timestamp\n
/// path can be arbitrary nested. Elements are separated by '.'
/// Example: root_path.server_name.sub_path.key
class GraphiteWriter
{
public:
    explicit GraphiteWriter(const std::string & config_name, const std::string & sub_path = "");

    template <typename T> using KeyValuePair = std::pair<std::string, T>;
    template <typename T> using KeyValueVector = DB::VectorWithMemoryTracking<KeyValuePair<T>>;

    template <typename T> void write(const std::string & key, const T & value,
                                     time_t timestamp = 0, const std::string & custom_root_path = "")
    {
        writeImpl(KeyValuePair<T>{ key, value }, timestamp, custom_root_path);
    }

    template <typename T> void write(const KeyValueVector<T> & key_val_vec,
                                     time_t timestamp = 0, const std::string & custom_root_path = "")
    {
        writeImpl(key_val_vec, timestamp, custom_root_path);
    }

private:
    template <typename T>
    void writeImpl(const T & data, time_t timestamp, const std::string & custom_root_path)
    {
        if (!timestamp)
            timestamp = time(nullptr);

        try
        {
            Poco::Net::StreamSocket socket(resolveAddress());
            socket.setSendTimeout(Poco::Timespan(static_cast<Poco::Int64>(timeout * 1000000)));
            DB::WriteBufferFromPocoSocket buf(socket);

            out(buf, data, timestamp, custom_root_path);
            buf.finalize();
        }
        catch (const Poco::Exception & e)
        {
            LOG_WARNING(&Poco::Util::Application::instance().logger(), "Fail to write to Graphite {}:{}. e.what() = {}, e.message() = {}", host, port, e.what(), e.message());
        }
    }

    template <typename T>
    void out(DB::WriteBuffer & buf, const KeyValuePair<T> & key_val, time_t timestamp, const std::string & custom_root_path)
    {
        DB::writeString(custom_root_path.empty() ? root_path : custom_root_path, buf);
        DB::writeChar('.', buf);
        DB::writeString(key_val.first, buf);
        DB::writeChar(' ', buf);
        DB::writeText(key_val.second, buf);
        DB::writeChar(' ', buf);
        DB::writeIntText(timestamp, buf);
        DB::writeChar('\n', buf);
    }

    template <typename T>
    void out(DB::WriteBuffer & buf, const KeyValueVector<T> & key_val_vec, time_t timestamp, const std::string & custom_root_path)
    {
        for (const auto & key_val : key_val_vec)
            out(buf, key_val, timestamp, custom_root_path);
    }

    /// Resolves `host` through the DNS cache. Defined out of line to keep `DNSResolver` out of this header.
    [[nodiscard]] Poco::Net::SocketAddress resolveAddress() const;

    std::string root_path;

    int port;
    std::string host;
    double timeout;
};
