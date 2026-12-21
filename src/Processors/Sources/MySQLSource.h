#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <string>
#include <string_view>

#include <Processors/ISource.h>
#include <mysqlxx/PoolWithFailover.h>
#include <mysqlxx/Query.h>
#include <Core/ExternalResultDescription.h>

namespace DB
{

struct Settings;

/// Converts the payload of a MySQL `BIT` field into a `UInt64`. The value is transferred in the
/// big-endian order and holds at most 64 bits; a longer value coming from the server is rejected
/// instead of overflowing the destination.
UInt64 parseMySQLBitValue(std::string_view value);

struct MySQLStreamSettings
{
    /// Check if setting is enabled, otherwise use common `max_block_size` setting.
    size_t max_read_mysql_row_nums;
    size_t max_read_mysql_bytes_size;
    /// Bounds the element counts (points, rings, polygons) accepted while parsing WKB spatial
    /// values read from MySQL, mirroring the `max_wkb_geometry_elements` query setting.
    UInt32 max_wkb_geometry_elements;
    bool auto_close;
    bool fetch_by_name;
    size_t default_num_tries_on_connection_loss;

    explicit MySQLStreamSettings(const Settings & settings, bool auto_close_ = false, bool fetch_by_name_ = false, size_t max_retry_ = 5);

};

/// Allows processing results of a MySQL query as a sequence of Blocks, simplifies chaining
class MySQLSource : public ISource
{
public:
    MySQLSource(
        const mysqlxx::PoolWithFailover::Entry & entry,
        const std::string & query_str,
        const Block & sample_block,
        const MySQLStreamSettings & settings_);

    String getName() const override { return "MySQL"; }

protected:
    MySQLSource(const Block & sample_block_, const MySQLStreamSettings & settings);
    Chunk generate() override;
    void initPositionMappingFromQueryResultStructure();

    struct Connection
    {
        Connection(const mysqlxx::PoolWithFailover::Entry & entry_, const std::string & query_str);

        mysqlxx::PoolWithFailover::Entry entry;
        mysqlxx::Query query;
        mysqlxx::UseQueryResult result;
    };

    LoggerPtr log;
    std::unique_ptr<Connection> connection;

    const std::unique_ptr<MySQLStreamSettings> settings;
    VectorWithMemoryTracking<size_t> position_mapping;
    ExternalResultDescription description;
};

/// Like MySQLSource, but allocates connection only when reading is starting.
/// It allows to create a lot of stream objects without occupation of all connection pool.
/// Also makes attempts to reconnect in case of connection failures.
class MySQLWithFailoverSource final : public MySQLSource
{
public:

    MySQLWithFailoverSource(
        mysqlxx::PoolWithFailoverPtr pool_,
        const std::string & query_str_,
        const Block & sample_block_,
        const MySQLStreamSettings & settings_);

    ~MySQLWithFailoverSource() override;

    Chunk generate() override;

protected:
    void onCancel() noexcept override;

private:
    void onStart();

    mysqlxx::PoolWithFailoverPtr pool;
    std::string query_str;
    std::atomic<bool> is_initialized{false};
    std::atomic<uint64_t> mysql_connection_id{0};
};

}
