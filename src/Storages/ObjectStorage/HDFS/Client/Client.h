#pragma once

#include <Storages/ObjectStorage/HDFS/Client/BlockReader.h>
#include <Storages/ObjectStorage/HDFS/Client/ClientConfig.h>
#include <Storages/ObjectStorage/HDFS/Client/NameNode.h>
#include <Storages/ObjectStorage/HDFS/Client/Protocol.h>
#include <Common/Logger.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/ThreadPool_fwd.h>

#include <condition_variable>
#include <memory>
#include <mutex>


/// A minimal client of HDFS: https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html
///
/// It implements what ClickHouse needs: the metadata operations (status, listing, creating directories, removing),
/// reading files (with the short-circuit local reads and the erasure-coded files) and writing files
/// (creating, appending, flushing, with the pipeline recovery and the erasure-coded files).
/// It works with the namenodes of Hadoop 2 and 3, and with the namenode HA, with the simple or the Kerberos
/// authentication. The connections are neither signed nor encrypted: `hadoop.rpc.protection` and
/// `dfs.data.transfer.protection` must be `authentication`, as with libhdfs3, which was used before.
/// The names and the defaults of the configuration parameters are the ones of libhdfs3, see `ClientConfig.h`.

namespace DB::HDFS
{

class InputStream;
class OutputStream;
class ErasureCoder;

class Client : public std::enable_shared_from_this<Client>
{
public:
    /// `host` and `port` are of the namenode. If `port` is 0, `host` is a nameservice in the configuration
    /// of the namenode HA (`dfs.ha.namenodes.<host>`). The addresses of the datanodes are checked with
    /// `remote_host_filter`, which can be null if there is no configuration of the server,
    /// see `ClientSettings::checkDatanodeAddress`.
    static std::shared_ptr<Client> create(
        const String & host, UInt16 port, Credentials credentials, const Configuration & configuration, const RemoteHostFilter * remote_host_filter);

    ~Client();

    /// Returns nothing if the file does not exist.
    std::optional<FileStatus> getFileInfo(const String & path);
    /// Returns the entries of the directory with their absolute paths, or nothing if the directory does not exist.
    std::optional<VectorWithMemoryTracking<FileStatus>> listDirectory(const String & path);
    /// Creates the directory with its missing parents. Does nothing if it exists.
    void createDirectory(const String & path);
    /// Returns false if the file does not exist.
    bool remove(const String & path, bool recursive);

    std::unique_ptr<InputStream> open(const String & path);
    /// Creates a file, or replaces it if `overwrite`. `replication` 0 means `dfs.default.replica`.
    std::unique_ptr<OutputStream> create(const String & path, bool overwrite, UInt32 replication);
    /// Appends to a file, or creates it if it does not exist.
    std::unique_ptr<OutputStream> append(const String & path);

    /// For the streams.
    NameNode & getNameNode() { return namenode; }
    const ClientSettings & getSettings() const { return *settings; }
    /// The name of the client in the requests to the datanodes. The writes have their own names, as the holders of their leases.
    const String & getClientName() const { return client_name; }
    BlockReaderContext getBlockReaderContext() const { return {settings, credentials, client_name}; }
    /// The files that are being written must have their leases renewed, and their idle pipelines need heartbeats.
    void registerOutputStream(OutputStream & stream);
    void unregisterOutputStream(OutputStream & stream);

    /// Makes the path absolute (relative to `/user/<user>`) and removes `.`, `..` and repeated slashes.
    [[nodiscard]] String normalizePath(const String & path) const;

private:
    Client(const VectorWithMemoryTracking<std::pair<String, UInt16>> & namenodes, Credentials credentials_, std::shared_ptr<const ClientSettings> settings_);

    struct BackgroundThread
    {
        bool running = false;
        std::unique_ptr<ThreadFromGlobalPool> thread;
    };

    /// While files are written or connections to the namenodes are idle: sends the heartbeats and closes the idle connections.
    void runBackgroundTasks();
    /// While files are written: renews their leases. It has its own thread, the same as `LeaseRenewer` in Hadoop,
    /// so a slow namenode does not delay the heartbeats, without which the datanodes close the idle pipelines.
    void runLeaseRenewal();
    void startBackgroundThread(BackgroundThread & background, void (Client::*function)());
    void onIdleConnection();

    const Credentials credentials;
    const std::shared_ptr<const ClientSettings> settings;
    const String client_name;
    NameNode namenode;
    LoggerPtr log;

    std::mutex background_mutex;
    std::condition_variable background_condition;
    SetWithMemoryTracking<OutputStream *> output_streams;
    bool shutdown = false;
    BackgroundThread tasks_thread;
    BackgroundThread lease_renewal_thread;
};

using ClientPtr = std::shared_ptr<Client>;

/// Reads a file. The sequential reading (`read`, `seek`) is not thread-safe, `pread` is.
class InputStream
{
public:
    InputStream(ClientPtr client_, const String & path_);
    ~InputStream();

    /// The length includes the data of the last block that is being written.
    UInt64 getLength() const { return length; }
    UInt64 getPosition() const { return position; }

    /// Reads at most `size` bytes at the position. Returns 0 at the end of the file.
    size_t read(char * to, size_t size);
    /// Throws if the position is beyond the end of the file.
    void seek(UInt64 new_position);
    /// Reads at most `size` bytes at the offset. Returns 0 at the end of the file.
    [[nodiscard]] size_t pread(char * to, size_t size, UInt64 offset) const;

    /// The state of the sequential reading, or of one `pread`.
    struct ReadState;

private:
    /// Returns the block (or the block group) that contains the offset.
    [[nodiscard]] LocatedBlock findBlock(UInt64 offset, bool refresh) const;
    void fetchBlocks(UInt64 offset) const;
    void setBlocks(LocatedBlocks located) const;
    /// The length of the last block that is being written, from its datanodes.
    UInt64 readLastBlockLength(const LocatedBlock & block) const;

    /// Reads at most `size` bytes at the offset, within one block.
    size_t readInBlock(ReadState & state, char * to, size_t size, UInt64 offset) const;
    size_t readReplicated(ReadState & state, const LocatedBlock & block, char * to, size_t size, UInt64 offset_in_block) const;
    size_t readStriped(ReadState & state, const LocatedBlock & group, char * to, size_t size, UInt64 offset_in_group) const;

    const ClientPtr client;
    const String path;
    UInt64 length = 0;
    std::optional<ErasureCodingPolicy> ec_policy;
    mutable std::mutex coder_mutex;
    mutable std::unique_ptr<ErasureCoder> coder TSA_GUARDED_BY(coder_mutex);
    /// The file is being written: it is not read locally, as its replicas are changing.
    bool being_written = false;

    /// The cache of the locations of the blocks.
    mutable std::mutex mutex;
    mutable VectorWithMemoryTracking<LocatedBlock> blocks;
    /// The id and the length of the last block that is being written, if any.
    std::optional<std::pair<UInt64, UInt64>> last_block_being_written;

    UInt64 position = 0;
    std::unique_ptr<ReadState> sequential_state;
    LoggerPtr log;
};

/// Writes a file.
class OutputStream
{
public:
    virtual ~OutputStream() = default;

    virtual void write(const char * data, size_t size) = 0;
    /// Sends the buffered data to the datanodes and waits until they acknowledge it, so it is visible to the readers.
    virtual void sync() = 0;
    /// Finishes the file. If it is not called, the file is left incomplete, and the namenode will close it
    /// after the lease expires.
    virtual void close() = 0;

    /// Called by the background thread of the client: sends heartbeats to the pipelines without data for `interval`.
    virtual void sendHeartbeats(std::chrono::milliseconds interval) = 0;
    /// The holder of the lease of the file, which the client renews.
    [[nodiscard]] virtual const String & getClientName() const = 0;
};

/// Creates the stream for a file that `Client::create` or `Client::append` opened.
/// Each stream has its own `client_name`, so its own lease, the same as each write buffer had with libhdfs3: the lease of a stream
/// that failed expires, while the client keeps renewing the leases of its other streams.
std::unique_ptr<OutputStream> createOutputStream(ClientPtr client, const String & path, const String & client_name, const FileStatus & status, std::optional<LocatedBlock> last_block);

}
