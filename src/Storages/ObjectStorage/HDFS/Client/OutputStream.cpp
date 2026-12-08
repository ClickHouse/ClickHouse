#include <Storages/ObjectStorage/HDFS/Client/Client.h>
#include <Storages/ObjectStorage/HDFS/Client/DataTransfer.h>
#include <Storages/ObjectStorage/HDFS/Client/ErasureCoding.h>

#include <Common/DequeWithMemoryTracking.h>
#include <Common/Exception.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/Stopwatch.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <base/arithmeticOverflow.h>
#include <base/defines.h>
#include <base/sleep.h>


/// The write pipeline: `DataStreamer`, `DFSOutputStream` and `DFSStripedOutputStream` in Hadoop, `datatransfer.proto`.
namespace DB
{

namespace ErrorCodes
{
    extern const int HDFS_ERROR;
    extern const int INCORRECT_DATA;
}

namespace HDFS
{

namespace
{

/// The same as `dfs.client.write.max-packets-in-flight` in Hadoop.
constexpr size_t MAX_PACKETS_IN_FLIGHT = 80;
/// The same as `PacketHeader.PKT_MAX_HEADER_LEN` in Hadoop: the size of the packet header with all fields.
constexpr size_t MAX_PACKET_HEADER_SIZE = 33;

class Pipeline;

/// The pipelines of a stream, which the thread of the lease renewal sends the heartbeats to. A pipeline that is being used
/// is skipped, so a stalled one does not stop the heartbeats of the others, the same as with a `DataStreamer` per pipeline in Hadoop.
class PipelineRegistry
{
public:
    void add(Pipeline * pipeline)
    {
        std::lock_guard lock(mutex);
        pipelines.insert(pipeline);
    }

    void remove(Pipeline * pipeline)
    {
        std::lock_guard lock(mutex);
        pipelines.erase(pipeline);
    }

    void sendHeartbeats(std::chrono::milliseconds interval);

private:
    std::mutex mutex;
    SetWithMemoryTracking<Pipeline *> pipelines TSA_GUARDED_BY(mutex);
};

/// What the pipelines of the blocks of a file share.
struct PipelineContext
{
    Client & client;
    const String & path;
    UInt64 file_id;
    UInt32 replication;
    UInt64 block_size;
    /// The sequence numbers of the packets increase across the blocks of a file.
    Int64 & next_seqno;
    /// The holder of the lease of the file.
    const String & client_name;
    /// The internal blocks of the erasure-coded files are written without the recovery.
    bool recover;
    PipelineRegistry & registry;
};

/// A pipeline of the datanodes that store the replicas of a block: the client sends the packets to the first datanode,
/// every datanode forwards them to the next one, and the acknowledgements go back.
/// If a datanode fails, it is removed from the pipeline (and replaced, as `output.replace-datanode-on-failure`),
/// the namenode gives the block a new generation stamp, and the unacknowledged packets are sent again.
/// The same as `DataStreamer` in Hadoop.
class Pipeline
{
public:
    /// A new block. If the setup fails, `bad_node` is the datanode to exclude.
    Pipeline(const PipelineContext & context_, const LocatedBlock & located, std::optional<DatanodeInfo> & bad_node)
        : context(context_)
        , settings(context.client.getSettings())
        , block(located.block)
        , token(located.token)
        , nodes(located.locations)
        , storage_ids(located.storage_ids)
        , stage(BlockConstructionStage::PipelineSetupCreate)
        , log(getLogger("HDFSPipeline"))
    {
        {
            std::lock_guard lock(mutex);
            init();
            block.num_bytes = 0;
            try
            {
                connect(/* latest_generation_stamp= */ 0);
            }
            catch (...)
            {
                if (!nodes.empty())
                    bad_node = nodes[bad_index.value_or(0)];
                throw;
            }
            stage = BlockConstructionStage::DataStreaming;
        }
        context.registry.add(this);
    }

    /// The last block of a file to append to.
    Pipeline(const PipelineContext & context_, const LocatedBlock & located)
        : context(context_)
        , settings(context.client.getSettings())
        , block(located.block)
        , token(located.token)
        , nodes(located.locations)
        , storage_ids(located.storage_ids)
        , stage(BlockConstructionStage::PipelineSetupAppend)
        , log(getLogger("HDFSPipeline"))
    {
        {
            std::lock_guard lock(mutex);
            init();
            buffer_offset = bytes_sent = bytes_acked = block.num_bytes;
            appended = true;
            /// An error of the namenode is not a failure of a datanode, so it is not recovered.
            LocatedBlock updated = context.client.getNameNode().updateBlockForPipeline(block, context.client_name);
            token = updated.token;
            bool connected = false;
            try
            {
                connect(updated.block.generation_stamp);
                connected = true;
            }
            catch (...)
            {
                /// Ok: `recover` logs the error, or rethrows it.
                recover();
            }
            if (connected)
                commitNewGenerationStamp(updated);
            stage = BlockConstructionStage::DataStreaming;
        }
        context.registry.add(this);
    }

    ~Pipeline()
    {
        context.registry.remove(this);
    }

    [[nodiscard]] UInt64 getBytesInBlock() const { return buffer_offset + buffer.size(); }

    void write(const char * data, size_t size)
    {
        std::lock_guard lock(mutex);
        while (size)
        {
            /// The first packet of an append to a partial chunk completes the chunk.
            const size_t capacity = buffer_offset % bytes_per_checksum
                ? bytes_per_checksum - buffer_offset % bytes_per_checksum
                : chunks_per_packet * bytes_per_checksum;
            const size_t bytes = std::min(size, capacity - buffer.size());
            buffer.append(data, bytes);
            data += bytes;
            size -= bytes;
            if (buffer.size() == capacity)
                sendPacket(/* last= */ false);
        }
    }

    /// Sends the buffered data and waits for the acknowledgements. With `sync_block`, the datanodes also write
    /// the data to their disks (hsync), otherwise only make it visible to the readers (hflush).
    void flush(bool sync_block)
    {
        std::lock_guard lock(mutex);
        flushed = true;
        if (!buffer.empty() || sync_block)
        {
            /// The last partial chunk is sent, and kept to be sent again with the next data, as the checksum of
            /// a chunk covers all its data.
            const UInt64 end = buffer_offset + buffer.size();
            const size_t partial = std::min<size_t>(end % bytes_per_checksum, buffer.size());
            String kept = buffer.substr(buffer.size() - partial);
            sendPacket(/* last= */ false, sync_block);
            buffer = std::move(kept);
            buffer_offset = end - buffer.size();
        }
        waitForAcks();
    }

    [[nodiscard]] UInt64 getAckedBytes() const { return bytes_acked; }

    /// A heartbeat keeps an idle pipeline alive: the datanodes close the connections without data after a timeout.
    /// A pipeline that is being used does not need it. An error is left to the next write, which recovers the pipeline.
    void sendHeartbeatIfIdle(std::chrono::milliseconds interval)
    {
        if (!mutex.try_lock())
            return;
        std::lock_guard lock(mutex, std::adopt_lock);
        if (!connection || stage != BlockConstructionStage::DataStreaming || std::chrono::steady_clock::now() - last_sent < interval)
            return;
        try
        {
            PacketHeader header;
            header.seqno = -1; /// `DFSPacket.HEART_BEAT_SEQNO`
            const String packet = serializePacket(header, checksum_type, bytes_per_checksum, {});
            /// The thread of the lease renewal sends the heartbeats of all streams, and must not wait for a stalled pipeline.
            /// A pipeline with a full socket buffer is not idle: its next write or `close` hits the timeout and recovers it.
            if (connection->trySendWithoutBlocking(packet))
                last_sent = std::chrono::steady_clock::now();
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Cannot send a heartbeat to the pipeline of the {}", describe()));
        }
    }

    /// Finishes the block. Returns it with its length.
    ExtendedBlock close()
    {
        std::lock_guard lock(mutex);
        if (!buffer.empty())
            sendPacket(/* last= */ false);
        waitForAcks();
        stage = BlockConstructionStage::PipelineClose;
        sendPacket(/* last= */ true);
        waitForAcks();
        connection.reset();

        ExtendedBlock result = block;
        result.num_bytes = bytes_acked;
        return result;
    }

private:
    struct SentPacket
    {
        Int64 seqno = 0;
        /// The offset in the block after the data of the packet.
        UInt64 end = 0;
        bool last = false;
        String bytes;
    };

    void init()
    {
        bytes_per_checksum = settings.chunk_size;
        /// The same as `DFSOutputStream.computePacketChunkSize` in Hadoop.
        chunks_per_packet = std::max<size_t>(1, (settings.packet_size - MAX_PACKET_HEADER_SIZE) / (bytes_per_checksum + checksumSize(checksum_type)));
        if (nodes.empty())
            throw Exception(ErrorCodes::HDFS_ERROR, "The HDFS namenode returned the block {} of {} without datanodes", block.block_id, context.path);
        if (storage_ids.size() != nodes.size())
            storage_ids.clear();
    }

    [[nodiscard]] String describe() const
    {
        return fmt::format("block {}_{} of {}", block.block_id, block.generation_stamp, context.path);
    }

    /// Sets the pipeline up with `OP_WRITE_BLOCK` to the first datanode. If it fails, `bad_index` is the datanode to remove.
    /// The same as `DataStreamer.createBlockOutputStream` in Hadoop.
    void connect(UInt64 latest_generation_stamp) TSA_REQUIRES(mutex)
    {
        connection.reset();
        bad_index.reset();
        try
        {
            auto new_connection = std::make_unique<DataNodeConnection>(nodes[0], settings.use_datanode_hostname,
                settings.output_connect_timeout, settings.output_read_timeout, settings.output_write_timeout);

            ExtendedBlock header_block = block;
            /// The same as in Hadoop: the size of a block, for the datanode to choose a volume with enough space.
            header_block.num_bytes = context.block_size;

            /// `OpWriteBlockProto` of `datatransfer.proto`, the same as `Sender.writeBlock` in Hadoop.
            String request;
            ProtobufWireWriter writer(request);
            serializeClientOperationHeader(writer, 1, header_block, token, context.client_name); /// header
            for (size_t i = 1; i < nodes.size(); ++i)
                writeMessage(writer, 2, [&](ProtobufWireWriter & w) { nodes[i].serialize(w); }); /// targets
            writer.writeVarint(4, static_cast<UInt64>(stage)); /// stage
            writer.writeVarint(5, nodes.size()); /// pipelineSize
            writer.writeVarint(6, bytes_acked); /// minBytesRcvd
            writer.writeVarint(7, bytes_sent); /// maxBytesRcvd
            writer.writeVarint(8, latest_generation_stamp); /// latestGenerationStamp
            writeMessage(writer, 9, [&](ProtobufWireWriter & w) /// requestedChecksum: ChecksumProto
            {
                w.writeVarint(1, static_cast<UInt64>(checksum_type)); /// type
                w.writeVarint(2, bytes_per_checksum); /// bytesPerChecksum
            });
            new_connection->sendRequest(DataTransferOp::WriteBlock, request);

            BlockOpResponse response = new_connection->receiveResponse();
            if (response.status != DataTransferStatus::Success)
            {
                /// The address `ip:port` of the datanode that the pipeline could not reach.
                for (size_t i = 0; i < nodes.size() && !response.first_bad_link.empty(); ++i)
                {
                    if (response.first_bad_link == fmt::format("{}:{}", nodes[i].ip_address, nodes[i].xfer_port)
                        || response.first_bad_link == fmt::format("{}:{}", nodes[i].host_name, nodes[i].xfer_port))
                        bad_index = i;
                }
                checkResponse(response, nodes[bad_index.value_or(0)], "set up the pipeline of the " + describe());
            }
            connection = std::move(new_connection);
        }
        catch (...)
        {
            if (!bad_index)
                bad_index = 0;
            throw;
        }
    }

    /// The namenode confirms the new generation stamp of the block and the new datanodes of the pipeline.
    /// The same as `DataStreamer.updatePipeline` in Hadoop.
    void commitNewGenerationStamp(const LocatedBlock & updated) TSA_REQUIRES(mutex)
    {
        ExtendedBlock old_block = block;
        old_block.num_bytes = bytes_acked;
        ExtendedBlock new_block = old_block;
        new_block.generation_stamp = updated.block.generation_stamp;
        context.client.getNameNode().updatePipeline(context.client_name, old_block, new_block, nodes, storage_ids);
        block = new_block;
    }

    void sendPacket(bool last, bool sync_block = false) TSA_REQUIRES(mutex)
    {
        PacketHeader header;
        header.offset_in_block = static_cast<Int64>(buffer_offset);
        header.seqno = context.next_seqno++;
        header.last_packet_in_block = last;
        header.sync_block = sync_block;
        header.data_length = static_cast<Int32>(buffer.size());

        SentPacket packet;
        packet.seqno = header.seqno;
        packet.end = buffer_offset + buffer.size();
        packet.last = last;
        packet.bytes = serializePacket(header, checksum_type, bytes_per_checksum, buffer);
        bytes_sent = std::max(bytes_sent, packet.end);
        buffer_offset = packet.end;
        buffer.clear();
        unacked.push_back(std::move(packet));

        try
        {
            transmit(unacked.back());
            /// After the last acknowledgement of a block, the datanode closes the connection, which is not an error.
            while (!unacked.empty() && connection->hasDataToRead())
                receiveAck();
            while (unacked.size() > MAX_PACKETS_IN_FLIGHT)
                receiveAck();
        }
        catch (...)
        {
            /// Ok: `recover` logs the error, or rethrows it.
            recover();
        }
    }

    void transmit(const SentPacket & packet) TSA_REQUIRES(mutex)
    {
        connection->out().write(packet.bytes.data(), packet.bytes.size());
        connection->out().next();
        last_sent = std::chrono::steady_clock::now();
    }

    /// The same as `DataStreamer.ResponseProcessor.run` in Hadoop.
    void receiveAck() TSA_REQUIRES(mutex)
    {
        PipelineAck ack;
        ack.parse(connection->receiveMessage());
        /// A heartbeat.
        if (ack.seqno == -1) /// `DFSPacket.HEART_BEAT_SEQNO`
            return;
        /// The statuses of the datanodes, in their order. The same as `DataStreamer.ResponseProcessor` in Hadoop: there can be fewer
        /// than the datanodes, as a datanode that lost its downstream connection replies with its status and an error for the next one.
        if (ack.statuses.empty())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Acknowledgement of the packet {} of the {} without statuses", ack.seqno, describe());
        for (size_t i = ack.statuses.size(); i > 0; --i)
        {
            if (ack.statuses[i - 1] != DataTransferStatus::Success)
            {
                bad_index = std::min(i - 1, nodes.size() - 1);
                throw Exception(ErrorCodes::HDFS_ERROR, "HDFS datanode {} returned {} for the packet {} of the {}",
                    nodes[*bad_index].toString(), toString(ack.statuses[i - 1]), ack.seqno, describe());
            }
        }
        /// Without errors, each datanode of the pipeline replied: the datanodes only shorten the list of statuses with an error.
        /// See `BlockReceiver.PacketResponder.sendAckUpstream` in Hadoop.
        if (ack.statuses.size() != nodes.size())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Acknowledgement of the packet {} of the {} has {} statuses for {} datanodes",
                ack.seqno, describe(), ack.statuses.size(), nodes.size());
        if (unacked.empty() || ack.seqno != unacked.front().seqno)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected acknowledgement of the packet {} of the {}, expected {}",
                ack.seqno, describe(), unacked.empty() ? -1 : unacked.front().seqno);
        bytes_acked = unacked.front().end;
        unacked.pop_front();
    }

    void waitForAcks() TSA_REQUIRES(mutex)
    {
        while (!unacked.empty())
        {
            try
            {
                receiveAck();
            }
            catch (...)
            {
                /// Ok: `recover` logs the error, or rethrows it.
                recover();
            }
        }
    }

    /// `ReplaceDatanodeOnFailure.DEFAULT` of Hadoop: with the replication of at least 3, a failed datanode is replaced
    /// if half of the datanodes are left, or if the readers may have seen the data (appended or flushed).
    [[nodiscard]] bool needsReplacement(BlockConstructionStage original_stage) const TSA_REQUIRES(mutex)
    {
        const size_t replication = context.replication;
        return settings.replace_datanode_on_failure && original_stage != BlockConstructionStage::PipelineClose
            && (bytes_acked > 0 || appended) && replication >= 3 && (nodes.size() <= replication / 2 || appended || flushed);
    }

    /// The same as `BlockConstructionStage.getRecoveryStage` in Hadoop.
    [[nodiscard]] BlockConstructionStage recoveryStage() const TSA_REQUIRES(mutex)
    {
        switch (stage)
        {
            case BlockConstructionStage::PipelineSetupAppend: return BlockConstructionStage::PipelineSetupAppendRecovery;
            case BlockConstructionStage::PipelineClose: return BlockConstructionStage::PipelineCloseRecovery;
            default: return BlockConstructionStage::PipelineSetupStreamingRecovery;
        }
    }

    /// Called in a `catch` block: the current exception is the reason.
    /// The same as `DataStreamer.setupPipelineForAppendOrRecovery` in Hadoop.
    void recover() TSA_REQUIRES(mutex)
    {
        if (!context.recover)
            throw;

        const String reason = getCurrentExceptionMessage(false);
        const BlockConstructionStage original_stage = stage;
        while (true)
        {
            const size_t index = bad_index.value_or(0);
            bad_index.reset();
            LOG_WARNING(log, "Removing the datanode {} from the pipeline of the {}: {}", nodes[index].toString(), describe(), reason);
            failed_nodes.push_back(nodes[index]);
            nodes.erase(nodes.begin() + index);
            if (!storage_ids.empty())
                storage_ids.erase(storage_ids.begin() + index);
            if (nodes.empty())
                throw Exception(ErrorCodes::HDFS_ERROR, "All datanodes of the pipeline of the {} are bad, the last error: {}", describe(), reason);

            if (needsReplacement(original_stage))
            {
                try
                {
                    addDatanode();
                }
                catch (...)
                {
                    /// The same as in Hadoop without `best-effort`: if the namenode has no datanode to add, the write fails.
                    /// A failed copy to the new datanode removes it, and the recovery continues.
                    if (!bad_index)
                        throw;
                    LOG_WARNING(log, "Cannot add a datanode to the pipeline of the {}: {}", describe(), getCurrentExceptionMessage(false));
                    continue;
                }
            }

            /// An error of the namenode is not a failure of a datanode, so it fails the write.
            stage = recoveryStage();
            LocatedBlock updated = context.client.getNameNode().updateBlockForPipeline(block, context.client_name);
            /// The same as in Hadoop: the old token may have expired.
            token = updated.token;
            try
            {
                connect(updated.block.generation_stamp);
            }
            catch (...)
            {
                LOG_WARNING(log, "Cannot recover the pipeline of the {}: {}", describe(), getCurrentExceptionMessage(false));
                stage = original_stage;
                continue;
            }
            commitNewGenerationStamp(updated);
            stage = original_stage;

            /// In the stage of closing, the recovery finalizes the block, so the last packet is not needed.
            if (stage == BlockConstructionStage::PipelineClose)
            {
                unacked.clear();
                return;
            }
            try
            {
                for (const auto & packet : unacked)
                    transmit(packet);
                return;
            }
            catch (...)
            {
                LOG_WARNING(log, "Cannot send the packets again to the pipeline of the {}: {}", describe(), getCurrentExceptionMessage(false));
            }
        }
    }

    /// Adds a new datanode to the pipeline, and copies the replica to it from another datanode.
    /// See `DataStreamer.addDatanode2ExistingPipeline` and `DataStreamer.transfer` in Hadoop.
    void addDatanode() TSA_REQUIRES(mutex)
    {
        ExtendedBlock current = block;
        current.num_bytes = bytes_acked;
        LocatedBlock result = context.client.getNameNode().getAdditionalDatanode(
            context.path, current, nodes, storage_ids, failed_nodes, context.client_name, context.file_id);

        std::optional<size_t> new_index;
        for (size_t i = 0; i < result.locations.size(); ++i)
        {
            if (std::find(nodes.begin(), nodes.end(), result.locations[i]) == nodes.end())
                new_index = i;
        }
        if (!new_index || result.locations.size() < 2)
            throw Exception(ErrorCodes::HDFS_ERROR, "The HDFS namenode returned no new datanode for the pipeline of the {}", describe());

        nodes = result.locations;
        storage_ids = result.storage_ids.size() == nodes.size() ? result.storage_ids : VectorWithMemoryTracking<String>{};

        /// `OP_TRANSFER_BLOCK`
        const DatanodeInfo & source = nodes[*new_index > 0 ? *new_index - 1 : 1];
        try
        {
            DataNodeConnection transfer(source, settings.use_datanode_hostname,
                settings.output_connect_timeout, settings.output_read_timeout, settings.output_write_timeout);
            /// `OpTransferBlockProto` of `datatransfer.proto`, the same as `Sender.transferBlock` in Hadoop.
            String request;
            ProtobufWireWriter writer(request);
            serializeClientOperationHeader(writer, 1, current, result.token, context.client_name); /// header
            writeMessage(writer, 2, [&](ProtobufWireWriter & w) { nodes[*new_index].serialize(w); }); /// targets
            transfer.sendRequest(DataTransferOp::TransferBlock, request);
            checkResponse(transfer.receiveResponse(), source, "transfer the " + describe() + " to " + nodes[*new_index].toString());
        }
        catch (...)
        {
            bad_index = new_index;
            throw;
        }
    }

    const PipelineContext context;
    const ClientSettings & settings;
    ExtendedBlock block;
    Token token;
    VectorWithMemoryTracking<DatanodeInfo> nodes;
    VectorWithMemoryTracking<String> storage_ids;
    VectorWithMemoryTracking<DatanodeInfo> failed_nodes;
    /// The heartbeats are sent from another thread.
    std::mutex mutex;
    BlockConstructionStage stage TSA_GUARDED_BY(mutex);

    /// The same as libhdfs3: CRC32C of the chunks of `output.default.chunksize` bytes.
    const ChecksumType checksum_type = ChecksumType::CRC32C;
    UInt32 bytes_per_checksum = 512;
    size_t chunks_per_packet = 1;

    std::unique_ptr<DataNodeConnection> connection TSA_GUARDED_BY(mutex);
    std::optional<size_t> bad_index;

    /// The data that is not sent yet, starting at the offset in the block.
    String buffer;
    UInt64 buffer_offset = 0;
    UInt64 bytes_sent = 0;
    UInt64 bytes_acked = 0;
    bool appended = false;
    bool flushed = false;
    std::chrono::steady_clock::time_point last_sent TSA_GUARDED_BY(mutex) = std::chrono::steady_clock::now();
    DequeWithMemoryTracking<SentPacket> unacked;

    LoggerPtr log;
};

void PipelineRegistry::sendHeartbeats(std::chrono::milliseconds interval)
{
    std::lock_guard lock(mutex);
    for (auto * pipeline : pipelines)
        pipeline->sendHeartbeatIfIdle(interval);
}


class OutputStreamBase : public OutputStream
{
public:
    OutputStreamBase(ClientPtr client_, const String & path_, const String & client_name_, const FileStatus & status)
        : client(std::move(client_))
        , path(path_)
        , client_name(client_name_)
        , file_id(status.file_id)
        , block_size(status.block_size ? status.block_size : client->getSettings().default_block_size)
        , replication(status.replication ? status.replication : client->getSettings().default_replication)
        , log(getLogger("HDFSOutputStream"))
    {
    }

    ~OutputStreamBase() override
    {
        unregister();
    }

    /// The client renews the lease of the file and sends the heartbeats while the stream is registered.
    /// It is called after the stream is created, and the streams unregister in their destructors, before their pipelines are destroyed.
    void registerInClient()
    {
        client->registerOutputStream(*this);
        registered = true;
    }

    void write(const char * data, size_t size) final { run([&] { writeImpl(data, size); }); }
    /// A finished file has no data to sync, and its lease is released.
    void sync() final
    {
        if (!finished)
            run([&] { syncImpl(); });
    }
    void close() final
    {
        if (!finished)
            run([&] { closeImpl(); });
    }

    [[nodiscard]] const String & getClientName() const final { return client_name; }

    void sendHeartbeats(std::chrono::milliseconds interval) final
    {
        if (!failed && !finished)
            pipeline_registry.sendHeartbeats(interval);
    }

protected:
    virtual void writeImpl(const char * data, size_t size) = 0;
    virtual void syncImpl() = 0;
    virtual void closeImpl() = 0;

    void unregister()
    {
        if (registered)
            client->unregisterOutputStream(*this);
        registered = false;
    }

    /// After an error, the state of the pipelines is unknown, so the stream cannot be used, the same as with libhdfs3:
    /// the file is left incomplete, and the namenode closes it after the lease of the stream expires.
    template <typename F>
    void run(F && operation)
    {
        std::lock_guard lock(mutex);
        if (failed)
            throw Exception(ErrorCodes::HDFS_ERROR, "Cannot use the stream of the HDFS file {} after a failed write", path);
        try
        {
            operation();
        }
        catch (...)
        {
            failed = true;
            throw;
        }
    }

    PipelineContext getPipelineContext(bool recover)
    {
        return PipelineContext{*client, path, file_id, replication, block_size, next_seqno, client_name, recover, pipeline_registry};
    }

    /// See `DFSOutputStream.addBlock` in Hadoop.
    LocatedBlock addBlock(const VectorWithMemoryTracking<DatanodeInfo> & excluded)
    {
        /// The namenode does not allocate a new block until the previous one has the minimal number of replicas.
        UInt64 sleep_milliseconds = 100;
        for (size_t attempt = 0;; ++attempt)
        {
            try
            {
                return client->getNameNode().addBlock(path, client_name, previous, excluded, file_id);
            }
            catch (const RemoteException & e)
            {
                if (!e.is("NotReplicatedYetException") || attempt + 1 >= client->getSettings().write_attempts)
                    throw;
                LOG_DEBUG(log, "Waiting for the replication of the previous block of {}", path);
                sleepForMilliseconds(sleep_milliseconds);
                sleep_milliseconds = std::min<UInt64>(sleep_milliseconds * 2, 5000);
            }
        }
    }

    /// The namenode completes the file when its last block has the minimal number of replicas,
    /// which the datanodes report right after they receive it.
    /// See `DFSOutputStream.completeFile` in Hadoop.
    void complete()
    {
        Stopwatch watch;
        UInt64 sleep_milliseconds = 10;
        while (!client->getNameNode().complete(path, client_name, previous, file_id))
        {
            const auto & timeout = client->getSettings().output_close_timeout;
            if (timeout != 0 && watch.elapsedMicroseconds() > static_cast<UInt64>(timeout.totalMicroseconds()))
                throw Exception(ErrorCodes::HDFS_ERROR, "Cannot complete the HDFS file {}: the namenode did not confirm the replication of its last block in {} seconds",
                    path, timeout.totalSeconds());
            sleepForMilliseconds(sleep_milliseconds);
            sleep_milliseconds = std::min<UInt64>(sleep_milliseconds * 2, 400);
        }
        finished = true;
        unregister();
    }

    const ClientPtr client;
    const String path;
    const String client_name;
    const UInt64 file_id;
    const UInt64 block_size;
    const UInt32 replication;
    /// The last finished block, with its length.
    std::optional<ExtendedBlock> previous;
    Int64 next_seqno = 0;
    /// Read by the thread of the heartbeats.
    std::atomic<bool> finished = false;
    std::atomic<bool> failed = false;
    bool registered = false;
    /// The operations of the stream.
    std::mutex mutex;
    /// Outlives the pipelines of the derived streams.
    PipelineRegistry pipeline_registry;
    LoggerPtr log;
};


/// The same as `DFSOutputStream` in Hadoop.
class ReplicatedOutputStream : public OutputStreamBase
{
public:
    ReplicatedOutputStream(ClientPtr client_, const String & path_, const String & client_name_, const FileStatus & status, const std::optional<LocatedBlock> & last_block)
        : OutputStreamBase(std::move(client_), path_, client_name_, status)
    {
        if (last_block)
        {
            if (last_block->block.num_bytes >= block_size)
                throw Exception(ErrorCodes::HDFS_ERROR, "The HDFS namenode returned the full last block of {} for the append", path);
            pipeline = std::make_unique<Pipeline>(getPipelineContext(true), *last_block);
        }
    }

    void writeImpl(const char * data, size_t size) override
    {
        while (size)
        {
            if (!pipeline)
                openBlock();
            const size_t bytes = std::min<UInt64>(size, block_size - pipeline->getBytesInBlock());
            pipeline->write(data, bytes);
            data += bytes;
            size -= bytes;
            if (pipeline->getBytesInBlock() == block_size)
            {
                previous = pipeline->close();
                pipeline.reset();
            }
        }
    }

    ~ReplicatedOutputStream() override
    {
        unregister();
    }

    /// The same as `hsync` in Hadoop: the datanodes write the data to their disks, and the namenode knows the length of the file.
    void syncImpl() override
    {
        /// The last block is finished, but the namenode may not know its length yet. See `DFSOutputStream.flushOrSync`.
        if (!pipeline)
        {
            if (previous)
                client->getNameNode().fsync(path, client_name, file_id, static_cast<Int64>(previous->num_bytes));
            return;
        }
        pipeline->flush(/* sync_block= */ true);
        client->getNameNode().fsync(path, client_name, file_id, static_cast<Int64>(pipeline->getAckedBytes()));
    }

    void closeImpl() override
    {
        if (pipeline)
        {
            previous = pipeline->close();
            pipeline.reset();
        }
        complete();
    }

private:
    /// The same as `DataStreamer.setupPipelineForCreate` in Hadoop.
    void openBlock()
    {
        VectorWithMemoryTracking<DatanodeInfo> excluded;
        String errors;
        for (size_t attempt = 0; attempt < client->getSettings().write_attempts; ++attempt)
        {
            LocatedBlock located = addBlock(excluded);
            std::optional<DatanodeInfo> bad_node;
            try
            {
                pipeline = std::make_unique<Pipeline>(getPipelineContext(true), located, bad_node);
                return;
            }
            catch (const RemoteException &)
            {
                throw;
            }
            catch (...)
            {
                errors += getCurrentExceptionMessage(false) + "; ";
            }
            LOG_WARNING(log, "Cannot set up the pipeline for a new block of {}, excluding {}", path, bad_node ? bad_node->toString() : "nothing");
            client->getNameNode().abandonBlock(located.block, path, client_name, file_id);
            if (bad_node)
                excluded.push_back(*bad_node);
        }
        throw Exception(ErrorCodes::HDFS_ERROR, "Cannot set up the pipeline for a new block of the HDFS file {}: {}", path, errors);
    }

    std::unique_ptr<Pipeline> pipeline;
};


UInt64 getGroupCapacity(UInt64 block_size, UInt64 data_units)
{
    UInt64 capacity = 0;
    if (common::mulOverflow(block_size, data_units, capacity))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid block size {} for {} data units of the erasure coding policy", block_size, data_units);
    return capacity;
}

/// Writes the cells of the data round-robin to the internal blocks of a block group, and the parity cells of every stripe.
/// If up to `parity_units` internal blocks of a group fail, for example, because their datanodes are down, the write
/// continues without them, and the namenode reconstructs them later. A failed internal block is not recovered,
/// so its datanode keeps a replica that is being written, which the namenode ignores for a completed block group.
/// See `DFSStripedOutputStream` in Hadoop.
class StripedOutputStream : public OutputStreamBase
{
public:
    StripedOutputStream(ClientPtr client_, const String & path_, const String & client_name_, const FileStatus & status, const std::optional<LocatedBlock> & last_block)
        : OutputStreamBase(std::move(client_), path_, client_name_, status)
        , policy(*status.ec_policy)
        , coder(createErasureCoder(policy))
        , data_units(policy.data_units)
        , all_units(policy.data_units + policy.parity_units)
        , cell_size(policy.cell_size)
        , group_capacity(getGroupCapacity(block_size, data_units))
        , cells(all_units)
    {
        /// An append starts a new block group after the last one, which the namenode expects as the previous block.
        if (last_block)
            previous = last_block->block;
        if (cell_size % client->getSettings().chunk_size != 0)
            throw Exception(ErrorCodes::HDFS_ERROR, "The cell size {} of the erasure coding policy {} is not a multiple of output.default.chunksize {}",
                cell_size, policy.name, client->getSettings().chunk_size);
    }

    void writeImpl(const char * data, size_t size) override
    {
        while (size)
        {
            if (!group)
                allocateGroup();
            const size_t unit = (bytes_in_group / cell_size) % data_units;
            const size_t bytes = std::min<UInt64>({size, cell_size - cells[unit].size(), group_capacity - bytes_in_group});
            writeToUnit(unit, data, bytes);
            cells[unit].append(data, bytes);
            bytes_in_group += bytes;
            data += bytes;
            size -= bytes;

            if (unit == data_units - 1 && cells[unit].size() == cell_size)
                writeParity();
            if (bytes_in_group == group_capacity)
                finishGroup();
        }
    }

    /// The same as in Hadoop and libhdfs3: the erasure-coded files do not support flushing.
    ~StripedOutputStream() override
    {
        unregister();
    }

    void syncImpl() override {}

    void closeImpl() override
    {
        if (group)
            finishGroup();
        complete();
    }

private:
    /// See `DFSStripedOutputStream.allocateNewBlock` in Hadoop.
    void allocateGroup()
    {
        group = addBlock({});
        if (group->block_indices.size() != group->locations.size())
            throw Exception(ErrorCodes::HDFS_ERROR, "The HDFS namenode returned a block group of {} without the indices of the internal blocks", path);
        pipelines.clear();
        pipelines.resize(all_units);
        skipped.assign(all_units, false);
        bytes_in_group = 0;
    }

    /// Returns nullptr for an internal block that is skipped: a parity block without a datanode (with fewer datanodes
    /// than units, the namenode allocates fewer parity blocks, the same as in Hadoop), or a block with a failed pipeline.
    Pipeline * getPipeline(size_t index)
    {
        if (pipelines[index] || skipped[index])
            return pipelines[index].get();

        for (size_t i = 0; i < group->locations.size(); ++i)
        {
            if (group->block_indices[i] != index)
                continue;
            /// The same as `StripedBlockUtil.constructInternalBlock` in Hadoop.
            LocatedBlock internal;
            internal.block = group->block;
            internal.block.block_id = group->block.block_id + index;
            internal.offset = group->offset;
            internal.locations = {group->locations[i]};
            internal.token = i < group->block_tokens.size() ? group->block_tokens[i] : group->token;
            if (i < group->storage_ids.size())
                internal.storage_ids = {group->storage_ids[i]};
            std::optional<DatanodeInfo> bad_node;
            try
            {
                pipelines[index] = std::make_unique<Pipeline>(getPipelineContext(false), internal, bad_node);
            }
            catch (...)
            {
                skip(index, getCurrentExceptionMessage(false));
            }
            return pipelines[index].get();
        }
        if (index >= data_units)
        {
            skip(index, "the namenode allocated no datanode for it");
            return nullptr;
        }
        throw Exception(ErrorCodes::HDFS_ERROR, "The HDFS namenode allocated no datanode for the internal block {} of the block group {} of {}",
            index, group->block.block_id, path);
    }

    void writeToUnit(size_t index, const char * data, size_t size)
    {
        auto * pipeline = getPipeline(index);
        if (!pipeline)
            return;
        try
        {
            pipeline->write(data, size);
        }
        catch (...)
        {
            /// Ok: `failUnit` logs the error, or throws if too many units failed.
            failUnit(index);
        }
    }

    /// Called in a `catch` block.
    void failUnit(size_t index)
    {
        const String reason = getCurrentExceptionMessage(false);
        pipelines[index].reset();
        skip(index, reason);
    }

    void skip(size_t index, const String & reason)
    {
        const size_t count = std::count(skipped.begin(), skipped.end(), true) + 1;
        if (count > all_units - data_units)
            throw Exception(ErrorCodes::HDFS_ERROR, "Cannot write the internal block {} of the block group {} of the HDFS file {}, "
                "and {} internal blocks failed, more than the {} parity blocks: {}", index, group->block.block_id, path, count, all_units - data_units, reason);
        LOG_WARNING(log, "Skipping the internal block {} of the block group {} of the HDFS file {}: {}", index, group->block.block_id, path, reason);
        skipped[index] = true;
    }

    /// Computes the parity of the stripe from its data cells, which are padded with zeros to the size of the first one.
    /// See `DFSStripedOutputStream.writeParityCells` in Hadoop.
    void writeParity()
    {
        const size_t size = cells[0].size();
        VectorWithMemoryTracking<const UInt8 *> data(data_units);
        for (size_t i = 0; i < data_units; ++i)
        {
            cells[i].resize(size, '\0');
            data[i] = reinterpret_cast<const UInt8 *>(cells[i].data());
        }
        VectorWithMemoryTracking<UInt8 *> parity(all_units - data_units);
        for (size_t i = data_units; i < all_units; ++i)
        {
            cells[i].assign(size, '\0');
            parity[i - data_units] = reinterpret_cast<UInt8 *>(cells[i].data());
        }
        coder->encode(data, parity, size);
        for (size_t i = data_units; i < all_units; ++i)
            writeToUnit(i, cells[i].data(), size);
        for (auto & cell : cells)
            cell.clear();
    }

    void finishGroup()
    {
        if (!cells[0].empty())
            writeParity();
        for (size_t i = 0; i < pipelines.size(); ++i)
        {
            if (!pipelines[i])
                continue;
            try
            {
                pipelines[i]->close();
            }
            catch (...)
            {
                /// Ok: `failUnit` logs the error, or throws if too many units failed.
                failUnit(i);
            }
        }
        pipelines.clear();
        previous = group->block;
        previous->num_bytes = bytes_in_group;
        group.reset();
        bytes_in_group = 0;
    }

    const ErasureCodingPolicy policy;
    const std::unique_ptr<ErasureCoder> coder;
    const size_t data_units;
    const size_t all_units;
    const UInt64 cell_size;
    const UInt64 group_capacity;

    std::optional<LocatedBlock> group;
    UInt64 bytes_in_group = 0;
    VectorWithMemoryTracking<std::unique_ptr<Pipeline>> pipelines;
    VectorWithMemoryTracking<bool> skipped;
    /// The cells of the current stripe: the data cells, then the parity cells.
    VectorWithMemoryTracking<StringWithMemoryTracking> cells;
};

}


std::unique_ptr<OutputStream> createOutputStream(ClientPtr client, const String & path, const String & client_name, const FileStatus & status, std::optional<LocatedBlock> last_block)
{
    std::unique_ptr<OutputStreamBase> stream;
    if (status.ec_policy && status.ec_policy->isErasureCoded())
        stream = std::make_unique<StripedOutputStream>(std::move(client), path, client_name, status, last_block);
    else
        stream = std::make_unique<ReplicatedOutputStream>(std::move(client), path, client_name, status, last_block);
    stream->registerInClient();
    return stream;
}

}

}
