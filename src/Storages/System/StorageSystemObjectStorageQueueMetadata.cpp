#include <Storages/System/StorageSystemObjectStorageQueueMetadata.h>
#include <Storages/System/SystemTableSourceRegistry.h>


#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueIFileMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueMetadata.h>
#include <Storages/StreamingStorageRegistry.h>
#include <Storages/VirtualColumnUtils.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/ZooKeeper/ZooKeeperWithFaultInjection.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

template <ObjectStorageType type>
ColumnsDescription StorageSystemObjectStorageQueueMetadata<type>::getColumnsDescription()
{
    auto map_string_string = make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeString>());
    return ColumnsDescription
    {
        {"zookeeper_path", make_intrusive<DataTypeString>(),
            "Path in zookeeper to metadata. For a queue on an auxiliary zookeeper this is the factory key `<zookeeper_name>:<path>`, not the raw keeper path."},
        {"processed_nodes_count", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
            "Number of nodes in the `processed` directory in keeper. Only set for `unordered` mode: in `ordered` mode there are no per-file processed nodes (see `processed_path` instead), so the value is NULL."},
        {"processing_nodes_count", make_intrusive<DataTypeUInt64>(), "Number of nodes in the `processing` directory in keeper"},
        {"failed_nodes_count", make_intrusive<DataTypeUInt64>(), "Number of nodes in the `failed` directory in keeper"},
        {"processed_nodes", map_string_string,
            "Contents (node name -> node data) of the `processed` directory in keeper. Only filled for `unordered` mode. Fetched only when this column is selected."},
        {"processing_nodes", map_string_string, "Contents (node name -> node data) of the `processing` directory in keeper. Fetched only when this column is selected."},
        {"failed_nodes", map_string_string, "Contents (node name -> node data) of the `failed` directory in keeper. Fetched only when this column is selected."},
        {"processed_path", map_string_string,
            "Last processed path per processed pointer in keeper (relative pointer path -> last processed file path). Only filled for `ordered` mode, where it covers the single, per-bucket and per-partition pointers. Fetched only when this column is selected."},
    };
}

template <ObjectStorageType type>
StorageSystemObjectStorageQueueMetadata<type>::StorageSystemObjectStorageQueueMetadata(const StorageID & table_id_)
    : IStorageSystemOneBlock(table_id_, getColumnsDescription())
{
}

template <ObjectStorageType type>
Block StorageSystemObjectStorageQueueMetadata<type>::getFilterSampleBlock() const
{
    return {{{}, make_intrusive<DataTypeString>(), "zookeeper_path"}};
}

namespace
{

/// A keeper directory rendered as (node name -> node data) pairs.
using NodeContents = std::vector<std::pair<String, String>>;

void insertMap(IColumn & column, const NodeContents & contents)
{
    auto & column_map = assert_cast<ColumnMap &>(column);
    auto & offsets = column_map.getNestedColumn().getOffsets();
    auto & tuple_column = column_map.getNestedData();
    auto & key_column = tuple_column.getColumn(0);
    auto & value_column = tuple_column.getColumn(1);

    for (const auto & [name, data] : contents)
    {
        key_column.insert(name);
        value_column.insert(data);
    }
    offsets.push_back(offsets.back() + contents.size());
}

/// Read the data of `paths` in batches, to avoid building a single huge
/// multiread request that could exceed keeper limits. `ZNONODE` is benign (a
/// node may have been removed between listing and reading it) and leaves the
/// entry unset; any other error is thrown so the metadata never looks
/// incomplete.
std::vector<std::optional<std::string>> readNodeDataBatched(
    const ObjectStorageQueueMetadata & metadata,
    ZooKeeperRetriesControl & zk_retries,
    size_t batch_size,
    const std::vector<std::string> & paths)
{
    std::vector<std::optional<std::string>> data(paths.size());
    for (size_t offset = 0; offset < paths.size(); offset += batch_size)
    {
        const std::vector<std::string> batch(
            paths.begin() + offset,
            paths.begin() + std::min(offset + batch_size, paths.size()));

        zkutil::ZooKeeper::MultiTryGetResponse responses;
        zk_retries.resetFailures();
        zk_retries.retryLoop([&] { responses = metadata.getZooKeeper()->tryGet(batch); });

        if (responses.size() != batch.size())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Got {} responses for {} requested paths",
                responses.size(), batch.size());

        for (size_t i = 0; i < batch.size(); ++i)
        {
            if (responses[i].error == Coordination::Error::ZOK)
                data[offset + i] = responses[i].data;
            else if (responses[i].error != Coordination::Error::ZNONODE)
                throw zkutil::KeeperException::fromPath(responses[i].error, batch[i]);
        }
    }
    return data;
}

/// Read a `processed`/`processing`/`failed` directory of per-file nodes. When only
/// the count is needed, reading the stat is enough; the children are listed and
/// fetched only when the contents are requested.
///
/// These directories are mandatory: they are created up front by
/// `ObjectStorageQueueUnorderedFileMetadata::getMetadataPaths` and
/// `ObjectStorageQueueOrderedFileMetadata::getMetadataPaths` (which omits only
/// the ordered-mode `processed` pointers, read by `readProcessedPointers`). A
/// missing one means the queue metadata layout in Keeper is broken and the
/// queue will start failing its own updates, so it is reported as an error
/// instead of an empty directory - otherwise this table would make a broken queue
/// look healthy.
void readFolder(
    const ObjectStorageQueueMetadata & metadata,
    ZooKeeperRetriesControl & zk_retries,
    size_t batch_size,
    const String & base_path,
    const std::string & folder,
    bool need_count,
    bool need_contents,
    UInt64 & count_out,
    NodeContents & contents_out)
{
    if (!need_count && !need_contents)
        return;

    const std::string folder_path = zkutil::joinZooKeeperPath(base_path, folder);
    if (!need_contents)
    {
        Coordination::Stat stat;
        bool exists = false;
        zk_retries.resetFailures();
        zk_retries.retryLoop([&] { exists = metadata.getZooKeeper()->exists(folder_path, &stat); });
        if (!exists)
            throw zkutil::KeeperException::fromPath(Coordination::Error::ZNONODE, folder_path);
        count_out = stat.numChildren;
        return;
    }

    Strings nodes;
    zk_retries.resetFailures();
    zk_retries.retryLoop([&] { nodes = metadata.getZooKeeper()->getChildren(folder_path); });

    count_out = nodes.size();

    std::vector<std::string> node_paths;
    node_paths.reserve(nodes.size());
    for (const auto & node : nodes)
        node_paths.push_back(zkutil::joinZooKeeperPath(base_path, folder, node));

    const auto data = readNodeDataBatched(metadata, zk_retries, batch_size, node_paths);

    contents_out.reserve(nodes.size());
    for (size_t i = 0; i < nodes.size(); ++i)
    {
        if (data[i].has_value())
            contents_out.emplace_back(nodes[i], *data[i]);
    }
}

/// In ordered mode the `processed` directory is not a set of per-file nodes but a
/// compact "last processed" pointer. It can be a single node, one per bucket
/// (buckets > 1), or one per partition (HIVE/REGEX) - and any combination of
/// the two. Collect them all as (relative pointer path -> last processed file
/// path).
///
/// Unlike the directories read by `readFolder`, these roots are deliberately not
/// created up front (see the comment in
/// `ObjectStorageQueueOrderedFileMetadata::getMetadataPaths`) - they appear
/// only once something is processed, so `ZNONODE` here is expected and means
/// "nothing processed yet", not a broken layout.
NodeContents readProcessedPointers(
    const ObjectStorageQueueMetadata & metadata,
    ZooKeeperRetriesControl & zk_retries,
    size_t batch_size,
    const String & base_path)
{
    std::vector<std::string> roots;
    if (metadata.useBucketsForProcessing())
    {
        for (size_t bucket = 0; bucket < metadata.getBucketsNum(); ++bucket)
            roots.push_back(zkutil::joinZooKeeperPath(base_path, "buckets", toString(bucket), "processed"));
    }
    else
    {
        roots.push_back(zkutil::joinZooKeeperPath(base_path, "processed"));
    }

    std::vector<std::string> leaf_paths;
    /// Whether `leaf_paths[i]` stores `NodeMetadata` JSON (root and per-bucket
    /// pointers) or a raw file path (per-partition children).
    std::vector<UInt8> leaf_is_node_metadata;
    const bool partitioned = metadata.getPartitioningMode() != ObjectStorageQueuePartitioningMode::NONE;
    if (!partitioned)
    {
        leaf_paths = std::move(roots);
        leaf_is_node_metadata.assign(leaf_paths.size(), 1);
    }
    else
    {
        /// Even with partitioning, each root node itself holds a `NodeMetadata`
        /// pointer and may carry it before any partition child exists (e.g. for
        /// `last_processed_path`), so read both the root and its per-partition
        /// children.
        for (const auto & root : roots)
        {
            Strings partitions;
            Coordination::Error code = Coordination::Error::ZOK;
            zk_retries.resetFailures();
            zk_retries.retryLoop([&] { code = metadata.getZooKeeper()->tryGetChildren(root, partitions); });
            if (code == Coordination::Error::ZNONODE)
                continue;
            if (code != Coordination::Error::ZOK)
                throw zkutil::KeeperException::fromPath(code, root);

            leaf_paths.push_back(root);
            leaf_is_node_metadata.push_back(1);
            for (const auto & partition : partitions)
            {
                leaf_paths.push_back(zkutil::joinZooKeeperPath(root, partition));
                leaf_is_node_metadata.push_back(0);
            }
        }
    }

    if (leaf_paths.empty())
        return {};

    const auto data = readNodeDataBatched(metadata, zk_retries, batch_size, leaf_paths);

    NodeContents result;
    result.reserve(leaf_paths.size());
    for (size_t i = 0; i < leaf_paths.size(); ++i)
    {
        if (!data[i].has_value() || data[i]->empty())
            continue;
        std::string file_path = leaf_is_node_metadata[i]
            ? ObjectStorageQueueIFileMetadata::NodeMetadata::fromString(*data[i]).file_path
            : *data[i];
        /// Every `leaf_paths[i]` was built by appending to `base_path`, so the key is whatever
        /// follows it - computed in Keeper-path string space, since these are znode paths.
        std::string_view key = leaf_paths[i];
        chassert(key.starts_with(base_path));
        key.remove_prefix(base_path.size());
        while (key.starts_with('/'))
            key.remove_prefix(1);
        result.emplace_back(String(key), std::move(file_path));
    }
    return result;
}

}

template <ObjectStorageType type>
void StorageSystemObjectStorageQueueMetadata<type>::fillData(
    MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node * predicate, std::vector<UInt8> columns_mask) const
{
    /// Source column indexes.
    enum Column : size_t
    {
        ZOOKEEPER_PATH = 0,
        PROCESSED_NODES_COUNT,
        PROCESSING_NODES_COUNT,
        FAILED_NODES_COUNT,
        PROCESSED_NODES,
        PROCESSING_NODES,
        FAILED_NODES,
        PROCESSED_PATH,
    };

    auto log = getLogger(name);

    const auto snapshot = ObjectStorageQueueMetadataFactory::instance().getAll();

    /// Push the `zookeeper_path` filter down before doing any Keeper I/O, so a
    /// targeted query does not probe (and potentially fail on) unrelated queues -
    /// e.g. `WHERE zookeeper_path = '/healthy'` must not touch a broken one.
    MutableColumnPtr zookeeper_path_col = ColumnString::create();
    for (const auto & [zookeeper_path, metadata] : snapshot)
    {
        if (type == metadata->getType())
            zookeeper_path_col->insert(zookeeper_path);
    }

    Block filtered_block{{std::move(zookeeper_path_col), make_intrusive<DataTypeString>(), "zookeeper_path"}};
    VirtualColumnUtils::filterBlockWithPredicate(predicate, filtered_block, context);
    if (!filtered_block.rows())
        return;
    const ColumnPtr filtered_paths = filtered_block.getByName("zookeeper_path").column;

    /// All Keeper requests below must run with a component set, otherwise
    /// `Coordination::ZooKeeper::pushRequest` throws a logical error.
    auto component_guard = Coordination::setCurrentComponent("StorageSystemObjectStorageQueueMetadata::fillData");

    for (size_t row = 0; row < filtered_paths->size(); ++row)
    {
        const auto zookeeper_path = (*filtered_paths)[row].safeGet<String>();
        const auto & metadata = snapshot.at(zookeeper_path);

        /// `zookeeper_path` is the factory key, which for auxiliary Keepers is
        /// prefixed with "<keeper>:". It is used only for display. Keeper reads
        /// must use the raw path returned by `getPath`; the client returned by
        /// `getZooKeeper` is already bound to the right Keeper.
        const String base_path = metadata->getPath();
        const bool unordered = metadata->getTableMetadata().mode == "unordered";
        /// `exclusive` mode keeps the state of files only in memory, so it has no directories in keeper.
        const bool exclusive = metadata->getTableMetadata().mode == "exclusive";
        const size_t batch_size = std::max<size_t>(1, metadata->getKeeperMultireadBatchSize());

        auto zk_retries = ObjectStorageQueueMetadata::getKeeperRetriesControl(log);

        UInt64 processed_count = 0;
        UInt64 processing_count = 0;
        UInt64 failed_count = 0;
        NodeContents processed_contents;
        NodeContents processing_contents;
        NodeContents failed_contents;
        NodeContents processed_path;

        try
        {
            if (!exclusive)
            {
                readFolder(*metadata, zk_retries, batch_size, base_path, "processing",
                           columns_mask[PROCESSING_NODES_COUNT], columns_mask[PROCESSING_NODES], processing_count, processing_contents);
                readFolder(*metadata, zk_retries, batch_size, base_path, "failed",
                           columns_mask[FAILED_NODES_COUNT], columns_mask[FAILED_NODES], failed_count, failed_contents);
                if (unordered)
                    readFolder(*metadata, zk_retries, batch_size, base_path, "processed",
                               columns_mask[PROCESSED_NODES_COUNT], columns_mask[PROCESSED_NODES], processed_count, processed_contents);
                else if (columns_mask[PROCESSED_PATH])
                    processed_path = readProcessedPointers(*metadata, zk_retries, batch_size, base_path);
            }
        }
        catch (const Coordination::Exception &)
        {
            /// The queue may have been dropped concurrently after the factory
            /// snapshot was taken; its Keeper nodes then disappear as part of the
            /// normal drop, which `readFolder` reports as missing metadata. Skip
            /// such a row - but a still-registered queue with missing nodes is
            /// genuinely broken, so keep surfacing the error for it. No result
            /// column has been written yet at this point, so skipping is safe.
            if (ObjectStorageQueueMetadataFactory::instance().isRegistered(zookeeper_path))
                throw;
            continue;
        }

        size_t src_index = 0;
        size_t res_index = 0;

        if (columns_mask[src_index])
        {
            res_columns[res_index]->insert(zookeeper_path);
            ++res_index;
        }
        ++src_index;

        /// processed_nodes_count is only meaningful in unordered mode.
        if (columns_mask[src_index])
        {
            if (unordered)
            {
                res_columns[res_index]->insert(processed_count);
                ++res_index;
            }
            else
            {
                res_columns[res_index]->insertDefault();
                ++res_index;
            }
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            res_columns[res_index]->insert(processing_count);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            res_columns[res_index]->insert(failed_count);
            ++res_index;
        }
        ++src_index;

        if (columns_mask[src_index])
        {
            insertMap(*res_columns[res_index], processed_contents);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            insertMap(*res_columns[res_index], processing_contents);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            insertMap(*res_columns[res_index], failed_contents);
            ++res_index;
        }
        ++src_index;

        if (columns_mask[src_index])
        {
            insertMap(*res_columns[res_index], processed_path);
            ++res_index;
        }
        ++src_index;
    }
}

template class StorageSystemObjectStorageQueueMetadata<ObjectStorageType::S3>;
template class StorageSystemObjectStorageQueueMetadata<ObjectStorageType::Azure>;

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemObjectStorageQueueMetadata<ObjectStorageType::Azure>) }
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemObjectStorageQueueMetadata<ObjectStorageType::S3>) }
