#pragma once

#include <Columns/IColumn.h>
#include <Common/HashTable/HashMap.h>
#include <Common/Arena.h>
#include <absl/container/flat_hash_map.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/IPartitionStrategy.h>


namespace DB
{

class FormatEncodingRunner;
using FormatEncodingRunnerPtr = std::shared_ptr<FormatEncodingRunner>;

class PartitionedSink : public SinkToStorage
{
public:
    static constexpr auto PARTITION_ID_WILDCARD = "{_partition_id}";

    PartitionedSink(
        std::shared_ptr<IPartitionStrategy> partition_strategy_,
        ContextPtr context_,
        SharedHeader source_header_);

    ~PartitionedSink() override;

    String getName() const override { return "PartitionedSink"; }

    void consume(Chunk & chunk) override;

    void onException(std::exception_ptr exception) override;

    void onFinish() override;

    virtual SinkPtr createSinkForPartition(const String & partition_id) = 0;

    static void validatePartitionKey(const String & str, bool allow_slash);

    static String replaceWildcards(const String & haystack, const String & partition_id);

protected:
    std::shared_ptr<IPartitionStrategy> partition_strategy;
    /// One for all the partitions, so that their files share the threads.
    FormatEncodingRunnerPtr encoding_runner;

private:
    ContextPtr context;
    SharedHeader source_header;
    IPartitionStrategy::PartitionExpressionActionsAndColumnName partition_key_actions;

    absl::flat_hash_map<std::string_view, SinkPtr> partition_id_to_sink;
    HashMapWithSavedHash<std::string_view, size_t> partition_id_to_chunk_index;
    IColumn::Selector chunk_row_index_to_partition_index;
    Arena partition_keys_arena;

    SinkPtr getSinkForPartitionKey(std::string_view partition_key);
};

}
