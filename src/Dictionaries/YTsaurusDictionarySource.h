#pragma once

#include "config.h"
#include <QueryPipeline/BlockIO.h>


#if USE_YTSAURUS
#include <Dictionaries/DictionaryStructure.h>
#include <Dictionaries/IDictionarySource.h>
#include <Storages/YTsaurus/StorageYTsaurus.h>
#include <Core/YTsaurus/YTsaurusClient.h>

#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

class YTsarususDictionarySource final : public IDictionarySource
{
public:
    YTsarususDictionarySource(
        ContextPtr context_,
        const DictionaryStructure & dict_struct_,
        std::shared_ptr<YTsaurusStorageConfiguration> configuration_,
        const Block & sample_block_,
        const String & name);

    YTsarususDictionarySource(const YTsarususDictionarySource & other);

    ~YTsarususDictionarySource() override;

    BlockIO loadAll() override;

    BlockIO loadUpdatedAll() override
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method loadUpdatedAll is unsupported for YTsarususDictionarySource");
    }

    [[nodiscard]] bool supportsSelectiveLoad() const override;

    BlockIO loadIds(const VectorWithMemoryTracking<UInt64> & ids) override;

    BlockIO loadKeys(const Columns & key_columns, const VectorWithMemoryTracking<size_t> & requested_rows) override;

    [[nodiscard]] bool isModified() const override { return true; }

    /// Not yet supported
    [[nodiscard]] bool hasUpdateField() const override { return false; }

    [[nodiscard]] DictionarySourcePtr clone() const override { return std::make_shared<YTsarususDictionarySource>(*this); }

    [[nodiscard]] std::string toString() const override;

private:
    ContextPtr context;
    const DictionaryStructure dict_struct;
    const std::shared_ptr<YTsaurusStorageConfiguration> configuration;
    SharedHeader sample_block;
    YTsaurusClientPtr client;
    const ThrottlerPtr lookup_throttler;
    const String name;
};

}
#endif
