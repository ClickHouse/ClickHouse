#pragma once

#include <Core/Block.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/MMDB/MMDBSource.h>

#include <maxminddb.h>

#include <functional>
#include <string_view>

namespace DB
{
/// A generation owns both the mapping and, for remote sources, its immutable cache file.
class MMDBGeneration
{
public:
    static constexpr auto metadata_column_name = "_mmdb_metadata";
    static DataTypePtr getMetadataType();
    static bool isMetadataColumn(std::string_view name);

    explicit MMDBGeneration(std::unique_ptr<MMDBFile> file_);
    ~MMDBGeneration();
    MMDBGeneration(const MMDBGeneration &) = delete;
    MMDBGeneration & operator=(const MMDBGeneration &) = delete;

    ColumnsDescription inferSchema() const;
    void validateSchema(const ColumnsDescription & columns) const;

    const MMDB_s & database() const { return mmdb; }
    const MMDBFile & sourceFile() const { return *file; }
    ColumnPtr getMetadataColumn(const String & name) const;

private:
    void forEachRecord(const std::function<void(MMDB_entry_s)> & visitor) const;

    std::unique_ptr<MMDBFile> file;
    MMDB_s mmdb{};
    ColumnPtr metadata_column;
};

/// Prepared once per stream, with paths pointing at its own stable strings.
class MMDBColumnDecoder
{
public:
    explicit MMDBColumnDecoder(const NamesAndTypesList & columns);
    ~MMDBColumnDecoder();
    void startBlock(size_t rows);
    void append(MMDB_entry_s entry, MutableColumns & columns);
    Block sampleBlock() const;

private:
    struct Column;
    std::vector<std::unique_ptr<Column>> projections;

};

using MMDBGenerationPtr = std::shared_ptr<const MMDBGeneration>;
}
