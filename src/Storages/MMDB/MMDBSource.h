#pragma once

#include <Core/Types.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>

#include <memory>

namespace DB
{
struct MMDBSettings;
struct StorageID;

struct MMDBFile
{
    String path;
    String version;

    MMDBFile();
    ~MMDBFile();
};

/// File metadata and mapping are pinned by each reader generation.
class MMDBSource : public WithContext
{
public:
    MMDBSource(ASTs & arguments, ContextPtr context_, const StorageID & table_id, bool check_access);
    ~MMDBSource();

    /// A null result means the file version has not changed.
    std::unique_ptr<MMDBFile> load(const String & current_version, const MMDBSettings & settings) const;
    void checkVersion(const MMDBFile & file) const;

private:
    String local_path;
};
}
