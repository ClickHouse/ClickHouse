#pragma once

#include <Storages/IStorage.h>
#include <Common/MapWithMemoryTracking.h>

namespace DB
{

/// Immutable SQL/PGQ mapping. Vertices and edges stay in the source tables and are read as the invoker.
class StoragePropertyGraph final : public IStorage
{
public:
    struct Endpoint
    {
        String vertex;
        Names key;
    };

    struct Element
    {
        String database;
        String table;
        String label;
        Names key;
        std::optional<Names> properties;
        Endpoint source;
        Endpoint destination;

        [[nodiscard]] bool isEdge() const { return !source.vertex.empty(); }
    };

    using Elements = MapWithMemoryTracking<String, Element>;
    static void checkEnabled(const ContextPtr & context);
    StoragePropertyGraph(const StorageID & id, Elements elements_, bool trusted_);
    [[nodiscard]] String getName() const override { return "PropertyGraph"; }
    [[nodiscard]] bool supportsTruncate() const override { return false; }
    [[nodiscard]] const Elements & getElements() const { return elements; }
    [[nodiscard]] bool isTrusted() const { return trusted; }

private:
    const Elements elements;
    const bool trusted;
};

}
