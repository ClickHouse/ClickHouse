#pragma once

#include <base/types.h>

#include <Common/NamePrompter.h>

#include <functional>

namespace DB
{

class HTTPPathHints : public IHints<>
{
public:
    using DynamicPathsGetter = std::function<VectorWithMemoryTracking<String>()>;

    [[nodiscard]] VectorWithMemoryTracking<String> getAllRegisteredNames() const override;
    void add(const String & http_path);

    /// Paths that can change while the server runs. Set once, before the listener serves requests.
    void setDynamicPathsGetter(DynamicPathsGetter getter) { dynamic_paths_getter = std::move(getter); }

    /// Hints for a request no handler took: for the path of `request_uri` (no query string or fragment), or for `name` if set.
    /// Never suggests the requested path itself or a path with `?`, `#` or whitespace, which no request path contains.
    [[nodiscard]] VectorWithMemoryTracking<String> getHintsForPath(const String & request_uri, const String & name = {}) const;

private:
    VectorWithMemoryTracking<String> http_paths;
    DynamicPathsGetter dynamic_paths_getter;
};

using HTTPPathHintsPtr = std::shared_ptr<HTTPPathHints>;

}
