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

    /// Hints for a request that no handler took: for its path (`request_uri` without the query string and the fragment),
    /// or for `name` as it is when `name` is not empty. A registered path equal to the requested path, or with `?`, `#`
    /// or whitespace (no request path contains them), is never suggested.
    [[nodiscard]] VectorWithMemoryTracking<String> getHintsForPath(const String & request_uri, const String & name = {}) const;

private:
    VectorWithMemoryTracking<String> http_paths;
    DynamicPathsGetter dynamic_paths_getter;
};

using HTTPPathHintsPtr = std::shared_ptr<HTTPPathHints>;

}
