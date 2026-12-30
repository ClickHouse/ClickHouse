#include <Server/HTTPPathHints.h>

#include <Common/StringUtils.h>
#include <base/find_symbols.h>

namespace DB
{

void HTTPPathHints::add(const String & http_path)
{
    http_paths.push_back(http_path);
}

VectorWithMemoryTracking<String> HTTPPathHints::getAllRegisteredNames() const
{
    if (!dynamic_paths_getter)
        return http_paths;

    VectorWithMemoryTracking<String> names = http_paths;
    auto dynamic_paths = dynamic_paths_getter();
    names.insert(names.end(), std::make_move_iterator(dynamic_paths.begin()), std::make_move_iterator(dynamic_paths.end()));
    return names;
}

VectorWithMemoryTracking<String> HTTPPathHints::getHintsForPath(const String & request_uri, const String & name) const
{
    const String path_only(request_uri.data(), find_first_symbols<'?', '#'>(request_uri.data(), request_uri.data() + request_uri.size()));

    auto names = getAllRegisteredNames();
    std::erase_if(names, [&](const String & registered)
    {
        return registered == path_only
            || std::ranges::any_of(registered, [](char c) { return c == '?' || c == '#' || isWhitespaceASCII(c); });
    });
    return getHints(name.empty() ? path_only : name, names);
}

}
