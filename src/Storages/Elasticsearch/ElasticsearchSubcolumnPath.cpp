#include <Storages/Elasticsearch/ElasticsearchSubcolumnPath.h>
#include <DataTypes/DataTypeObject.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <Common/StringUtils.h>
#include <Common/assert_cast.h>
#include <boost/algorithm/string/replace.hpp>

#include <algorithm>
#include <ranges>

namespace DB
{

namespace
{

bool isPlainKeyCharacter(char c)
{
    return isWordCharASCII(c) || c == '-' || c == '@' || c == '%';
}

bool isPlainKey(std::string_view key)
{
    return !key.empty() && std::ranges::all_of(key, isPlainKeyCharacter);
}

bool hasOnlyPlainKeys(std::string_view path)
{
    return std::ranges::all_of(std::views::split(path, '.'), [](auto && key) { return isPlainKey(std::string_view(key.begin(), key.end())); });
}

std::optional<String> findEnclosingTypedPath(const DataTypeObject & type, const String & path)
{
    std::optional<String> enclosing_typed_path;
    for (const auto & [typed_path, _] : type.getTypedPaths())
    {
        bool is_inside = path.size() > typed_path.size() && path.starts_with(typed_path) && path[typed_path.size()] == '.';
        if (is_inside && (!enclosing_typed_path || typed_path.size() < enclosing_typed_path->size()))
            enclosing_typed_path = typed_path;
    }
    return enclosing_typed_path;
}

}

std::optional<ElasticsearchSubcolumnPath> tryParseElasticsearchSubcolumnPath(const NameAndTypePair & column)
{
    if (!column.isSubcolumn())
        return std::nullopt;

    String path = column.getSubcolumnName();
    auto kind = ElasticsearchSubcolumnPath::Kind::Path;

    if (path.size() >= 2 && path[1] == '`'
        && (path[0] == DataTypeObject::SUB_OBJECT_SUBCOLUMN_PREFIX || path[0] == DataTypeObject::COMBINED_SUBCOLUMN_PREFIX))
    {
        ReadBufferFromMemory buf(std::string_view(path).substr(1));
        String first_element;
        if (!tryReadBackQuotedString(first_element, buf))
            return std::nullopt;
        path = first_element + String(buf.position(), buf.available());
        kind = ElasticsearchSubcolumnPath::Kind::SubObject;
    }

    if (path.starts_with(":`"))
        return std::nullopt;

    if (auto pos = path.find(".:`"); pos != String::npos)
    {
        path.resize(pos);
        if (kind == ElasticsearchSubcolumnPath::Kind::Path)
            kind = ElasticsearchSubcolumnPath::Kind::TypedSubcolumn;
    }

    if (path.empty() || path.contains('`'))
        return std::nullopt;

    return ElasticsearchSubcolumnPath{.path = std::move(path), .kind = kind};
}

std::optional<String> tryGetElasticsearchSourcePath(const NameAndTypePair & column, bool escape_dots_in_keys)
{
    auto parsed = tryParseElasticsearchSubcolumnPath(column);
    if (!parsed)
        return std::nullopt;

    if (escape_dots_in_keys && parsed->path.contains("%2E"))
        return std::nullopt;

    if (!hasOnlyPlainKeys(parsed->path))
        return std::nullopt;

    const auto & type = assert_cast<const DataTypeObject &>(*column.getTypeInStorage());
    if (type.getTypedPaths().contains(parsed->path))
        return std::move(parsed->path);

    if (auto enclosing_typed_path = findEnclosingTypedPath(type, parsed->path))
        return enclosing_typed_path;

    return std::move(parsed->path);
}

std::optional<ElasticsearchSubcolumnPath> tryGetElasticsearchFilterPath(const NameAndTypePair & column, bool escape_dots_in_keys)
{
    auto parsed = tryParseElasticsearchSubcolumnPath(column);
    if (!parsed || parsed->kind == ElasticsearchSubcolumnPath::Kind::SubObject)
        return std::nullopt;

    const auto & type = assert_cast<const DataTypeObject &>(*column.getTypeInStorage());
    if (findEnclosingTypedPath(type, parsed->path))
        return std::nullopt;

    if (escape_dots_in_keys)
        boost::replace_all(parsed->path, "%2E", ".");

    return parsed;
}

}
