#pragma once

#include <optional>
#include <Core/NamesAndTypes.h>

namespace DB
{

struct ElasticsearchSubcolumnPath
{
    enum class Kind
    {
        Path,
        TypedSubcolumn,
        SubObject,
    };

    String path;
    Kind kind;
};

std::optional<ElasticsearchSubcolumnPath> tryParseElasticsearchSubcolumnPath(const NameAndTypePair & column);

std::optional<String> tryGetElasticsearchSourcePath(const NameAndTypePair & column, bool escape_dots_in_keys);

std::optional<ElasticsearchSubcolumnPath> tryGetElasticsearchFilterPath(const NameAndTypePair & column, bool escape_dots_in_keys);

}
