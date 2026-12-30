#include <Core/Streaming/CursorTree.h>

#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/join.hpp>
#include <boost/algorithm/string/split.hpp>

#include <variant>
#include <vector>

namespace DB
{

namespace ErrorCodes
{
    extern const int INVALID_CURSOR_LOOKUP;
    extern const int BAD_ARGUMENTS;
}

namespace
{

constexpr size_t MAX_CURSOR_TREE_DEPTH = 256;

void collapseTreeImpl(MapWithMemoryTracking<String, Int64> & collapsed_tree, VectorWithMemoryTracking<String> & path, const CursorTreeNode * node)
{
    for (const auto & [k, v] : *node)
    {
        path.push_back(k);

        if (std::holds_alternative<Int64>(v))
            collapsed_tree[boost::algorithm::join(path, ".")] = std::get<Int64>(v);
        else
            collapseTreeImpl(collapsed_tree, path, std::get<CursorTreeNodePtr>(v).get());

        path.pop_back();
    }
}

Map collapseTree(const CursorTreeNode * node)
{
    MapWithMemoryTracking<String, Int64> collapsed_tree;
    VectorWithMemoryTracking<String> path;

    collapseTreeImpl(collapsed_tree, path, node);

    Map result;
    for (const auto & [k, v] : collapsed_tree)
        result.push_back(Tuple{k, v});

    return result;
}

Int64 getCursorValue(const Field & field, const String & dotted_path)
{
    const Int64 value = field.safeGet<Int64>();
    if (field.getType() == Field::Types::UInt64 && value < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cursor value {} at '{}' is out of `Int64` range", field.safeGet<UInt64>(), dotted_path);

    return value;
}

VectorWithMemoryTracking<String> getCursorPath(const String & dotted_path)
{
    VectorWithMemoryTracking<String> path;
    boost::split(path, dotted_path, boost::is_any_of("."));
    if (path.size() > MAX_CURSOR_TREE_DEPTH)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cursor path is too deep: {} components, the maximum is {}", path.size(), MAX_CURSOR_TREE_DEPTH);

    return path;
}

}

bool CursorTreeNode::hasSubtree(const String & key) const
{
    auto it = data.find(key);
    if (it == data.end())
        return false;

    return std::holds_alternative<CursorTreeNodePtr>(it->second);
}

const CursorTreeNodePtr & CursorTreeNode::getSubtree(const String & key) const
{
    auto it = data.find(key);

    if (it == data.end())
        throw Exception(ErrorCodes::INVALID_CURSOR_LOOKUP, "Trying to extract subtree by key: '{}'", key);

    if (!std::holds_alternative<CursorTreeNodePtr>(it->second))
        throw Exception(ErrorCodes::INVALID_CURSOR_LOOKUP, "Trying to extract subtree by key: '{}'", key);

    return std::get<CursorTreeNodePtr>(it->second);
}

CursorTreeNodePtr & CursorTreeNode::setSubtree(const String & key, CursorTreeNodePtr tree)
{
    data[key] = std::move(tree);
    return std::get<CursorTreeNodePtr>(data[key]);
}

CursorTreeNodePtr & CursorTreeNode::getSubtreeOrCreate(const String & key)
{
    auto it = data.find(key);

    if (it == data.end())
        return setSubtree(key, std::make_shared<CursorTreeNode>());

    if (std::holds_alternative<Int64>(it->second))
        throw Exception(ErrorCodes::INVALID_CURSOR_LOOKUP, "Trying to extract value by key: '{}'", key);

    return std::get<CursorTreeNodePtr>(it->second);
}

bool CursorTreeNode::hasValue(const String & key) const
{
    auto it = data.find(key);

    if (it == data.end())
        return false;

    return std::holds_alternative<Int64>(it->second);
}

Int64 CursorTreeNode::getValue(const String & key) const
{
    auto it = data.find(key);

    if (it == data.end())
        throw Exception(ErrorCodes::INVALID_CURSOR_LOOKUP, "Trying to extract value by key: '{}'", key);

    if (!std::holds_alternative<Int64>(it->second))
        throw Exception(ErrorCodes::INVALID_CURSOR_LOOKUP, "Trying to extract subtree by key: '{}'", key);

    return std::get<Int64>(it->second);
}

Int64 CursorTreeNode::getValue(const String & key, Int64 default_value) const
{
    auto it = data.find(key);

    if (it == data.end())
        return default_value;

    if (!std::holds_alternative<Int64>(it->second))
        throw Exception(ErrorCodes::INVALID_CURSOR_LOOKUP, "Trying to extract subtree by key: '{}'", key);

    return std::get<Int64>(it->second);
}

Int64 & CursorTreeNode::setValue(const String & key, Int64 value)
{
    auto & cell = data[key] = std::move(value);
    return std::get<Int64>(cell);
}

CursorTreeNodePtr CursorTreeNode::clone() const
{
    return buildCursorTree(collapseTree(this));
}

CursorTreeNode::Data::iterator CursorTreeNode::begin()
{
    return data.begin();
}

CursorTreeNode::Data::iterator CursorTreeNode::end()
{
    return data.end();
}

CursorTreeNode::Data::const_iterator CursorTreeNode::begin() const
{
    return data.begin();
}

CursorTreeNode::Data::const_iterator CursorTreeNode::end() const
{
    return data.end();
}

///////////////////////////////////////////////////////////////////////////////////

Map cursorTreeToMap(const CursorTreeNodePtr & ptr)
{
    chassert(ptr != nullptr);
    return collapseTree(ptr.get());
}

CursorTreeNodePtr buildCursorTree(const Map & collapsed_tree)
{
    CursorTreeNodePtr root = std::make_shared<CursorTreeNode>();

    for (const auto & leaf : collapsed_tree)
    {
        const auto & tuple = leaf.safeGet<Tuple>();
        if (tuple.size() != 2)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cursor element must be a (String, integer) tuple, got a tuple of size {}", tuple.size());

        const auto & dotted_path = tuple.at(0).safeGet<String>();

        const auto path = getCursorPath(dotted_path);
        const auto value = getCursorValue(tuple.at(1), dotted_path);

        CursorTreeNode * node = root.get();
        for (size_t i = 0; i + 1 < path.size(); ++i)
            node = node->getSubtreeOrCreate(path[i]).get();

        node->setValue(path.back(), value);
    }

    return root;
}

void mergeCursors(const CursorTreeNodePtr & into, const CursorTreeNodePtr & from)
{
    for (const auto & [key, value] : *from)
    {
        if (std::holds_alternative<Int64>(value))
        {
            chassert(!into->hasSubtree(key));
            into->setValue(key, std::get<Int64>(value));
        }
        else
        {
            chassert(!into->hasValue(key));
            mergeCursors(into->getSubtreeOrCreate(key), std::get<CursorTreeNodePtr>(value));
        }
    }
}

}
