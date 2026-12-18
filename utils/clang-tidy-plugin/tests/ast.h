#pragma once

// What the fixtures need of the AST of ClickHouse: the base class with its `children` and `forEachPointerToChild`,
// the aliases of src/Parsers/IAST_fwd.h, and a stand-in for boost::intrusive_ptr. Nothing here is a finding.

#include <functional>
#include <vector>

namespace boost
{

template <typename T>
class intrusive_ptr
{
public:
    intrusive_ptr() = default;
    T * get() const { return pointer; }

private:
    T * pointer = nullptr;
};

}

namespace DB
{

class IAST;

using ASTPtr = boost::intrusive_ptr<IAST>;
using ASTs = std::vector<ASTPtr>;

class IAST
{
public:
    ASTs children;

    virtual ~IAST() = default;

    template <typename T>
    void set(T *& field, const ASTPtr & child)
    {
        children.push_back(child);
        field = static_cast<T *>(child.get());
    }

protected:
    virtual void forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)>) {}
};

class ASTLeaf : public IAST
{
public:
    int value = 0;
};

}
