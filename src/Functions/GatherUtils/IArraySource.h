#pragma once

#include <Columns/ColumnArray.h>
#include <Common/Exception.h>
#include <Functions/GatherUtils/ArraySourceVisitor.h>
#include <base/demangle.h>

#include <typeinfo>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

namespace GatherUtils
{

struct IArraySource
{
    virtual ~IArraySource() = default;

    [[nodiscard]] virtual size_t getSizeForReserve() const = 0;
    [[nodiscard]] virtual const typename ColumnArray::Offsets & getOffsets() const = 0;
    [[nodiscard]] virtual size_t getColumnSize() const = 0;
    [[nodiscard]] virtual bool isConst() const { return false; }
    [[nodiscard]] virtual bool isNullable() const { return false; }
    /// True for ReplicatedSource: the source reads a lazily replicated array (ColumnReplicated)
    [[nodiscard]] virtual bool isReplicated() const { return false; }

    virtual void accept(ArraySourceVisitor &)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Accept not implemented for {}", demangle(typeid(*this).name()));
    }
};

template <typename Derived>
class ArraySourceImpl : public Visitable<Derived, IArraySource, ArraySourceVisitor> {};  /// NOLINT(bugprone-crtp-constructor-accessibility)

}

}
