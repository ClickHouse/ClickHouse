#pragma once

#include <Interpreters/PreparedSets.h>
#include <Columns/IColumnDummy.h>
#include <Core/Field.h>


namespace DB
{

class Set;
using ConstSetPtr = std::shared_ptr<const Set>;


/** A column containing multiple values in the `IN` section.
  * Behaves like a constant-column (because the set is one, not its own for each line).
  * This column has a nonstandard value, so it can not be obtained via a normal interface.
  */
class ColumnSet final : public COWHelper<IColumnDummy, ColumnSet>
{
private:
    friend class COWHelper<IColumnDummy, ColumnSet>;

    ColumnSet(size_t s_, FutureSetPtr data_) : data(std::move(data_)) { s = s_; }
    ColumnSet(const ColumnSet &) = default;

public:
    const char * getFamilyName() const override { return "Set"; }
    TypeIndex getDataType() const override { return TypeIndex::Set; }
    MutableColumnPtr cloneDummy(size_t s_) const override { return ColumnSet::create(s_, data); }

    /// insertRangeFrom only grows size and keeps the destination FutureSet. Same set instance only.
    bool structureEquals(const IColumn & rhs) const override
    {
        const auto * rhs_set = typeid_cast<const ColumnSet *>(&rhs);
        if (!rhs_set)
            return false;
        return data.get() == rhs_set->data.get();
    }

    FutureSetPtr getData() const { return data; }
    void setData(FutureSetPtr data_) { data = std::move(data_); }

    // Used only for debugging, making it DUMPABLE
    Field operator[](size_t) const override { return {}; }

private:
    FutureSetPtr data;
};

/// Whether the column is the set of a `Set` table, which a concurrent `INSERT` changes while the query runs,
/// or a folded lambda that captures one. A `ColumnSet` without a set counts as mutable.
bool isSetMutableDuringQuery(const IColumn & column);

}
