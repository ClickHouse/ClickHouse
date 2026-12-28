#pragma once

#include <Core/BlockInfo.h>
#include <Core/Block_fwd.h>
#include <Core/ColumnWithTypeAndName.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/NamesAndTypes.h>

#include <initializer_list>
#include <utility>
#include <vector>
#include <Common/PaddedSpan.h>
#include <Common/StringHashForHeterogeneousLookup.h>
#include <Common/UnorderedMapWithMemoryTracking.h>


class SipHash;

namespace DB
{

class ISerialization;
class SerializationInfoByName;
using SerializationPtr = std::shared_ptr<const ISerialization>;
using Serializations = VectorWithMemoryTracking<SerializationPtr>;

/** Container for set of columns for bunch of rows in memory.
  * This is unit of data processing.
  * Also contains metadata - data types of columns and their names
  *  (either original names from a table, or generated names during temporary calculations).
  * Allows to insert, remove columns in arbitrary position, to change order of columns.
  */

class Block
{
private:
    using Container = ColumnsWithTypeAndName;
    using IndexByName = UnorderedMapWithMemoryTracking<String, size_t, StringHashForHeterogeneousLookup, StringHashForHeterogeneousLookup::transparent_key_equal>;

    Container data;
    IndexByName index_by_name;

    /// The number of rows of a block that has no columns, see `setRowsWithoutColumns`.
    /// It is zero while the block has columns: the rows are in the columns then.
    size_t rows_without_columns = 0;

public:
    BlockInfo info;

    Block() = default;
    Block(std::initializer_list<ColumnWithTypeAndName> il);
    Block(const ColumnsWithTypeAndName & data_); /// NOLINT
    Block(ColumnsWithTypeAndName && data_); /// NOLINT

    Block(const Block &) = default;
    Block & operator=(const Block &) = default;

    /// A block that was moved from has neither columns nor rows, the same as a `Chunk`.
    Block(Block && other) noexcept
        : data(std::move(other.data))
        , index_by_name(std::move(other.index_by_name))
        , rows_without_columns(std::exchange(other.rows_without_columns, 0))
        , info(std::move(other.info))
    {
    }

    Block & operator=(Block && other) noexcept
    {
        data = std::move(other.data);
        index_by_name = std::move(other.index_by_name);
        rows_without_columns = std::exchange(other.rows_without_columns, 0);
        info = std::move(other.info);
        return *this;
    }

    /// insert the column at the specified position
    void insert(size_t position, ColumnWithTypeAndName elem);
    /// insert the column to the end
    void insert(ColumnWithTypeAndName elem);
    /// insert the column to the end, if there is no column with that name yet
    void insertUnique(ColumnWithTypeAndName elem);
    /// remove the column at the specified position
    void erase(size_t position);
    /// remove the columns at the specified positions
    void erase(const std::set<size_t> & positions);
    /// remove the column with the specified name
    void erase(const String & name);

    /// References are invalidated after calling functions above.

    ColumnWithTypeAndName & getByPosition(size_t position) { return data[position]; }
    [[nodiscard]] const ColumnWithTypeAndName & getByPosition(size_t position) const { return data[position]; }

    ColumnWithTypeAndName & safeGetByPosition(size_t position);
    [[nodiscard]] const ColumnWithTypeAndName & safeGetByPosition(size_t position) const;

    ColumnWithTypeAndName* findByName(const std::string & name, bool case_insensitive = false)
    {
        return const_cast<ColumnWithTypeAndName *>(
            const_cast<const Block *>(this)->findByName(name, case_insensitive));
    }

    [[nodiscard]] const ColumnWithTypeAndName * findByName(std::string_view name, bool case_insensitive = false) const;

    [[nodiscard]] const ColumnWithTypeAndName * findByName(const std::string & name, bool case_insensitive = false) const;
    [[nodiscard]] std::optional<ColumnWithTypeAndName> findSubcolumnByName(const std::string & name) const;
    [[nodiscard]] std::optional<ColumnWithTypeAndName> findColumnOrSubcolumnByName(const std::string & name) const;

    ColumnWithTypeAndName & getByName(const std::string & name, bool case_insensitive = false)
    {
        return const_cast<ColumnWithTypeAndName &>(
            const_cast<const Block *>(this)->getByName(name, case_insensitive));
    }

    [[nodiscard]] const ColumnWithTypeAndName & getByName(const std::string & name, bool case_insensitive = false) const;
    [[nodiscard]] ColumnWithTypeAndName getSubcolumnByName(const std::string & name) const;
    [[nodiscard]] ColumnWithTypeAndName getColumnOrSubcolumnByName(const std::string & name) const;

    Container::iterator begin() { return data.begin(); }
    Container::iterator end() { return data.end(); }
    [[nodiscard]] Container::const_iterator begin() const { return data.begin(); }
    [[nodiscard]] Container::const_iterator end() const { return data.end(); }
    [[nodiscard]] Container::const_iterator cbegin() const { return data.cbegin(); }
    [[nodiscard]] Container::const_iterator cend() const { return data.cend(); }

    [[nodiscard]] bool has(const std::string & name, bool case_insensitive = false) const;

    [[nodiscard]] size_t getPositionByName(const std::string & name, bool case_insensitive = false) const;
    [[nodiscard]] std::optional<size_t> findPositionByName(std::string_view name, bool case_insensitive = false) const;

    [[nodiscard]] const ColumnsWithTypeAndName & getColumnsWithTypeAndName() const;
    [[nodiscard]] NamesAndTypesList getNamesAndTypesList() const;
    [[nodiscard]] NamesAndTypes getNamesAndTypes() const;
    [[nodiscard]] Names getNames() const;
    [[nodiscard]] NameSet getNameSet() const;
    [[nodiscard]] DataTypes getDataTypes() const;
    [[nodiscard]] Names getDataTypeNames() const;

    /// Hash table match `column name -> position in the block`.

    [[nodiscard]] const IndexByName & getIndexByName() const { return index_by_name; }

    [[nodiscard]] Serializations getSerializations() const;
    [[nodiscard]] Serializations getSerializations(const SerializationInfoByName & hints) const;

    /// Returns the number of rows: from the first column in the block that is not nullptr,
    /// and for a block with no columns, the number set by `setRowsWithoutColumns` (zero by default).
    [[nodiscard]] size_t rows() const;

    /// Sets the number of rows of a block that has no columns. Such a block is not empty when the number
    /// is not zero: its rows carry no values at all, and their number is all the data there is. It is what
    /// a shard produces for `SELECT count() OVER () FROM distributed_table WHERE x > 0`, where the
    /// initiator needs the number of rows and nothing else.
    ///
    /// The number of rows of a block with no columns is never derived: removing every column of a block
    /// leaves a block without rows, and so does making a block out of a header with no columns
    /// (`cloneWithColumns`, `setColumns`). The code that turns rows into a block with no columns has to
    /// call this method. Inserting a column resets the number: the block takes its rows from its columns then.
    ///
    /// It is a logical error to call it for a block that has columns.
    void setRowsWithoutColumns(size_t num_rows);

    [[nodiscard]] size_t columns() const { return data.size(); }

    /// Checks that every column in block is not nullptr and has same number of elements.
    void checkNumberOfRows(bool allow_null_columns = false) const;

    /// Approximate number of bytes in memory - for profiling and limits.
    [[nodiscard]] size_t bytes() const;

    /// Approximate number of allocated bytes in memory - for profiling and limits.
    [[nodiscard]] size_t allocatedBytes() const;

    /// The block has neither columns nor rows, the same as for a `Chunk`: it is not data at all, but the
    /// absence of it, e.g. the end of the data, or a timeout while waiting for it. A header is empty when
    /// it has no columns. A block with no columns is not empty when it has rows, see
    /// `setRowsWithoutColumns`: ask `columns` to know whether there are columns.
    [[nodiscard]] bool empty() const { return data.empty() && rows_without_columns == 0; }

    /** Get a list of column names separated by commas. */
    [[nodiscard]] std::string dumpNames() const;

    /** List of names, types and lengths of columns. Designed for debugging. */
    [[nodiscard]] std::string dumpStructure() const;

    /** List of column names and positions from index */
    [[nodiscard]] std::string dumpIndex() const;

    /** Get the same block, but empty. */
    [[nodiscard]] Block cloneEmpty() const;

    [[nodiscard]] Columns getColumns() const;
    void setColumns(const Columns & columns);
    void setColumn(size_t position, ColumnWithTypeAndName column);
    [[nodiscard]] Block cloneWithColumns(const Columns & columns) const;
    [[nodiscard]] Block cloneWithoutColumns() const;
    [[nodiscard]] Block cloneWithCutColumns(size_t start, size_t length) const;

    void cut(size_t start, size_t length);
    void compactReplicatedColumns();
    void permute(PaddedSpan<const size_t> permutation, size_t limit);

    /** Get empty columns with the same types as in block. */
    [[nodiscard]] MutableColumns cloneEmptyColumns() const;

    /** Get empty columns with the same types as in block and given serializations. */
    [[nodiscard]] MutableColumns cloneEmptyColumns(const Serializations & serializations) const;

    /** Get columns from block for mutation. Columns in block will be nullptr. */
    MutableColumns mutateColumns();

    Columns detachColumns();

    /** Replace columns in a block */
    void setColumns(MutableColumns && columns);
    Block cloneWithColumns(MutableColumns && columns) const;

    /** Get a block with columns that have been rearranged in the order of their names. */
    [[nodiscard]] Block sortColumns() const;

    /** See IColumn::shrinkToFit() */
    [[nodiscard]] Block shrinkToFit() const;

    [[nodiscard]] Block compress() const;

    [[nodiscard]] Block decompress() const;

    void clear();
    void swap(Block & other) noexcept;

    /** Updates SipHash of the Block, using update method of columns.
      * Returns hash for block, that could be used to differentiate blocks
      *  with same structure, but different data.
      */
    void updateHash(SipHash & hash) const;

private:
    void eraseImpl(size_t position);
    void initializeIndexByName();
    void reserve(size_t count);

    /// This is needed to allow function execution over data.
    /// It is safe because functions does not change column names, so index is unaffected.
    /// It is temporary.
    friend class ExpressionActions;
    friend class ActionsDAG;
};

/// Compare number of columns, data types, column types, column names, and values of constant columns.
bool blocksHaveEqualStructure(const Block & lhs, const Block & rhs);

/// Throw exception when blocks are different.
void assertBlocksHaveEqualStructure(const Block & lhs, const Block & rhs, std::string_view context_description);
/// Throws an exception with `error_code` instead of `LOGICAL_ERROR`, e.g. for a header from an untrusted source.
void assertBlocksHaveEqualStructure(const Block & lhs, const Block & rhs, std::string_view context_description, int error_code);

void assertBlocksHaveEqualStructureAllowReplicated(const Block & lhs, const Block & rhs, std::string_view context_description);

/// Compare the number, the names and the types of the columns, and the columns themselves with `IColumn::structureEquals`,
/// so, unlike for `blocksHaveEqualStructure`, a column in a special representation (e.g. sparse) differs from an
/// ordinary column of the same type. It is the check for a block from an untrusted source (e.g. another server)
/// before its columns are appended to the columns of another block or cast to their classes.
/// Both blocks must have the columns.
bool blocksHaveIdenticalStructure(const Block & lhs, const Block & rhs);

/// Actual header is compatible to desired if block have equal structure except constants.
/// It is allowed when column from actual header is constant, but in desired is not.
/// If both columns are constant, it is checked that they have the same value.
bool isCompatibleHeader(const Block & actual, const Block & desired);
void assertCompatibleHeader(const Block & actual, const Block & desired, std::string_view context_description);
/// Throws an exception with `error_code` instead of `LOGICAL_ERROR`, e.g. for a header from an untrusted source.
void assertCompatibleHeader(const Block & actual, const Block & desired, std::string_view context_description, int error_code);

/// Calculate difference in structure of blocks and write description into output strings. NOTE It doesn't compare values of constant columns.
void getBlocksDifference(const Block & lhs, const Block & rhs, std::string & out_lhs_diff, std::string & out_rhs_diff);

void removeSpecialColumnRepresentations(Block & block);

/// Converts columns-constants and special representations (like sparse or replicated) to full columns ("materializes" them).
Block materializeBlock(const Block & block, bool remove_special_column_representations = true);
void materializeBlockInplace(Block & block, bool remove_special_column_representations = true);

/// Prepare a block for a consumer such as a join that can follow replicated indexes.
/// Expand constants and sparse columns, including sparse values inside a
/// `ColumnReplicated`, while preserving the row mapping.
void materializeBlockKeepingReplicatedInplace(Block & block);

Block concatenateBlocks(const Blocks & blocks);

/// If the block has no columns, adds a dummy column with given number of rows.
/// Without it, things like ExpressionActions can't tell many rows to output.
/// Name of the new column is randomly generated and returned, so you can remove the column later.
/// Returns empty string if the block is already not empty.
String addDummyColumnWithRowCount(Block & block, size_t num_rows);

}
