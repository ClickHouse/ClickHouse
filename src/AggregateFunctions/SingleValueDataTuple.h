#pragma once

#include <AggregateFunctions/SingleValueData.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/Serializations/ISerialization.h>

#include <memory>


namespace DB
{

class DataTypeTuple;

/// The layout of a non-empty `Tuple` value in `SingleValueDataTuple`: every element has a typed slot at a
/// fixed offset in one block. A function builds the layout once, and all its states share it.
class SingleValueTupleLayout
{
public:
    enum class Kind : UInt8
    {
        /// A value of a fixed size: the bytes that `IColumn::getDataAt` returns and
        /// `IColumn::insertData` takes.
        Fixed,
        /// A `String`, whose bytes are in the strings buffer of the state (see `Strings`).
        String,
        /// Any other type, as a `Field`, in a tuple without `Variant`, `Dynamic` or `Object` inside.
        Field,
        /// Any other type, as `SingleValueDataGenericWithColumn`, in a tuple with `Variant`, `Dynamic` or
        /// `Object` inside. A `Field` does not hold these types, so the storage that `SingleValueDataTuple`
        /// replaces keeps such a tuple as a column and writes every element with the column overload of its
        /// serialization. That overload can differ from the `Field` one: an `AggregateFunction` state has no
        /// size prefix as a column. A `Field` also does not hold every value of a column: an array of more than
        /// a million elements does not fit.
        Generic,
    };

    /// The bytes of all `String` values of the selected row, one after another, in one buffer of the
    /// memory-tracked heap. A state reuses the buffer while a new row fits, replaces it when a row needs
    /// more and frees it when it is destroyed. The buffer is not in the arena: the selected row of a key can
    /// change on most of its rows, and the arena keeps every replaced buffer, and the buffers of merged
    /// states, until the query ends.
    struct Strings
    {
        char * data;
        UInt32 capacity;
    };

    /// Where the value of a `String` element lies in `Strings`.
    struct StringSlot
    {
        UInt32 offset;
        UInt32 size;
    };

    struct Element
    {
        Kind kind;
        /// A `Nullable` element of kind `Fixed` or `String`: the byte at `null_offset` is 1 for `NULL`,
        /// and the slot holds the nested value otherwise. The other kinds keep `NULL` themselves.
        bool nullable;
        size_t null_offset;
        size_t offset;
        /// The size of a `Fixed` value.
        size_t size;
        /// The type of the slot: the nested type of a `Nullable` element of kind `Fixed` or `String`,
        /// otherwise the type of the element.
        DataTypePtr type;
        SerializationPtr serialization;
    };

    explicit SingleValueTupleLayout(const DataTypeTuple & type);
    ~SingleValueTupleLayout();

    /// The layout of a non-empty `Tuple` type, and null for any other type. An empty `Tuple` has no
    /// elements to lay out.
    static std::unique_ptr<const SingleValueTupleLayout> create(const DataTypePtr & type);

    [[nodiscard]] const DataTypePtr & getTupleType() const { return tuple_type; }
    [[nodiscard]] const VectorWithMemoryTracking<Element> & getElements() const { return elements; }
    [[nodiscard]] size_t getBlockSize() const { return block_size; }
    [[nodiscard]] size_t getBlockAlignment() const { return block_alignment; }
    /// Whether some element is a `String`: then `Strings` opens the block.
    [[nodiscard]] bool hasStrings() const { return has_strings; }
    /// Whether the block holds something that a state destroys.
    [[nodiscard]] bool hasDestructor() const { return has_destructor; }

private:
    DataTypePtr tuple_type;
    VectorWithMemoryTracking<Element> elements;
    size_t block_size = 0;
    size_t block_alignment = 1;
    bool has_strings = false;
    bool has_destructor = false;
};

/// The selected value of `argMin` and `argMax` when it is a non-empty `Tuple`: a typed copy of the
/// elements of the selected row, in one block that the state allocates in the arena when it takes its
/// first row. A `SingleValueDataGeneric` keeps a `Field` instead, which allocates a vector and the long
/// strings of the tuple each time the selected row changes.
/// It writes and reads the bytes of the storage that it replaces, so the states stay compatible: a
/// `SingleValueDataGeneric` that holds the tuple, or a `SingleValueDataGenericWithColumn` for a tuple with
/// `Variant`, `Dynamic` or `Object` inside. `argMin` and `argMax` copy the selected value and never compare
/// it, so a call of a comparison is a bug and throws `LOGICAL_ERROR`.
struct SingleValueDataTuple final : public SingleValueDataBase
{
    /// The caller guarantees that `layout_` outlives the state.
    explicit SingleValueDataTuple(const SingleValueTupleLayout & layout_) : layout(&layout_) {}
    ~SingleValueDataTuple() override;

    [[nodiscard]] bool has() const override { return block != nullptr; }
    void insertResultInto(IColumn & to, const DataTypePtr & type) const override;
    void write(WriteBuffer & buf, const ISerialization & serialization) const override;
    void read(ReadBuffer & buf, const ISerialization & serialization, const DataTypePtr & type, Arena * arena) override;

    [[nodiscard]] bool isEqualTo(const IColumn & column, size_t row_num) const override;
    [[nodiscard]] bool isEqualTo(const SingleValueDataBase & other) const override;
    void set(const IColumn & column, size_t row_num, Arena * arena) override;
    void set(const SingleValueDataBase & other, Arena * arena) override;
    bool setIfSmaller(const IColumn & column, size_t row_num, Arena * arena) override;
    bool setIfSmaller(const SingleValueDataBase & other, Arena * arena) override;
    bool setIfGreater(const IColumn & column, size_t row_num, Arena * arena) override;
    bool setIfGreater(const SingleValueDataBase & other, Arena * arena) override;
    [[nodiscard]] bool wouldSetIfSmaller(const SingleValueDataBase & other) const override;
    [[nodiscard]] bool wouldSetIfGreater(const SingleValueDataBase & other) const override;

    static bool allocatesMemoryInArena() { return true; }

private:
    using Element = SingleValueTupleLayout::Element;
    using Kind = SingleValueTupleLayout::Kind;
    using Strings = SingleValueTupleLayout::Strings;
    using StringSlot = SingleValueTupleLayout::StringSlot;

    [[nodiscard]] char * slot(const Element & element) const { return block + element.offset; }
    [[nodiscard]] Strings & strings() const { return *reinterpret_cast<Strings *>(block); }
    [[nodiscard]] StringSlot & stringSlot(const Element & element) const { return *reinterpret_cast<StringSlot *>(slot(element)); }
    [[nodiscard]] std::string_view stringValue(const Element & element) const
    {
        const auto & string_slot = stringSlot(element);
        return {strings().data + string_slot.offset, string_slot.size};
    }
    [[nodiscard]] Field & field(const Element & element) const { return *reinterpret_cast<Field *>(slot(element)); }
    [[nodiscard]] SingleValueDataGenericWithColumn & generic(const Element & element) const
    {
        return *reinterpret_cast<SingleValueDataGenericWithColumn *>(slot(element));
    }
    [[nodiscard]] bool isNull(const Element & element) const { return element.nullable && block[element.null_offset]; }

    void allocate(Arena * arena);
    /// Replaces the buffer of `Strings` with one of at least `size` bytes that keeps the first `keep` bytes.
    void growStrings(size_t size, size_t keep);
    /// Reserves `size` bytes of `Strings` at offset `strings_size` for the value of the `String` element,
    /// points its slot at them and advances `strings_size`. Returns where the caller writes the value.
    /// A buffer that grows keeps its first `strings_size` bytes: the strings of the row so far.
    char * appendString(const Element & element, size_t size, size_t & strings_size);
    /// Copies `value` into `Strings` as the value of the `String` element (see `appendString`).
    void setString(const Element & element, std::string_view value, size_t & strings_size);
    void setElement(const Element & element, const IColumn & column, size_t row_num, Arena * arena, size_t & strings_size);
    void setElement(const Element & element, const SingleValueDataTuple & source, Arena * arena, size_t & strings_size);
    void insertElementInto(const Element & element, IColumn & to) const;
    void writeElement(const Element & element, WriteBuffer & buf) const;
    void readElement(const Element & element, ReadBuffer & buf, Arena * arena, size_t & strings_size);

    const SingleValueTupleLayout * layout;
    /// Null until the state takes its first row.
    char * block = nullptr;
};

static_assert(sizeof(SingleValueDataTuple) <= SingleValueDataBase::MAX_STORAGE_SIZE);
static_assert(alignof(SingleValueDataTuple) <= alignof(SingleValueDataBaseMemoryBlock));

}
