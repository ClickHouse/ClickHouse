#pragma once

#include <AggregateFunctions/SingleValueData.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <base/unaligned.h>

#include <memory>
#include <optional>


namespace DB
{

class DataTypeTuple;

/// The layout of a `Tuple` value in `SingleValueDataTuple`: every element has a typed slot at a fixed offset
/// in one block. A function builds the layout once with `create`, and all its states share it.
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
        /// Any other type, as a `Field`.
        Field,
    };

    /// The bytes of all `String` values of the selected row, one after another, in one buffer of the
    /// memory-tracked heap. A state reuses the buffer while a new row fits, replaces it when a row needs
    /// more and frees it when it is destroyed. The buffer is not in the arena: the selected row of a key can
    /// change on most of its rows, and the arena keeps every replaced buffer, and the buffers of merged
    /// states, until the query ends.
    struct Strings
    {
        char * data;
        size_t capacity;
    };

    /// Where the value of a `String` element ends in `Strings`. It starts where the value of the previous
    /// `String` element of the tuple ends, or at 0 for the first one, and a `NULL` ends where it starts.
    /// The slot is read and written with `unalignedLoad` and `unalignedStore`, so it needs no alignment.
    using StringEnd = UInt64;

    struct Element
    {
        Kind kind;
        /// A `Nullable` element of kind `Fixed` or `String`: the byte at `null_offset` is 1 for `NULL`,
        /// and the slot holds the nested value otherwise. A `Field` keeps `NULL` itself.
        bool nullable;
        size_t null_offset;
        size_t offset;
        /// The size of a `Fixed` value.
        size_t size;
        /// The offset of the slot of the previous `String` element, where the value of a `String` element
        /// starts, and empty for the first `String` element (see `StringEnd`).
        std::optional<size_t> previous_string_offset;
        /// The type of the slot: the nested type of a `Nullable` element of kind `Fixed` or `String`,
        /// otherwise the type of the element.
        DataTypePtr type;
        SerializationPtr serialization;
    };

    ~SingleValueTupleLayout();

    /// The layout of a `Tuple` type, and null when it has none: for any other type, for an empty `Tuple`,
    /// which has no elements to lay out, and for a tuple with `Variant`, `Dynamic` or `Object` inside. A
    /// `Field` does not hold these types, so such a tuple keeps `SingleValueDataGenericWithColumn`: it is too
    /// rare in `argMin` and `argMax` for typed slots of its own.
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
    /// Private, because it gives every element that is not `Fixed` or `String` a `Field` slot, and only
    /// `create` checks that a `Field` holds them.
    explicit SingleValueTupleLayout(const DataTypeTuple & type);

    DataTypePtr tuple_type;
    VectorWithMemoryTracking<Element> elements;
    size_t block_size = 0;
    size_t block_alignment = 1;
    bool has_strings = false;
    bool has_destructor = false;
};

/// The selected value of `argMin` and `argMax` when it is a `Tuple` with a layout (see
/// `SingleValueTupleLayout::create`): a typed copy of the elements of the selected row, in one block that
/// the state allocates in the arena when it takes its first row. A `SingleValueDataGeneric` keeps a `Field`
/// instead, which allocates a vector and the long strings of the tuple each time the selected row changes.
/// It writes and reads the bytes of the `SingleValueDataGeneric` that it replaces, so the states stay
/// compatible. `argMin` and `argMax` copy the selected value and never compare it, so a call of a comparison
/// is a bug and throws `LOGICAL_ERROR`.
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
    using StringEnd = SingleValueTupleLayout::StringEnd;

    [[nodiscard]] char * slot(const Element & element) const { return block + element.offset; }
    [[nodiscard]] Strings & strings() const { return *reinterpret_cast<Strings *>(block); }
    [[nodiscard]] StringEnd stringEnd(const Element & element) const { return unalignedLoad<StringEnd>(slot(element)); }
    void setStringEnd(const Element & element, StringEnd end) { unalignedStore<StringEnd>(slot(element), end); }
    [[nodiscard]] std::string_view stringValue(const Element & element) const
    {
        const StringEnd begin
            = element.previous_string_offset ? unalignedLoad<StringEnd>(block + *element.previous_string_offset) : 0;
        return {strings().data + begin, stringEnd(element) - begin};
    }
    [[nodiscard]] Field & field(const Element & element) const { return *reinterpret_cast<Field *>(slot(element)); }
    [[nodiscard]] bool isNull(const Element & element) const { return element.nullable && block[element.null_offset]; }

    /// Allocates the block in the arena and constructs what the destructor destroys: `Strings` and the `Field`
    /// slots. Every row that the state takes writes the other slots before they are read.
    void allocate(Arena * arena);
    /// Replaces the buffer of `Strings` with one of at least `size` bytes that keeps the first `keep` bytes.
    void growStrings(size_t size, size_t keep);
    /// Reserves `size` bytes of `Strings` at offset `strings_size` for the value of the `String` element,
    /// advances `strings_size` and stores it as the end of the element. Returns where the caller writes the
    /// value. A buffer that grows keeps its first `strings_size` bytes: the strings of the row so far.
    /// The caller guarantees that `strings_size` is the end of the previous `String` element.
    char * appendString(const Element & element, size_t size, size_t & strings_size);
    /// Copies `value` into `Strings` as the value of the `String` element (see `appendString`).
    void setString(const Element & element, std::string_view value, size_t & strings_size);
    void setElement(const Element & element, const IColumn & column, size_t row_num, size_t & strings_size);
    void setElement(const Element & element, const SingleValueDataTuple & source, size_t & strings_size);
    void insertElementInto(const Element & element, IColumn & to) const;
    void writeElement(const Element & element, WriteBuffer & buf) const;
    void readElement(const Element & element, ReadBuffer & buf, size_t & strings_size);

    const SingleValueTupleLayout * layout;
    /// Null until the state takes its first row.
    char * block = nullptr;
};

static_assert(sizeof(SingleValueDataTuple) <= SingleValueDataBase::MAX_STORAGE_SIZE);
static_assert(alignof(SingleValueDataTuple) <= alignof(SingleValueDataBaseMemoryBlock));

}
