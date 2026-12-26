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

class ColumnTuple;
class DataTypeTuple;

/// The layout of a `Tuple` value in `SingleValueDataTuple`: every element has a typed slot at a fixed offset
/// in one block. A function builds the layout once with `create`, and all its states share it.
class SingleValueTupleLayout
{
public:
    enum class Kind : UInt8
    {
        /// A value of a fixed size: the bytes that `IColumn::getDataAt` returns and `IColumn::insertData`
        /// takes, so a copy is a `memcpy` without a call per type.
        Fixed,
        /// A `String`, whose bytes are in the strings buffer of the state (see `Strings`).
        String,
        /// Any other type, such as `Array`, `Map` or a nested `Tuple`, as a `Field`: these values nest other
        /// values and are rare in `argMin` and `argMax`, so a slot of their own type would not pay off.
        Field,
    };

    /// The bytes of all `String` values of the selected row, one after another, in one buffer in the arena,
    /// so a new row takes at most one allocation however many strings it has. A state writes a new row into
    /// the buffer when the row fits, and otherwise into a new buffer, while the replaced one stays in the
    /// arena until the arena is destroyed:
    /// - The first buffer of a state has exactly the size of its row: most states take few rows, and
    ///   measurements showed that spare capacity there costs more memory than the replacements that it saves.
    /// - A later buffer is rounded up to a power of two, so a state whose rows keep getting longer replaces
    ///   its buffer only when their size doubles, and the replaced buffers take at most as much as the last.
    struct Strings
    {
        char * data;
        size_t capacity;
    };

    /// Where the value of a `String` element ends in `Strings`. The value starts where the value of the
    /// previous `String` element ends, or at 0 for the first one, so one slot per string is enough, and a
    /// `NULL` ends where it starts. The end has 64 bits, so the strings of a row can take more than 4 GiB
    /// together, as a `Field` allows. The slot is read and written with `unalignedLoad` and
    /// `unalignedStore`, so it needs no alignment.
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
    /// The offset of the slot of the last `String` element, whose end is the size of all strings of a row.
    /// The caller guarantees that `hasStrings` is true.
    [[nodiscard]] size_t getLastStringOffset() const { return last_string_offset; }
    /// Whether the block has `Field` slots, which a state destroys.
    [[nodiscard]] bool hasDestructor() const { return has_destructor; }
    /// Whether a `Field` slot can hold strings (see `singleValueTypeHoldsStrings`).
    [[nodiscard]] bool fieldsHoldStrings() const { return fields_hold_strings; }

private:
    /// Private, because it gives every element that is not `Fixed` or `String` a `Field` slot, and only
    /// `create` checks that a `Field` holds them.
    explicit SingleValueTupleLayout(const DataTypeTuple & type);

    DataTypePtr tuple_type;
    VectorWithMemoryTracking<Element> elements;
    size_t block_size = 0;
    size_t block_alignment = 1;
    size_t last_string_offset = 0;
    bool has_strings = false;
    bool has_destructor = false;
    bool fields_hold_strings = false;
};

/// The selected value of `argMin` and `argMax` when it is a `Tuple` with a layout (see
/// `SingleValueTupleLayout::create`): a typed copy of the elements of the selected row in the arena, in a
/// block with a slot per element, which the state allocates when it takes its first row, and in a buffer
/// with the bytes of the `String` elements (see `SingleValueTupleLayout::Strings`). A `SingleValueDataGeneric`
/// keeps a `Field` instead, which allocates a vector and the long strings of the tuple each time the selected
/// row changes. It writes and reads the bytes of the `SingleValueDataGeneric` that it replaces, so the states
/// stay compatible. `argMin` and `argMax` copy the selected value and never compare it, so a call of a
/// comparison is a bug and throws `LOGICAL_ERROR`.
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
    /// The size of the strings of the state's row: the end of the last `String` element. The caller guarantees
    /// that the layout has strings and that the state has a row.
    [[nodiscard]] size_t stringsSize() const { return unalignedLoad<StringEnd>(block + layout->getLastStringOffset()); }
    [[nodiscard]] Field & field(const Element & element) const { return *reinterpret_cast<Field *>(slot(element)); }
    [[nodiscard]] bool isNull(const Element & element) const { return element.nullable && block[element.null_offset]; }

    /// Initializes only `Strings` and the `Field` slots of the new block: every row that the state takes writes
    /// the other slots before they are read.
    void allocate(Arena * arena);
    /// Makes `Strings` hold `size` bytes, the strings of the row that the state takes next. The callers
    /// reserve the whole row before they copy it, so a row replaces the buffer at most once (see `Strings`).
    void reserveStrings(size_t size, Arena * arena);
    /// Appends `size` bytes to `Strings`, after the strings that it holds, and returns where they go. `read`
    /// learns the sizes of the strings one by one, so it cannot reserve the row first. Nothing else allocates
    /// in the arena meanwhile, so the buffer stays the arena's last allocation and grows in place (see
    /// `ArenaAllocator::realloc`).
    char * extendStrings(size_t size, Arena * arena);
    /// Appends `value` to the strings of the row and stores its end. The caller guarantees that `Strings` has
    /// room for it (see `reserveStrings`).
    void setString(const Element & element, std::string_view value, size_t & strings_size);
    [[nodiscard]] size_t rowStringsSize(const ColumnTuple & tuple_column, size_t row_num) const;
    void setElement(const Element & element, const IColumn & column, size_t row_num, size_t & strings_size);
    void setElement(const Element & element, const SingleValueDataTuple & source, size_t & strings_size);
    void insertElementInto(const Element & element, IColumn & to) const;
    void writeElement(const Element & element, WriteBuffer & buf) const;
    void readElement(const Element & element, ReadBuffer & buf, size_t & strings_size, Arena * arena);

    const SingleValueTupleLayout * layout;
    /// Null until the state takes its first row: `IAggregateFunction::create` gets no arena, so the block
    /// comes with the first row, and `has` needs no flag of its own.
    char * block = nullptr;
};

static_assert(sizeof(SingleValueDataTuple) <= SingleValueDataBase::MAX_STORAGE_SIZE);
static_assert(alignof(SingleValueDataTuple) <= alignof(SingleValueDataBaseMemoryBlock));

}
