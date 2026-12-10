#pragma once

#include <Common/Allocator.h>
#include <Common/HashTable/Hash.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/defines.h>
#include <base/types.h>
#include <base/unaligned.h>

#include <boost/noncopyable.hpp>

#include <algorithm>
#include <bit>
#include <cstring>
#include <utility>


/** A hash table for a high load factor that is cheap to fill: the layout of the Swiss tables.
  *
  * The cells are in groups of `group_size`, and the group of a key is chosen by the low bits of its hash.
  * A key that does not fit into its group goes to the first of the next groups that has an empty cell.
  * Every cell has a control byte, and the control bytes are in an array of their own, apart from the cells:
  * zero for an empty cell, and the highest bit with 7 other bits of the hash (the tag) for an occupied one.
  * The control bytes of a group are a machine word. Its last byte is not of a cell: it is the displacement
  * of the group, which is how many groups after it have its keys.
  *
  * A lookup reads the control bytes of the group as one word, compares all of them with the tag of the key at once,
  * and compares the key only with the cells whose tags match: almost always it is one cell for a key that is
  * in the table, and no cell at all for a key that is not. If the key is not in its group, the lookup does the same
  * with as many next groups as the displacement tells, and for most groups it is zero. So a lookup depends on
  * few branches that are hard to predict, and its cost depends little on how full the table is.
  *
  * An insert does not move the cells that are already there, and does not calculate their hashes: it writes the cell
  * and its control byte into the first empty cell of the group. This is the difference from the Robin Hood mode of
  * `HashTable`, which at a high load factor moves a long run of cells for every insert. The cells are not ordered,
  * and it costs nothing, because a lookup looks at the control bytes of the whole group anyway.
  *
  * The table grows in place: the memory is extended, and a key either stays in its group or goes to the group
  * that has the same number plus a multiple of the old number of groups, so the growth is one pass over the cells,
  * mostly sequential, with one hash per cell.
  *
  * The price is 8/7 of a byte of memory per cell, and a second memory access per lookup: the control bytes,
  * and then the cell. For a table that does not fit in the CPU caches both are prefetched, one after another,
  * and the lookup continues from what the prefetch has found, see `prefetchByHash`, `prefetchCellByHash` and `LookupHint`.
  *
  * The table has no erase, and the cells are what the other hash tables have (`HashMapCell`, `PackedHashMapCell`,
  * `HashTableCell` and the ones with a saved hash), so their interface is the same. It is not for the general use:
  * it has only what the sparse layouts of the dictionaries need.
  */
template <typename Key, typename Cell, typename Hash = DefaultHash<Key>>
class SwissHashTable : private boost::noncopyable, protected Hash
{
public:
    using key_type = Key;
    using mapped_type = typename Cell::mapped_type;
    using value_type = typename Cell::value_type;
    using cell_type = Cell;

    using LookupResult = Cell *;
    using ConstLookupResult = const Cell *;

    /// The number of cells in a group.
    static constexpr size_t group_size = 7;

private:
    /// The control bytes of a group: of its cells, and the displacement.
    static constexpr size_t control_size = 8;
    static constexpr size_t displacement_index = 7;

    static constexpr UInt64 low_bits = 0x0101010101010101ULL;
    /// The highest bits of the control bytes of the cells.
    static constexpr UInt64 high_bits = 0x0080808080808080ULL;

    /// The displacement that is not known, because it does not fit into the byte: then the search goes on
    /// up to a group that has an empty cell.
    static constexpr size_t unknown_displacement = 255;

    /// 32 groups: 224 cells, about as many as the other hash tables have at first.
    static constexpr UInt8 initial_degree = 5;

    /// The new control bytes have to be zero, and the new cells are written before they are read.
    using ControlAllocator = Allocator<true /* clear_memory */, true /* populate */>;
    using CellsAllocator = Allocator<false /* clear_memory */, true /* populate */>;

    UInt8 * control = nullptr;
    Cell * cells = nullptr;

    /// The number of groups minus one. The number of groups is a power of two.
    size_t group_mask = 0;
    size_t m_size = 0;
    /// The table grows when it has more elements than that.
    size_t max_fill = 0;
    /// The groups that the arrays have the memory for. They differ from the number of groups, and from each other,
    /// only after a growth that has failed to get the memory for one of the arrays.
    size_t control_allocated_groups = 0;
    size_t cells_allocated_groups = 0;
    float max_load_factor;
    UInt8 degree = 0;

    [[nodiscard]] size_t groups() const { return group_mask + 1; }

    static size_t maxFillOfDegree(UInt8 degree_, float max_load_factor_)
    {
        const size_t num_cells = group_size << degree_;
        const size_t res = static_cast<size_t>(static_cast<double>(num_cells) * static_cast<double>(max_load_factor_));
        /// The loops over the groups end at a group that has an empty cell.
        return std::min(res, num_cells - 1);
    }

    void setDegree(UInt8 degree_)
    {
        degree = degree_;
        group_mask = (1ULL << degree) - 1;
        max_fill = maxFillOfDegree(degree, max_load_factor);
    }

    /// The control bytes of the group: the byte `i` is the bits from `8 * i`.
    ALWAYS_INLINE UInt64 loadGroup(size_t group) const
    {
        return unalignedLoadLittleEndian<UInt64>(control + group * control_size);
    }

    static ALWAYS_INLINE UInt8 tagOf(size_t hash_value) { return static_cast<UInt8>(0x80 | (hash_value >> 57)); }

    static ALWAYS_INLINE size_t displacementOf(UInt64 word) { return word >> (8 * displacement_index); }

    /// The highest bits of the control bytes of the cells that are equal to the tag. A byte right after such a byte
    /// may be reported as well if it differs from the tag only in the lowest bit, which costs a comparison of the keys:
    /// it is what a subtraction over the whole word, without a loop over the bytes, gives.
    static ALWAYS_INLINE UInt64 matchTag(UInt64 word, UInt8 tag)
    {
        const UInt64 x = word ^ (tag * low_bits);
        return (x - low_bits) & ~x & high_bits;
    }

    /// The highest bits of the control bytes of the empty cells.
    static ALWAYS_INLINE UInt64 matchEmpty(UInt64 word) { return ~word & high_bits; }

    /// The number of the first cell that the mask has. The mask is not empty.
    static ALWAYS_INLINE size_t firstCell(UInt64 mask) { return static_cast<size_t>(std::countr_zero(mask)) >> 3; }

    /// The number of the first empty cell of the group; `group_size` if the group is full.
    /// The cells of a group are filled from the first one, so it is also the number of its elements.
    ALWAYS_INLINE size_t firstEmpty(size_t group) const
    {
        return static_cast<size_t>(std::countr_zero(matchEmpty(loadGroup(group)) | (1ULL << 63))) >> 3;
    }

    /// An element of the group `home` is `displacement` groups after it.
    ALWAYS_INLINE void updateDisplacement(size_t home, size_t displacement)
    {
        UInt8 & byte = control[home * control_size + displacement_index];
        if (displacement > byte)
            byte = static_cast<UInt8>(std::min(displacement, unknown_displacement));
    }

    template <typename Self>
    static ALWAYS_INLINE auto findImpl(Self & self, const Key & x, size_t hash_value) -> decltype(&self.cells[0])
    {
        size_t group = hash_value & self.group_mask;
        const UInt8 tag = tagOf(hash_value);

        UInt64 word = self.loadGroup(group);
        const size_t displacement = displacementOf(word);

        for (size_t i = 0;; ++i)
        {
            UInt64 matches = matchTag(word, tag);
            while (matches)
            {
                auto * cell = &self.cells[group * group_size + firstCell(matches)];
                if (cell->keyEquals(x, hash_value))
                    return cell;
                matches &= matches - 1;
            }

            /// Nothing passes a group that has an empty cell.
            if (displacement == unknown_displacement ? matchEmpty(word) != 0 : i >= displacement)
                return nullptr;

            group = (group + 1) & self.group_mask;
            word = self.loadGroup(group);
        }
    }

    /// Puts the cell, which is not in the table, into the first group from the group of its hash that has an empty cell.
    ALWAYS_INLINE void placeCell(size_t hash_value, UInt8 control_byte, const Cell & cell)
    {
        const size_t home = hash_value & group_mask;
        size_t group = home;
        size_t empty = firstEmpty(group);
        while (empty == group_size)
        {
            group = (group + 1) & group_mask;
            empty = firstEmpty(group);
        }

        control[group * control_size + empty] = control_byte;
        memcpy(static_cast<void *>(&cells[group * group_size + empty]), static_cast<const void *>(&cell), sizeof(Cell));
        updateDisplacement(home, (group - home) & group_mask);
    }

    /// Removes the element from the group, which has `count` elements, and keeps it filled from the first cell.
    ALWAYS_INLINE void removeFromGroup(size_t group, size_t index, size_t count)
    {
        const size_t last = count - 1;
        if (index != last)
        {
            control[group * control_size + index] = control[group * control_size + last];
            memcpy(
                static_cast<void *>(&cells[group * group_size + index]),
                static_cast<const void *>(&cells[group * group_size + last]),
                sizeof(Cell));
        }
        control[group * control_size + last] = 0;
    }

    struct CellWithControlByte
    {
        Cell cell;
        UInt8 control_byte;
    };

    /** Makes the table of `2^new_degree` groups out of the same elements. The memory is already there,
      * and the control bytes of the new groups are zero.
      *
      * The group of an element in the new table is its old one, or its old one plus a multiple of the old number
      * of groups. The old groups are processed in order, and every element moves to the first group that has an empty
      * cell on the way from its new group to the group where it is; if there is no such group, it stays.
      * The groups that are already processed, and the new ones, only get elements after that, so a full group
      * on the way of an element stays full, and the element stays reachable. The displacements are calculated anew.
      *
      * It does not hold for the elements that are before their groups, having wrapped around the end of the old table:
      * the groups on their way are processed after them. All of them are in the first groups, up to the first one
      * that is not full. They are taken out before the pass and are put back after it.
      */
    NO_INLINE void split(UInt8 new_degree)
    {
        const size_t old_groups = groups();
        const size_t old_mask = group_mask;

        size_t wrapped_groups = 0;
        size_t wrapped_elements = 0;
        while (wrapped_groups < old_groups)
        {
            const size_t group = wrapped_groups;
            const size_t count = firstEmpty(group);
            for (size_t i = 0; i < count; ++i)
                wrapped_elements += (cells[group * group_size + i].getHash(*this) & old_mask) > group;

            ++wrapped_groups;
            if (count < group_size)
                break;
        }

        /// The memory for them is allocated before the table is changed: an exception leaves the table as it was.
        DB::VectorWithMemoryTracking<CellWithControlByte> wrapped;
        wrapped.reserve(wrapped_elements);

        if (wrapped_elements)
        {
            for (size_t group = 0; group < wrapped_groups; ++group)
            {
                size_t count = firstEmpty(group);
                for (size_t i = count; i-- > 0;)
                {
                    if ((cells[group * group_size + i].getHash(*this) & old_mask) > group)
                    {
                        wrapped.push_back({cells[group * group_size + i], control[group * control_size + i]});
                        removeFromGroup(group, i, count);
                        --count;
                    }
                }
            }
        }

        setDegree(new_degree);
        const size_t new_mask = group_mask;

        for (size_t group = 0; group < old_groups; ++group)
        {
            /// The elements of this group are in it and in the groups after it, which are not processed yet.
            control[group * control_size + displacement_index] = 0;

            size_t count = firstEmpty(group);

            /// From the last element to the first one: the place of an element that leaves is taken by the last element
            /// of the group, which is already processed.
            for (size_t i = count; i-- > 0;)
            {
                const size_t home = cells[group * group_size + i].getHash(*this) & new_mask;
                if (home == group)
                    continue;

                size_t target = home;
                size_t empty = firstEmpty(target);
                while (empty == group_size)
                {
                    target = (target + 1) & new_mask;
                    if (target == group)
                        break;
                    empty = firstEmpty(target);
                }

                updateDisplacement(home, (target - home) & new_mask);

                if (target == group)
                    continue;

                control[target * control_size + empty] = control[group * control_size + i];
                memcpy(
                    static_cast<void *>(&cells[target * group_size + empty]),
                    static_cast<const void *>(&cells[group * group_size + i]),
                    sizeof(Cell));

                removeFromGroup(group, i, count);
                --count;
            }
        }

        for (const auto & element : wrapped)
            placeCell(element.cell.getHash(*this), element.control_byte, element.cell);
    }

    void resize(UInt8 new_degree)
    {
        const size_t new_groups = 1ULL << new_degree;

        /// Nothing but the memory changes until both arrays have it.
        if (cells_allocated_groups < new_groups)
        {
            cells = static_cast<Cell *>(CellsAllocator().realloc(
                cells, cells_allocated_groups * group_size * sizeof(Cell), new_groups * group_size * sizeof(Cell), alignof(Cell)));
            cells_allocated_groups = new_groups;
        }

        if (control_allocated_groups < new_groups)
        {
            control = static_cast<UInt8 *>(ControlAllocator().realloc(
                control, control_allocated_groups * control_size, new_groups * control_size, alignof(UInt64)));
            control_allocated_groups = new_groups;
        }

        split(new_degree);
    }

    void free()
    {
        if (cells)
        {
            CellsAllocator().free(cells, cells_allocated_groups * group_size * sizeof(Cell));
            cells = nullptr;
        }

        if (control)
        {
            ControlAllocator().free(control, control_allocated_groups * control_size);
            control = nullptr;
        }

        cells_allocated_groups = 0;
        control_allocated_groups = 0;
    }

    template <bool is_const>
    class IteratorImpl
    {
        using Table = std::conditional_t<is_const, const SwissHashTable, SwissHashTable>;
        using CellType = std::conditional_t<is_const, const Cell, Cell>;

        Table * table = nullptr;
        /// The number of the cell.
        size_t position = 0;

        friend class SwissHashTable;

        IteratorImpl(Table * table_, size_t position_) : table(table_), position(position_) { skipEmpty(); }

        void skipEmpty()
        {
            const size_t end = table->getBufferSizeInCells();
            while (position < end && !table->control[position / group_size * control_size + position % group_size])
                ++position;
        }

    public:
        IteratorImpl() = default;

        bool operator==(const IteratorImpl & rhs) const { return position == rhs.position; }

        IteratorImpl & operator++()
        {
            ++position;
            skipEmpty();
            return *this;
        }

        CellType & operator*() const { return table->cells[position]; }
        CellType * operator->() const { return &table->cells[position]; }
        [[nodiscard]] CellType * getPtr() const { return &table->cells[position]; }
    };

public:
    using iterator = IteratorImpl<false>;
    using const_iterator = IteratorImpl<true>;

    explicit SwissHashTable(float max_load_factor_ = 0.5f)
        : max_load_factor(max_load_factor_)
    {
        const size_t initial_groups = 1ULL << initial_degree;

        cells = static_cast<Cell *>(CellsAllocator().alloc(initial_groups * group_size * sizeof(Cell), alignof(Cell)));
        cells_allocated_groups = initial_groups;

        try
        {
            control = static_cast<UInt8 *>(ControlAllocator().alloc(initial_groups * control_size, alignof(UInt64)));
            control_allocated_groups = initial_groups;
        }
        catch (...)
        {
            free();
            throw;
        }

        setDegree(initial_degree);
    }

    SwissHashTable(SwissHashTable && rhs) noexcept
        : Hash(std::move(static_cast<Hash &>(rhs)))
        , control(std::exchange(rhs.control, nullptr))
        , cells(std::exchange(rhs.cells, nullptr))
        , group_mask(rhs.group_mask)
        , m_size(std::exchange(rhs.m_size, 0))
        , max_fill(rhs.max_fill)
        , control_allocated_groups(std::exchange(rhs.control_allocated_groups, 0))
        , cells_allocated_groups(std::exchange(rhs.cells_allocated_groups, 0))
        , max_load_factor(rhs.max_load_factor)
        , degree(rhs.degree)
    {
    }

    ~SwissHashTable() { free(); }

    [[nodiscard]] size_t hash(const Key & x) const { return Hash::operator()(x); }

    [[nodiscard]] size_t size() const { return m_size; }
    [[nodiscard]] bool empty() const { return m_size == 0; }

    iterator begin() { return iterator(this, 0); }
    iterator end() { return iterator(this, getBufferSizeInCells()); }
    const_iterator begin() const { return const_iterator(this, 0); }
    const_iterator end() const { return const_iterator(this, getBufferSizeInCells()); }

    /// The lookups in a table that does not fit in the CPU caches are prefetched in two steps. This is the first one:
    /// the control bytes of the group of the key. An insert of a new key needs nothing else to find the place.
    ALWAYS_INLINE void prefetchByHash(size_t hash_value) const
    {
        __builtin_prefetch(control + (hash_value & group_mask) * control_size);
    }

    /// What the second step of the prefetch has found out about a key, for `find`.
    /// It is valid while the table is not changed.
    class LookupHint
    {
        friend class SwissHashTable;

        /// The first cell of the group of the key that has the tag of the key: almost always it is the cell of the key.
        /// `absent` if the control bytes tell that the key is not in the table.
        /// nullptr if they tell nothing, and without the prefetch.
        const Cell * cell = nullptr;

        static const Cell * absent() { return reinterpret_cast<const Cell *>(uintptr_t{1}); }
    };

    /// The second step, for the time when the control bytes are in the cache: the cell that the lookup compares
    /// the key with. The lookup starts from what this step has read, see `find` with a hint.
    ALWAYS_INLINE LookupHint prefetchCellByHash(size_t hash_value) const
    {
        const size_t group = hash_value & group_mask;
        const UInt64 word = loadGroup(group);
        const UInt64 matches = matchTag(word, tagOf(hash_value));

        LookupHint hint;
        if (matches)
        {
            hint.cell = &cells[group * group_size + firstCell(matches)];
            __builtin_prefetch(hint.cell);
            /// A cell whose size is not a power of two may be in two cache lines.
            if constexpr (!std::has_single_bit(sizeof(Cell)))
                __builtin_prefetch(reinterpret_cast<const char *>(hint.cell) + sizeof(Cell) - 1);
        }
        else if (displacementOf(word) == 0)
        {
            /// No cell of the group has the tag, and the keys of the group are nowhere else.
            hint.cell = LookupHint::absent();
        }
        return hint;
    }

    /// A lookup that has been prepared by `prefetchCellByHash`: in most cases it is one comparison of the key
    /// with a cell that is already in the cache, or nothing at all, and neither the hash nor the control bytes
    /// are needed again.
    ALWAYS_INLINE ConstLookupResult find(const Key & x, LookupHint hint) const
    {
        if (hint.cell == LookupHint::absent())
            return nullptr;
        if (hint.cell && hint.cell->keyEquals(x))
            return hint.cell;
        return findImpl(*this, x, hash(x));
    }

    ALWAYS_INLINE LookupResult find(const Key & x, size_t hash_value) { return findImpl(*this, x, hash_value); }
    ALWAYS_INLINE ConstLookupResult find(const Key & x, size_t hash_value) const { return findImpl(*this, x, hash_value); }
    ALWAYS_INLINE LookupResult find(const Key & x) { return findImpl(*this, x, hash(x)); }
    ALWAYS_INLINE ConstLookupResult find(const Key & x) const { return findImpl(*this, x, hash(x)); }

    /// Inserts the key if it is not in the table. `it` is the cell of the key: for a new key it has the key
    /// and the hash, and the caller sets the rest. It is valid until the next insert of a new key.
    template <typename KeyHolder>
    ALWAYS_INLINE void emplace(KeyHolder && key_holder, LookupResult & it, bool & inserted, size_t hash_value)
    {
        const auto & key = keyHolderGetKey(key_holder);
        const size_t home = hash_value & group_mask;
        const UInt8 tag = tagOf(hash_value);

        size_t group = home;
        UInt64 word = loadGroup(group);
        const size_t displacement = displacementOf(word);
        UInt64 empties;

        /// The key may be in the groups up to the displacement, and the first empty cell may be after them.
        for (size_t i = 0;; ++i)
        {
            if (i <= displacement || displacement == unknown_displacement)
            {
                UInt64 matches = matchTag(word, tag);
                while (matches)
                {
                    Cell * cell = &cells[group * group_size + firstCell(matches)];
                    if (cell->keyEquals(key, hash_value))
                    {
                        it = cell;
                        inserted = false;
                        return;
                    }
                    matches &= matches - 1;
                }
            }

            empties = matchEmpty(word);
            if (empties)
                break;

            group = (group + 1) & group_mask;
            word = loadGroup(group);
        }

        const size_t index = firstCell(empties);
        Cell * cell = &cells[group * group_size + index];

        keyHolderPersistKey(key_holder);
        new (cell) Cell(keyHolderGetKey(key_holder), typename Cell::State{});
        cell->setHash(hash_value);
        control[group * control_size + index] = tag;
        updateDisplacement(home, (group - home) & group_mask);
        ++m_size;

        it = cell;
        inserted = true;

        if (unlikely(m_size > max_fill))
        {
            try
            {
                resize(static_cast<UInt8>(degree + 1));
            }
            catch (...)
            {
                /// The table is as it was before the growth. The cells of the group are filled from the first one,
                /// and the new element is the last one, so it is enough to mark its cell as empty.
                /// The displacement of its group stays: it may be more than what is needed.
                control[group * control_size + index] = 0;
                --m_size;
                inserted = false;
                throw;
            }

            it = findImpl(*this, keyHolderGetKey(key_holder), hash_value);
        }
    }

    template <typename KeyHolder>
    ALWAYS_INLINE void emplace(KeyHolder && key_holder, LookupResult & it, bool & inserted)
    {
        emplace(key_holder, it, inserted, hash(keyHolderGetKey(key_holder)));
    }

    /// Makes room for that many elements.
    void reserve(size_t num_elements)
    {
        UInt8 new_degree = degree;
        while (maxFillOfDegree(new_degree, max_load_factor) < num_elements)
            ++new_degree;

        if (new_degree > degree)
            resize(new_degree);
    }

    /// Frees the memory. After that the table can only be destroyed.
    void clearAndShrink()
    {
        m_size = 0;
        free();
    }

    [[nodiscard]] size_t getBufferSizeInCells() const { return control ? groups() * group_size : 0; }

    /// With the control bytes.
    [[nodiscard]] size_t getBufferSizeInBytes() const { return control ? groups() * (group_size * sizeof(Cell) + control_size) : 0; }
};
