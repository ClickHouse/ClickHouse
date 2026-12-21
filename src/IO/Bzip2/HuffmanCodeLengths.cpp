#include <IO/Bzip2/Bzip2Common.h>
#include <IO/Bzip2/HuffmanCodeLengths.h>

#include <algorithm>


namespace DB::Bzip2
{

namespace
{

/// The weight of a node of the tree is its frequency in the higher bits and its height in the lowest byte,
/// so that among the nodes of the same frequency the lower one is taken first.
ALWAYS_INLINE inline Int32 addWeights(Int32 lhs, Int32 rhs)
{
    const Int32 frequency = (lhs & ~0xFF) + (rhs & ~0xFF);
    const Int32 height = 1 + std::max(lhs & 0xFF, rhs & 0xFF);
    return frequency | height;
}

}

void makeCodeLengths(UInt8 * lengths, const UInt32 * frequencies, UInt32 alphabet_size, UInt32 max_length)
{
    /// The nodes and the elements of the heap are numbered from one; the element zero is a sentinel.
    Int32 heap[MAX_ALPHABET_SIZE + 2];
    Int32 weight[MAX_ALPHABET_SIZE * 2];
    Int32 parent[MAX_ALPHABET_SIZE * 2];
    Int32 depth[MAX_ALPHABET_SIZE * 2];

    const Int32 size = static_cast<Int32>(alphabet_size);

    for (Int32 i = 0; i < size; ++i)
        weight[i + 1] = static_cast<Int32>(frequencies[i] == 0 ? 1 : frequencies[i]) << 8;

    while (true)
    {
        Int32 num_nodes = size;
        Int32 heap_size = 0;

        heap[0] = 0;
        weight[0] = 0;
        parent[0] = -2;

        auto siftUp = [&](Int32 pos)
        {
            const Int32 node = heap[pos];
            while (weight[node] < weight[heap[pos >> 1]])
            {
                heap[pos] = heap[pos >> 1];
                pos >>= 1;
            }
            heap[pos] = node;
        };

        auto siftDown = [&](Int32 pos)
        {
            const Int32 node = heap[pos];
            while (true)
            {
                Int32 child = pos << 1;
                if (child > heap_size)
                    break;
                if (child < heap_size && weight[heap[child + 1]] < weight[heap[child]])
                    ++child;
                if (weight[node] < weight[heap[child]])
                    break;
                heap[pos] = heap[child];
                pos = child;
            }
            heap[pos] = node;
        };

        for (Int32 i = 1; i <= size; ++i)
        {
            parent[i] = -1;
            ++heap_size;
            heap[heap_size] = i;
            siftUp(heap_size);
        }

        while (heap_size > 1)
        {
            const Int32 first = heap[1];
            heap[1] = heap[heap_size];
            --heap_size;
            siftDown(1);

            const Int32 second = heap[1];
            heap[1] = heap[heap_size];
            --heap_size;
            siftDown(1);

            ++num_nodes;
            parent[first] = num_nodes;
            parent[second] = num_nodes;
            weight[num_nodes] = addWeights(weight[first], weight[second]);
            parent[num_nodes] = -1;

            ++heap_size;
            heap[heap_size] = num_nodes;
            siftUp(heap_size);
        }

        /// A parent has a larger number than its children, so the depths are found from the root down.
        bool too_long = false;
        depth[num_nodes] = 0;
        for (Int32 i = num_nodes - 1; i >= 1; --i)
            depth[i] = depth[parent[i]] + 1;
        for (Int32 i = 1; i <= size; ++i)
        {
            lengths[i - 1] = static_cast<UInt8>(depth[i]);
            too_long |= depth[i] > static_cast<Int32>(max_length);
        }

        if (!too_long)
            break;

        for (Int32 i = 1; i <= size; ++i)
            weight[i] = (1 + (weight[i] >> 8) / 2) << 8;
    }
}

}
