#pragma once

#include <Common/MakeIntrusive.h>

#include <boost/container/vector.hpp>
#include <boost/smart_ptr/intrusive_ptr.hpp>

#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace DB
{

class IAST;

void intrusive_ptr_add_ref(const IAST * p) noexcept;
void intrusive_ptr_release(const IAST * p) noexcept;

/** AST nodes are copy-on-write, in the same way as columns (see `COW.h`).
  *
  * `ASTPtr` is a shared pointer to an immutable node. A node that is reachable through an `ASTPtr`
  * can be referenced from many trees and from many threads at once, so it is never modified in place:
  * neither the node, nor its children are accessible for modification through this pointer.
  *
  * `MutableASTPtr` is a pointer to a node that can be modified. It is obtained when a node is created
  * (`make_intrusive`), from `IAST::clone`, or from `IAST::mutate`, which returns the node itself if nobody
  * else refers to it, and a copy of it otherwise. The children of a mutable node are still immutable:
  * to modify a child, use `IAST::mutableChild` of its parent (it makes a copy of the child if it is shared).
  *
  * A `MutableASTPtr` is converted to `ASTPtr` implicitly, and never the other way around.
  */
using ASTPtr = boost::intrusive_ptr<const IAST>;
using MutableASTPtr = boost::intrusive_ptr<IAST>;

/// Boost requires the stored size type to be either strictly smaller than `size_t` or the very same type.
/// On 32-bit platforms `size_t` is already 32-bit, so there is nothing to shrink.
using ASTsStoredSize = std::conditional_t<(sizeof(uint32_t) < sizeof(size_t)), uint32_t, size_t>;

/// Boost vector with smaller stored size to save memory for AST children vectors.
using ASTs = boost::container::vector<
    ASTPtr,
    boost::container::new_allocator<ASTPtr>,
    boost::container::vector_options<boost::container::stored_size<ASTsStoredSize>>::type>;

}
