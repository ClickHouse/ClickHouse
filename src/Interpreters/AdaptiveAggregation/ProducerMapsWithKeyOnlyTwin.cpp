#include <Interpreters/AdaptiveAggregation/ProducerImpl.h>

namespace DB
{

/// Instantiate only the maps here. Their key-only twins stay in `Producer.cpp`.
APPLY_FOR_VARIANTS_WITH_KEY_ONLY_TWIN(INSTANTIATE_ADAPTIVE_FROZEN_KERNEL)
#undef INSTANTIATE_ADAPTIVE_FROZEN_KERNEL

}
