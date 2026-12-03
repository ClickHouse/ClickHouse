#include <Interpreters/HashJoin/InactiveFingerprintLookup.h>

namespace ProfileEvents
{
extern const Event HashJoinAutoFingerprintRetiredFilterDispatches;
}

namespace DB::JoinProbe
{
template FindKeysFn selectFindKeys<HashJoin::MapsAll, PrefetchingLookup>(HashJoin::Type, FindKeysMode, bool);

template <HashJoin::Type TYPE, typename Lookup, FindKeysMode mode>
static FindKeysFn selectFilterWordSearch(bool fast_path)
{
    return fast_path ? &findKeys<TYPE, HashJoin::MapsAll, true, mode, Lookup> : &findKeys<TYPE, HashJoin::MapsAll, false, mode, Lookup>;
}

FindKeysFn selectFilterFindKeys(const HashJoinTable & table, FindKeysMode mode, bool fast_path, bool use_ordinary)
{
    switch (table.type())
    {
#define M(TYPE) case HashJoin::Type::TYPE:
        APPLY_FOR_JOIN_FINGERPRINT_VARIANTS(M)
#undef M
            return selectFingerprintLookup(table, use_ordinary, [&]<HashJoin::Type TYPE, typename Lookup>() -> FindKeysFn
            {
                if constexpr (!std::is_same_v<Lookup, FingerprintLookup>)
                    if (!use_ordinary)
                        ProfileEvents::increment(ProfileEvents::HashJoinAutoFingerprintRetiredFilterDispatches);
                chassert(mode == FindKeysMode::WordsUpToRowLimit || mode == FindKeysMode::WordsAndKeyOffsetsUpToRowLimit);
                return mode == FindKeysMode::WordsAndKeyOffsetsUpToRowLimit
                    ? selectFilterWordSearch<TYPE, Lookup, FindKeysMode::WordsAndKeyOffsetsUpToRowLimit>(fast_path)
                    : selectFilterWordSearch<TYPE, Lookup, FindKeysMode::WordsUpToRowLimit>(fast_path);
            });
        default:
            return selectFindKeys<HashJoin::MapsAll, PrefetchingLookup>(table.type(), mode, fast_path);
    }
}
}
