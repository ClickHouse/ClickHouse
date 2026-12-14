/* For assembly files (`.S`) without code: marks the object as compatible with BTI and PAC, as the compiler marks the
   other objects (GNU_PROPERTY_AARCH64_FEATURE_1_AND). Without it, `-z bti-report` fails the link with `ENABLE_BTI`.
   Only for files without code, or with code that already has the landing pads (`bti c`, `bti j`) on every entry that is
   reached by an indirect branch and signs every return address it keeps in memory, such as the `misa77` kernels (see
   `contrib/misa77-cmake/CMakeLists.txt`, which checks it). Otherwise the note would only move a missing pad from the link
   to a `SIGILL` at run time. */
#if defined(__aarch64__) && (defined(__ARM_FEATURE_BTI_DEFAULT) || defined(__ARM_FEATURE_PAC_DEFAULT))
#    if defined(__ARM_FEATURE_BTI_DEFAULT)
#        define CLICKHOUSE_AARCH64_FEATURE_BTI 1
#    else
#        define CLICKHOUSE_AARCH64_FEATURE_BTI 0
#    endif
#    if defined(__ARM_FEATURE_PAC_DEFAULT)
#        define CLICKHOUSE_AARCH64_FEATURE_PAC 2
#    else
#        define CLICKHOUSE_AARCH64_FEATURE_PAC 0
#    endif
.pushsection .note.gnu.property, "a"
.p2align 3
.word 4
.word 16
.word 5
.asciz "GNU"
.word 0xc0000000
.word 4
.word CLICKHOUSE_AARCH64_FEATURE_BTI | CLICKHOUSE_AARCH64_FEATURE_PAC
.word 0
.popsection
#endif
