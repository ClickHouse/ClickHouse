/* An empty executable section, which the linker script `text_alignment.ld` puts in front of `.text` to start
   the code at a multiple of 2 MiB (see the explanation there). The script cannot do it alone: an output section
   without input sections is not executable, so it would belong to the read-only segment and pad the file. */
.section .text_alignment,"ax",%progbits

#if defined(__aarch64__) && (defined(__ARM_FEATURE_BTI_DEFAULT) || defined(__ARM_FEATURE_PAC_DEFAULT))
/* The section has no code, so it is compatible with BTI and PAC. Mark it as the compiler marks the other objects
   (GNU_PROPERTY_AARCH64_FEATURE_1_AND), or the linker disables BTI for the whole executable. */
#if defined(__ARM_FEATURE_BTI_DEFAULT)
#define TEXT_ALIGNMENT_BTI 1
#else
#define TEXT_ALIGNMENT_BTI 0
#endif
#if defined(__ARM_FEATURE_PAC_DEFAULT)
#define TEXT_ALIGNMENT_PAC 2
#else
#define TEXT_ALIGNMENT_PAC 0
#endif
.section .note.gnu.property,"a"
.p2align 3
.word 4
.word 16
.word 5
.asciz "GNU"
.word 0xc0000000
.word 4
.word TEXT_ALIGNMENT_BTI | TEXT_ALIGNMENT_PAC
.word 0
#endif
