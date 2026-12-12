/* An addition to the linker script of Cosmopolitan Libc for x86_64 (`ape.lds`), see default_libs.cmake.
 *
 * `.eh_frame_hdr` is the index of the unwind tables: a sorted table for a binary search of the entry
 * of `.eh_frame` by an address of the code. Its entries are offsets from the start of `.eh_frame_hdr`
 * itself. But GNU ld writes them as offsets from the start of the output section that it puts the
 * index into, and `ape.lds` puts the index into the middle of `.rodata`, so every entry is off by the
 * same number. The libc does not notice it: its own compiler wrapper links without the index.
 *
 * Our libunwind does, and it has no other way to find the unwind info of a function, so with the
 * index as it is, the first exception thrown ends in `std::terminate`. Here the index is taken out
 * into an output section of its own, as the linker script for aarch64 already does.
 *
 * `INSERT` puts the statements above it before `.rodata`, so the section ends up at the end of the
 * segment with the code, and `.rodata`, which no longer finds an index to take, starts right after it.
 *
 * The wrong offsets are reported as https://github.com/jart/cosmopolitan/issues/1544. When they are
 * fixed there, this file and the two `--defsym` options that go with it are not needed.
 */
SECTIONS
{
  .eh_frame_hdr : {
    __clickhouse_eh_frame_hdr_start = .;
    *(.eh_frame_hdr)
    __clickhouse_eh_frame_hdr_end = .;
  }
}
INSERT BEFORE .rodata;
