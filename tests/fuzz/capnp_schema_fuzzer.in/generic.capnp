M
@0x9ef128e10a8010b4;
struct P(T) { v @0 :T; }
struct M { p @0 :P(Int32); q @1 :P(List(Text)); n :union { none @2 :Void; some @3 :UInt64; } }
