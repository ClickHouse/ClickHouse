M
@0x9ef128e10a8010b5;
enum E { a @0; b @1; }
const c :Int32 = 7;
annotation ann(struct) :Text;
struct M $ann("x") { e @0 :E; d @1 :Data; g :group { y @2 :Float64; } any @3 :AnyPointer; }
