#include <IO/Deflate/CPUFeatures.h>

#include <Common/CPUID.h>


namespace DB::Deflate
{

const CPUFeatures & CPUFeatures::instance()
{
    static const CPUFeatures features = []
    {
        CPUFeatures res;
        res.bmi2 = CPU::haveBMI2();
        res.avx2 = CPU::haveAVX2();
        res.avx512 = CPU::haveAVX512F() && CPU::haveAVX512BW() && CPU::haveAVX512VL();
        res.vpclmulqdq = CPU::haveVPCLMULQDQ();
        res.avx512vnni = res.avx512 && CPU::haveAVX512VNNI();
        res.avxvnni = CPU::haveAVXVNNI();
        res.sha3 = CPU::haveSHA3();
        return res;
    }();
    return features;
}

}
