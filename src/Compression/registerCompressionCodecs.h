#pragma once

#include <Compression/ICompressionCodec.h>

namespace DB
{

class CompressionCodecFactory;

void registerCodecNone(CompressionCodecFactory & factory);
void registerCodecLZ4(CompressionCodecFactory & factory);
void registerCodecLZ4HC(CompressionCodecFactory & factory);
void registerCodecZSTD(CompressionCodecFactory & factory);
void registerCodecMultiple(CompressionCodecFactory & factory);
void registerCodecDelta(CompressionCodecFactory & factory);
void registerCodecT64(CompressionCodecFactory & factory);
void registerCodecDoubleDelta(CompressionCodecFactory & factory);
void registerCodecGorilla(CompressionCodecFactory & factory);
void registerCodecEncrypted(CompressionCodecFactory & factory);
void registerCodecFPC(CompressionCodecFactory & factory);
void registerCodecGCD(CompressionCodecFactory & factory);
void registerCodecALP(CompressionCodecFactory & factory);
void registerCodecQuantized(CompressionCodecFactory & factory);
void registerCodecZXC(CompressionCodecFactory & factory);
void registerCodecGDeflate(CompressionCodecFactory & factory);
void registerCodecSZ3(CompressionCodecFactory & factory);
void registerCodecPco(CompressionCodecFactory & factory);
void registerCodecWallaby(CompressionCodecFactory & factory);
void registerCodecMinLZ(CompressionCodecFactory & factory);
void registerCodecMISA77(CompressionCodecFactory & factory);
void registerCodecByteStreamSplit(CompressionCodecFactory & factory);

CompressionCodecPtr getCompressionCodecLZ4(int level);
CompressionCodecPtr getCompressionCodecZSTD(int level);
CompressionCodecPtr getCompressionCodecDelta(UInt8 delta_bytes_size);
CompressionCodecPtr getCompressionCodecDoubleDelta(UInt8 data_bytes_size);
CompressionCodecPtr getCompressionCodecGCD(UInt8 gcd_bytes_size);
CompressionCodecPtr getCompressionCodecALP(UInt8 float_width);
CompressionCodecPtr getCompressionCodecSZ3(UInt8 float_bytes_size);
CompressionCodecPtr getCompressionCodecWallaby(UInt8 float_width);
CompressionCodecPtr getCompressionCodecByteStreamSplit(UInt8 element_bytes_size);

}
