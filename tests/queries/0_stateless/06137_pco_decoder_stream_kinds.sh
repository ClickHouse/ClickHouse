#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the PCO codec is registered together with its encoder, which is in Rust and is not built in fasttest.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The decoder of the PCO codec reads everything that the pco format has: five modes, four delta encodings,
# eleven number types, and the older versions of the format. The encoder that ClickHouse uses chooses what to write
# by the data, so the tests that go through a table reach only a part of it.
#
# Every stream below is a standalone `.pco` stream that was not written by ClickHouse: the first group was written
# by the reference implementation of pco with the mode and the delta encoding of the name, from the numbers that are
# known; the second group was assembled bit by bit by a script, with what the reference implementation does not write
# any more or at all, and decoded by the reference implementation. A stream is sent as a compressed frame to the HTTP interface
# with `decompress=1`, which takes the codec from the method byte of the frame (see
# 06059_pco_frame_header_validation), as the data of an INSERT in the RowBinary format, and the test prints the MD5
# of the numbers that got into the table. The expected sums are of the numbers that the streams were made from.
#
# The tables have unsigned integers of the size of the numbers: only the bytes matter, and pco has a type that
# ClickHouse does not have, the half precision floating point numbers.

# PCO is a gated codec, so its frames are accepted from a client only with `allow_experimental_codecs_in_received_data`.
URL="${CLICKHOUSE_URL}&decompress=1&http_native_compression_disable_checksumming_on_decompress=1&allow_experimental_codecs_in_received_data=1"

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE numbers_1 (x UInt8) ENGINE = Memory;
    CREATE TABLE numbers_2 (x UInt16) ENGINE = Memory;
    CREATE TABLE numbers_4 (x UInt32) ENGINE = Memory;
    CREATE TABLE numbers_8 (x UInt64) ENGINE = Memory;
"

# The four bytes of a number, the lowest one first, as the escapes for `echo -e`.
le32() {
    printf '\\x%02x\\x%02x\\x%02x\\x%02x' $(($1 & 255)) $(($1 >> 8 & 255)) $(($1 >> 16 & 255)) $(($1 >> 24 & 255))
}

# frame <size of a number> <count of the numbers> <stream in base64>
# The frame: 16 bytes of the checksum, which is not verified here; the method byte of PCO; the size of what follows
# the checksum, with these 9 bytes of the header; the size of the data; the size of a number; the count of the bytes
# before the first whole number, which is zero; the stream.
frame() {
    local stream_size
    stream_size=$(echo "$3" | base64 -d | wc -c)
    echo -ne '\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\xa0'"$(le32 $((11 + stream_size)))$(le32 $(($1 * $2)))"'\x0'"$1"'\x00'
    echo "$3" | base64 -d
}

# decoded <name> <size of a number> <count of the numbers> <stream in base64>
decoded() {
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "TRUNCATE TABLE numbers_$2"
    frame "$2" "$3" "$4" | ${CLICKHOUSE_CURL} -sS "${URL}&query=INSERT+INTO+numbers_$2+FORMAT+RowBinary" --data-binary @-
    echo "$1 $(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT x FROM numbers_$2 FORMAT RowBinary SETTINGS max_threads = 1" | md5sum | cut -d ' ' -f 1)"
}

# refused <name> <size of a number> <count of the numbers> <stream in base64> <reason>
# Prints the reason if it is what the exception tells.
refused() {
    echo "$1: $(frame "$2" "$3" "$4" | ${CLICKHOUSE_CURL} -sS "${URL}&query=INSERT+INTO+numbers_$2+FORMAT+RowBinary" --data-binary @- 2>&1 | grep -oF "Cannot decompress PCO-encoded data: $5")"
}

# <mode>_<delta encoding>_<number type>: 700 or 257 numbers, which is several batches, the last one not full.
STREAM='cGNvIQMACa8EAQS7AgAAWACocY+ChzmVUpUAtOADOhK083mMAGpWAE2e70hFzwAsDNoIQxnV82sAnJnCSVmYXn1nALsrGIcBBuiuKm7LI+ITCy3zjdi/nJOMlNg7KzD7oRE/Gn0rpXP8x22uQz5eM4zzCqsnA7Aj6uGYUpPVKDDbH23lK5ftuYJ6VDu6Nl7sMWAIi9mTIiy7xz09hlgj7AdYsWDyLqU7CQImwcw7Vq21NTJGo4hq5ucgTMmTZWYGX5POZ2YPkGdccRTF2fdDnyE4Rvy62fS+usKXdePsGHCYZph7geiObtftU+2plpko+uYCIJiqxejmuN1GgpXdcddnyS8Prrzpnhm8lOPt4rsMAAA='
decoded 'classic_none_i64' 8 700 "$STREAM"
decoded 'classic_consecutive1_i32' 4 700 'cGNvIQMACa8EAQO7AgAQAQGA/v//vwEEAACAmKlWZfNAh6fLV//SfnwlPLekJ+cosWNkhDcR+g2Zo1PvHPzMZTzlD6eBBfo5Lg54srinJu3seQvl3kL+qEJojKigeey61x8WOGOa8w0x82yRPmWPl253EkegpC9pj1LzVr7pp6WhO/1CBjgibZN1qB8DIJFTk7dIHXHy7XOl1JhPrvOCS7lqKwPi0thp72ifqGd0B2xFpRTrY6IG0hYPlY5+2t5J7uGQF3qZrSa9mQER7vOG9l1mLqrFEs2w+q920eL8V/axAqba1x+vRxJ90/3boF/xRie4BIsGY7e0qeWNSnb5m3hZSI/xe7VnRQR6SauPdWgkN9v5bUMEEM5EQeuvSUCReAEA'
decoded 'classic_consecutive2_u16' 2 700 'cGNvIQMACa8EAQe7AgAQggMAp/8/cAUACLACAAEAAP//rCaKUIa/8R1UXU2lha0kYvP3X+QtNPa7p6XGF6smASkIkUMKTFzzSN/esnz9RS0guRyfORWaX0SCw/IVgtd5Fq9fHNkDWALs3OcxT+hEKswX74i9segwaFSmXWAKoLHpCjsKJlcNHw1tPiPgP5TXcZUu+UQ0iipz6XhqgvQD5OhkUw+CP2KTSdkeZRcAAAA='
decoded 'classic_consecutive7_u64' 8 700 'cGNvIQMACa8EAQK7AgAQBwEA8P///////z8D//////////8AAAAAAAAAAAEAAAAAAAAAAAAAAAAAAAD//////////wIAAAAAAAAA/P////////8p5VpiKHahpy43BZaVLfhM+DbvdrVhkyu1Qj/xoh+xdW6kB2b1oD+q9qnSym2u9M3I+1ludVovdsmVmNEHbXXrdVopeKUf573GD/gMSA/6wz65UUMqeKUgZn6lNaLWea2dNSv1UksiCWopBTN0BZKainHvJI6kVX7l9pGb2XUlyH0qRC8wBTerV1okyYWhBh/5s1Yq15kb+WXvsgs5BZLbacUInYVb+ZVVuoUlx40qUyu6UUdmaa1QvdgHnYUbWWIgylU4spaT6n0f+K2OOm5hNjthi11zVJYRHZnfR24hWHLay9hMDL0VSVZwA3NXm4XZzKwbyCa0xpFeWbmWCJpYSIJbuZlcCHpppIJcmaHal1rlJ1r2sDNqufQGvHWmti53xaWbyJmbWbmUapnhllbkCG7ldlpwk6rHL9CelWpliJkgCGZuxF7nZlLyk3qgiK3d5VqgKqWkpIIdOH7bmEaqVopS3aweuI2qs4IdOH5Ze3EwUys0tGqnBFvm5rUS6EYrBS+7oENlGdWNWjI3BZZW3Lzb9VqnpWomRRc9A8rMuoHq9MlNmUYxU0NrtVrrBaZXSH4hdTciKjY4VJbSq4mVXInZ3Jhkx6nX10rg27ybJVvbu+iImjqrZ0YtOMHVCrXftVYxUlsgan0tZuEGTZlcaF6mploluKXbpl6lydzV1l6d2mEoGbUeAA=='
decoded 'classic_lookback_u32' 4 700 'cGNvIQMACa8EAQG7AgAgCUAAIAAAAAC4AQCh////Dyj7////CRQBAADAAP7///+YH1QDR1tvTPLERVBaHb/yI6giNMivEnR7kBvCTB0E5+vIXbcOVE1U7H42H/UuBD0MjYWNWyk+0rFanzPpch5HYQHyDN9WNuTejav1dt2JHy4nmKIZnU60yUWWD+shyzmRpac3y1jO36F244m+j5fFCba+wMLd3kBcbt2Yl1J6qVaEvmkzp76L9rQaVVGnSd1ur2zmsVl6LA3lYWszmWrLI7JrrOJ0murtJ6BbUQtJukUerW2Z0qcoKavZg0jEV9azxuSEh9wolIfknbyramlSbF7dGU2PI3Xp1sRQGaZml5Di/xCLzfmluBEA'
decoded 'classic_conv1_1_i16' 2 700 'cGNvIQMACa8EAQi7AgAw7buK//////8PHIAAAKIAQMD/D/D//w0BgH5F4IiXgmxXl+V3nMul4Z8KrJjeJlpU02AGszDKhmqWKqug42ZXHvFUJQchkGf0ImG/PAuAIRAeT/6qkN7MrGp5MsKH77+sWR3GNxlqSy8IuMGsLX+zGenjWYHTc9b1Yyqmcil2HGVNuDD7YHzIfqzJ3rzZvcSL+MDG2lck++/OftdEA41s8H8WsVaZot0J/MN2nm0ENQIPGEbclHHQWNgZIKw/Bg8ieNzALJ4Kp6afXkEoBi7LnHlnGt7PkFpTxonM8ZDhGJAZMMAYK6WT1jRdVTpEk3fpq/6sxGc41lyDvPtf0tuuHMX54XdumuvCwNZVE4qqRzPseorSlTBdjVvpCBVol0SAVlC7LCbrkQEA'
decoded 'classic_conv1_3_f32' 4 257 'cGNvIQMASEAEAQUAAQAwHgBO9OklqIBTYDtEFR5TxNNJXs1Iogsg4J++XgI4IEM/+AAKxB6/QIACW2pjFKDAvPs0BQDIr3dNAQyCETtUgAIadx0awODjUp8GMGg82L0BCqbnLnGAAv0PZRyAQE+GGYcrcKU0cwIAlHpNnYACWYZVJ6Bgbe3fCQAgKXrHAgrQw+axAIC5PZEswACo+DILKGBjwqAECj41dimBAvKzmU7AQFmx2hMA0HcA9wQMupycPwED+egdVcCAxAhMFTAoVidUBQykF2JWAYB3Y51VoOAdd2oVMCB5SFsFDLgJQFcBg7lPuVrAQMwisRYoaCDQtgUAQn9mcYECRG6eXMBgQHEtFyjYkKAcBgxM6DGHAQOeVklioIBF7OMZMHCJeIEGANykcT9zvRnB9GfjPvytCAhvD3YA73/EL3qQIVbC0NtYT0t+8bHhEJoMyECEMsB+WhQFTxI1DD0Z6zHklxsbzkKTyQxELwOsokU14Eldw0CSsTqGfHZj4yw0tZmB6mUAKlriBryga2hJMoBjCMVu/JyFSptZVb18oKJM3IAQdLWWJAo4plPsYp+zqbR5qqrPB6rNj5tjQ1fIWsjBACslLzFNHyw0iZkB5WWgKFpGA56la4hIMqpjwmYaAABckBmVQVuBXUb+s/ZITgEAAAAA'
decoded 'classic_conv1_6_u8' 1 700 'cGNvIQMACa8EAQq7AgAwpQQAAAAAAACwAAAAAP7///8FAAAAAgAAAAYAAAB+AAAA4gAAYA/4+SaAcAADBggLDQxW53fFNM7RwuwGSrd1h6HrM9e2V6yVwmOliWH2IJjvr8WwJ2FohZZsjPHOCM7TglndnWfr2jpcV06D4tlBHA6QNlgGqPX4sPJVTmLx6ZFeehUH6X26+jjK0CGS1ZctcT9S79mj/jswzGg6rwtM1RWjeqmfYeThI/b13bpr/Ry8NR7VCBWe9A2WAmxr5FUedBuj1ZYVk3ehnvfBM2XxndHf2ed6LXoJVQYjYHxyssM16mdItTnadCr0H4KgSCkZNSDUhRAeVg8mto/KxMGC0wn1+SxXFYQ/wuLX9K5Fjo7bKRU5hnIy3WzLLmpzge/uQ0nGZ1zZDAoIg0E1svtrFb5BCVjQRYizOn0XR/WRO88CCwA='
decoded 'intmult_none_i64' 8 700 'cGNvIQMACa8EAQS7AgBxAAAAAAAAAAA4AEACAAAAAAAAAAC0JUmSJEmSJEkAkCRJkiRJkiRJACcAYAMAAAAAAAAABCQCAAAAAAAAAACazMhxMwwPBJ4uMNUPVedNn+4Z/ijavS6THvWh3TmJnYZ0cF2zMyMLSxS9MhVPVTvEJaGQR1LPamk+poiS0VaV67LaJpmO2+ajhjQJ1XxkWDIwEnUw7/GJlChGynCDzVB292cU8FHlAL0x7gzNgbaW0HXNARyL2r5RwNvt1HJqq5img3r7ddZThjyUTcLrRue6E+vCQzykVTM43nXhsrZpwV5/LCiDWtz+ObK1Lwzn1A640XZdYSUEhw3a6HJaM+KdKYxzfKF/XrrcVFNZIXrwiEGiizjtqbofxUcZinrmG3l3rZEWXRw0cXuguUrYR0faPPRdmrokKQioDQ2zsOj31hnGX7ZJJzvFvRsac6kHCgA='
decoded 'intmult_consecutive2_u32' 4 700 'cGNvIQMACa8EAQG7AgBhAAAAEBICAP///3+AAAAAQCAEAAQAAAAABQAAAAAAAAAAAQAAAFqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqlVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqpVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVaqqqqqqqqqqqqqqqqqqqqqqqqqqqqoqVFVVVVVVVVVVVVVVVVVVVVVVVVVVVVUBAA=='
decoded 'intmult_lookback_i8' 1 700 'cGNvIQMACa8EAQu7AgAxIAmgAMA/AAAAAACwAgAAAFAAILBy/IGAAwAvAGAKgCkBAPj4pfYs1XKPpOoQEJq4dHN0oBoAAS3DgFdcrP5d1SZ//l3Voj/+W/UkMPBlelxYwOBb/Zy671Ea73oIwzW1WwMrhb5KHQTaQ3cIAAIq5zdM6f6+q8F/qTd8wWMqB/3YY+kvBPbTVgNpLSrWSdgvAwKw+kJs/Wsr1x4tSB191CjWHwAAArUHYP1Nl/34+6oP//j7qg/Ar4oqgMCv+v9V/68K/68K8AAAAA=='
decoded 'floatmult_none_f64' 8 700 'cGNvIQMACa8EAQa7AgACAAAAAAAA/QtIAJD5YPznnp8HlwOo/f////////8FZOggifTBSjpmAS55t6//7ziEuQAcAOis/iHYZRO3VwEoAQAAAAAAAAABL8p05U1rDzeWAIg3vQkr8RDqMRr5rqaAiXJT8IIifRynn+DHm6coSd16GJ0KZpxRDdQiD44qur31jzrKd5tNTs7XUzeYDR4zRRIFo3qfItgCwoFLG/Nf3t55KwJssZm81mzTGQmtiNvcw0w/nGP5v/W3XRBbvbCO327/XEx0gjs2JqAxvwoYlCftTxJ/AFfHtvU0zEKA1TDmUCaozD+RFECnx/VjU5+e3jRVhki11L7w1YsF3aTS6L2lz28+eJ9yhHT9SdUH/VSoWxAhfVJkskO7IplEZ3m4uwx/BmOYbCYP3F57dMrrs3ygD2+1hWZixZF+uqlcbudVZTXw6fljbjd8hZ65DRcj7lMhPALQMnykVKTme9mvq7OF8Ui3uKnurY4R0vzjCoiz3RQrATAh6QGl6qSjko03CWBzwlWwVPh/K6nNN5GiUO/8pTkEJtCV73IgupM3AAA='
decoded 'floatmult_consecutive1_f32' 4 700 'cGNvIQMACa8EAQW7AgACAADoG4EIgITLyOMkoEMZXrAq4GAGJaILLP7///+ALQAAAMAAZOZrdzEIqXnoUw0I0txwbAEkAOAUcHuWATEoyoR7wBcAAAAgQDOrGCQIAP///38hmW1lwR9CCPevjJoRJh8EYvyNatl0iGC/htwz7Lf76/2UI5OAiLsrSMEOLD/m/0kKoclmOUSwn3Zmj5p+aKnmM2hwLWvpG8BFIPaLTngnHuizGBlbr2YLepWmQhyKMkopEbQmjdUJkZIojE2jEawvFTK1NBmpiICa6BiKeSz5yuGChnrr1uc15oeq0fFglV/36cQ1HVcHLzw3Rjwv8SqIjxgT5nxlSQpeiFxCfBZQ7H5LKistIToFkwtgyXauLR4NmN9ZRDima0vFmOH0HnAFLwvFlWtwRMi/z+J6NuP8tyIOwO2Pp5vaEzLBrHeY5DME3uIK7aCi7EVehCYRQKts/JsdH2RJqVgwwlBAKylmQuqyjEYqRWmwWmJikqAn0LSiRNqmSjHhsK9JzwhXbb78pEfLL8pqM3XGvfJzmE+mOXz99fCAt6cE2Q+UlXx4DkIllGWbPQdYtsUsWUGAZa9lUBMPNoxs9GPmGyLrBDWiZmiCjTo4QHPfJJJT1YhtbEhsqW9L3496zziExCF/t4oODjDZiwj0bAo/m+NNC89QAKSoSlKVFElEighFkJoKVaJMq5FBCOrU3wyCjRNamo0TY8YhzCf7Kt4yoNbx9xte7rk1e6cNva+Mwe4RvxdtbMkPAAA='
decoded 'floatmult_lookback_f16' 2 700 'cGNvIQMACa8EAQm7AgACQCsJYAEgNwAAAAAgEAAAAABsBgAAAAKEAgAAgAAAAwAAwMACAAP0Xyj5/wOmAICAJAAQALwABiwAwBRmgRqMOgADgQdm7P/ADG8gAAivacbPf2f0lAYHmK5/GoxFywPOqDkDF8RK5Bkj7+pHKKC56RM9gg4LXCZcCHjNDUaJ8AdKVicnADCIAgeAGGilgCCXExjpT6qFE7uaWyqooP7By2MXHQOtWWIR6bKIU0BrZxE93XbUxbUDHGCpOaAahxzEyhuuCNMBrOGSHXnn4qpgNBha2XySihCaZ/yKmryS4zvt8xsfNC1ansIcbgaaY4HDyfpxrmmsn0NKLuoo4KsBy4pXVMHCxqCx4VQiEGygjR94F8pwfl0tJkR5hWgaU/Kro8SX/TbTnMeqsOYGiVBhguRsdR8kYaGoBeSB9YCDPfAiF0m+5e/sZBKUY4+TDcxi5SgLScCuUsQXpw7OvLZaKBwA3Pb5NLRYjHvdTjIQNgDF7JPFh4KcsOmIe/bnZIg2Cobtg+vs0rUaJlxCDLV6vEklEiqt4tFPH9JQecAX3w3aFfaksT+b8xrh9jsRkptVqx1fRwMbAs1Nq4TCc1Tqu/8ALCAshxfpOdpWr41MHcQM/aVBBbzYDyv8xIcBuDNwJjdirv/S5eNSd0Ck2Hx+bsjqZOO6hjJgiM5pVCXQ7JHsFvTS90TmDLu+hZ1qOyjOIiyYUS2QTo3oKfewzeuEXzJxAAA='
decoded 'floatquant_none_f64' 8 700 'cGNvIQMACa8EAQa7AgCDAIgAwAAAAAAAAAAAAGz8/////z8AAAAi/v////8fgAAAVv///////38AAQ8AAAAAAPhfAEAGAAAAAAD8PwAAAgAAAAAA/x8AcPH///////8PALgBQBQAAAAAAAAAAEAJAAAAAAAAAABg/gEAAAAAAAAAISaK1vWMlAZD8KRhf9FZSSohmsZT2pmw4Ww2vyLZ9G7yVuThYOdcriQlj3SEW/PZuKBtzquYcdnlaSem7nTSReYjvzVP18hYrpqDgUSG1fD1ScHB2KPUezBWohI709zBYWwQK9S0vVbobwCMST7dWPn2xX86ng5vbw6IVvEHkVxFbg26a4xpgQwzCr72M+OqmVsxDR5++TbyRLRiRvvmrAiwV3lUD4nDWrnfJkawA4NKseo3V4WSpThgywLVDVx01XwItldkK7WLRo3xEdyL2jJxZ106/ARuD+LexQgAt9z2lOiJUXJPLJPwBRe1oEZsfk0EXEM0uUcn492ewLNmUtTCCkAeqYRlOA+l+BmBG6Buuh/ZPalPF1bEisjRhQUOklsG61UenHMVjerAfOQLyPfnpxsVHrMc/tJ2mkI6eTt3VU7dTAMS9i0u13YhTMBSW52E5Ldh0L2Mlg+9LACggRoAHUZz4JEpD67gbR0sHqpXRX83hBU4vlYy2XNcPv39oWtpigsQgG4BAA=='
decoded 'floatquant_lookback_f32' 4 700 'cGNvIQMACa8EAQW7AgCDIAlgASAmAAAAAOATAAAAEEAMAAAAghUEAAAAYiADAABAwQEAQOSxzR/WDwAAAAgAAPMaAF5YAGiZAQAAAGJqAAAAAJpZAAAAIAYbAAAAwNkHAAAAABqEE0zKhHsAZwBbAKAj35curUyVV/tFhCfHiz5OpIrqU7tvzJDWERZ46qBNSVxQ4bHT6CtgU357/GB78aZm5e+p9Ke9lLLnDQU642o3y3awf1HVQ9LO1DMGZMX0e/Sdj/f/UfhNBik9iRyzw8H89/PHITKOHbEjD+LDebQe6kYj4xyKjTCPC41MD4B1VlX11flSAACAQKlZAACAPofRl1GqRO+E1lpl6OqW839Hc5rnGrFtn5R5PgaLn8IE5Ddhs92ssFiODldVIDhyj8rQUEOdOW1177SI70ml4MKRLr1RGXc7N8q2NnztU76jmtq3/W60cAt8LCSXxDEdKHsu293s+RRU4WWtq26IuYns1TnI3Q/V32ex3Ng7UcspdszXr2ycwXCHo2juYiJCcSTZl5gZ0e7fiwCNgojKyFtVYWUAoJ4GHaP89RxADHKVgWdQJ4wxuh7HRI/YAGA4JK4LJYFWApoDM9qAuc7cMhshBCooZJcYwV/Oi7/FoP8ZnjK9EkZ8J/n/vPz2AlJv8NgimD9xYdHsuCu8P96nec5lMt5FeryS+fNJ1H5X3LLMSQVq//YrBSKdTEFy6VBR1wjQeQXpYM528/zAnChs+5w2bWrVEmES5CAiAtTgD5kmNV1j6cEe9R4iSqNVyNGmCoOlY5omBjIEfdUAiBMCEAMoW8PWAYwxn5dCHcqjKarve8wcw7oKg4si2CeMj581JY7qhxYJUnlwHu4oJwtvUQC/ZnBnoc3Y0SdJGgoAAA=='
decoded 'floatquant_consecutive2_f16' 2 257 'cGNvIQMASEAEAQkAAQBDEIIGgIdWveXx/Fcq2/+KRgMgwfAAPAaGgAsCAAAABOkK+/8dA5kAc6YMle5fINFGHo0UZRhbE+fyn8XanajD4MPH/bhySDEN2Yket7aY7dV3Y9q2R/YhpS5Dm7bpHIgVSg4ADQC2BIAvC0DQ/WO4kKNdEEtFnGY3CvMynSS9gjhDimFfmAGV1DNICQlhuzN6ZbXsAFrdjXfOYMqO31mpAxSsbq6CuDQ0arW06HGERHwJrOJ9lFmJzpVeFXm6GcUuk45wYhPOSij8se7cb+zi2Ob0Dm1oc32MBuNeXOgS7XZh0kAdvakQ9/tzGLwDlW35PS9O55vVXQF/+f+tXdlDUYCrssdkXgDkz9W9CQy6BAIigWQMZfx+7T2tW/9P+p4/NwhQ8kLskmVz4HQ4KeAO0geemiYGE7KRPz1rZFg4fjV4xBfjPUCvCrkNEdITu53FKyqvdyHsASwTgagefxpDBA5XWP6noF9SIxQKbbAiteZkHE0hwViFCdVVrYdvOINDA+BLYk7BvQbTp0BAF3v+UsGm1Oct2VkA'
decoded 'dict_none_i64' 8 700 'cGNvIQMACa8EAQS7AgBUAAAAM4WTsjC9+s4rgCbPd6SiZ+5R8DCnUqoS+ICOBO18HiMM2ghDGdXza4ACAGkAAAAAgYUAAAAAAEhJb6Rm0JyHdN+KDzLZ/yCkuPn8XQDEYipf427mpPfmtIudABlxW+STYw4tRRJuBCvL1nUndg+0cpO/MdKk6Phhn6cgBZCbYx20JDJZK4z9HOvVJ0Dc2QpOGwopHoduolf/CUfA0KeS5SgG42oxc0PKwYkkZt79MI7DKtC+jdSBkEnoEpxJeQBGt2UZ1LU4P8yQneQhrvH1SNbgiSo+rBDylonsd4CZwMbGKCVF6SAWz8Pahg9+v6ByPSYmoQBT9DKlJ21hx9ZytlVyqJBxIwA='
decoded 'dict_consecutive1_f64' 8 700 'cGNvIQMACa8EAQa7AgBUAAAAqn8IdtnE7VV0kET6YCUd9h+M/9zz8+AvynTlTWsPN5Z5t6//7ziE/BEoALDn////GxAIAAAAAQEAAAA2oEobZHtBv8HeWA+6OimjI7uVobWvI6nHIklTL5CZcuWKbEFSJtjOZC4eLY1P55zZU8l9oXfJFtuF9liqrErxHJmP6omzKXdSlTV7lZdzVtWmda5SDi+T07tZ2qi0FUn1QGmNREdazet9teKSwQYk+Wl47JBtLrIC+dT56HWZrlbcZel6aqQqufCgrcZiHStrdzxeV9W5aNHsYuPps4vcK2WdOWtdzfAl2JZbTelkCabi02+ONVu0KlO7+NSotayrQ3dUK8+cER6Px41YRFEzeoYl2XnqZFFdv7AexZJ03rD0VqY8CZLUSnm1qKfW+GzjXril9HUkO0vMScZTeTB12mIrQ9piYzOu1HoFS7axSpeb1oUA'
decoded 'dict_lookback_u16' 2 700 'cGNvIQMACa8EAQe7AgBEAAAAAQAAAP///v+SAAQAAgAAAAAcAID0////BdX///9/AsIAAAAgAAAAAAD1QzF4KEAwUz41lPBnT4GPBUzlN6hufgprNiGGL2xKVrENY7YXVURUBsQoT7oGUqZcFc2EVdSurRRRI0cxHvkoJzYGdZQk4YSbjF3SZPW2FNfBe4OtjS7OaYMM1qR9flXY1dykURThTD5rxtm3X1BkwJyDb4rUK3YXlzpJpbpNXIH0erUrJFlGRXUHW1SVLKNJqp5yUmi81GJh2C2WRKxsHNbXqpJfKA0JDx/ly1qnAXXm4GFQs82gpwOzpkYivSK4BuOyIqYQJZUa6SgSDEdYV7AZI6Ch5FLVZFgRsYwgketEccYIAA=='
decoded 'dict_conv1_3_i8' 1 700 'cGNvIQMACa8EAQu7AgBUAAAAtZk2bZTzK2tRBwIAAACFSSlzYOyE0h68KDYfDgAO/P///wDp////P4FkAAAAEAAEAAAAAAAAAAIAAACC5SR/EBT4j1PwCNKBRNF2uo0VmT5kKXxepgDClGvk9iZBuL6YM1uuldJP5GUPB9vKkmMTpQBjFNi6TbZ1TPR8MbdQ11kdA3cRuYAuTHRCvxtCD4DS3AtEjOOjK+scgJgEOS1CCkjHC8BY/NCzeaQlHDrvTc3FU763ZEEqma0Rs5d/Cu2M6SlDvR23kCzF0RHFW9GQhxu+0uUoPhbcaZakwv3mt2SRVOEeSAjLCJlfBrs2dWlkWUAdGJhJAI9/QXGYMpJT0+YUiIcTlgLAoSJyFrmSh3FXTw8A'

# What the reference implementation does not write: the versions of the format before the current one,
# several chunks in a stream, and a secondary latent variable that is delta encoded.
decoded 'legacy_header_version_0' 8 441 'cGNvIQACuAEAgBEAZAAAAAAAAAAAUFm56Gx+iNonAIoI03pgR7YDjC9w03anyt/kHrY2s2zmM/z6seksiy94mt34BrK1mZICuB1kkhnuJwA='
decoded 'legacy_header_version_1_delta' 8 522 'cGNvIQEE/wEAFAAAAE6X/e3slViX0AHA0wAAAAAAHQAAAACADgAAAAAAk93Zs0oe9GjFXnfrcOXD97S297F3KW14xMnixH1xLtKLyhefdCDzbd+Bup/KDXwuQppYInGMTSv3PykABAkAAKAhAKR6BrnTlq9GCQABAAAAAAAAAAACAAAAAAAAACgTAAAAAAAAAIgBJFdHe4yZ/FL00hYbWxTh2rAPQGEgFqyDTRnNOJAAlRUqmQZ6LNjvR7PY8mO4i22xzfPcNQ4A'
decoded 'header_version_2_format_2_delta' 1 510 'cGNvIQKIfwIL/QEAwBIAKA2gGwB10g74gWwGrhQy7KGCtb5IJ0944UOwsaSeug9IIk955AkcLcjDHnwXw+bTvNbP/lfqsbKwrxZXh8dghK/LpJ7Of+4FAA=='
decoded 'typed_header_format_3_lookback' 2 257 'cGNvIQMJSEADCQABACACQADgAAAAIIAAQAh6AGLvR8iGZ7XMs6JLTlM721afcl+BnZbCywS8L/zIPEQsZRXR94bU33AdEE5A+v5REeQLoI9Lr5I2FVHOuWrjgty5HQA='
decoded 'three_chunks' 4 2632 'cGNvIQMAC5ICBAIDJwAAMO+NwtDzXeJnUxDL2Rh+nTPzhbiD66kIAIA8vxTPY5GwLg7iLgQBAAAAJwJpHFGCzwMAAACALoFvkr5eTIAMt7CCqIA2czpJQAIxGyWNioFO/MgxRgYBAAAARQCPUS96wIY6rEQgoIRqHiDgzgB4trhyLoD9gEdYz4kAAACALIoBAACA74OfmS7XKQCOSo9joAbYFnJWgIKWB1yTDwMrs95abwBkPNYSBYri4XgqLwGjUnyAbIJ1C2TtCQCrWGtzAIJnT6F7ioLG7EUSIAbBTIYPQINUR7aWj4FHlOdooQYAAAAAELhNTbn9nAXt0SrL+NcoKt6pSdZb5EbUfuMGquv0FcaryBjMIL21lIHnkynZd0KgKJ2WeZpGg+jjjAXiLcDwrPkQbr02FoShmlC+jTav1Psp0MpHJX6bsYRI01ruT1v3kJoXIzeSuluQ4NYKqQ2VeN7lexbdpbHCc5GnIf7YZ1r6ZcDEV/UbAxoKACBDQAAAAgAAAEgBQIUAAAAAJX1UH3M0ADWDv0LLCxfhGlQqDKZAugZEQMf7BRgkUe/vGQbCgD65IYaM+vMTa1fzZ5Z+GDH81Ql5KPD3FYUUevHHSUv0rn+Wn2UeTYcyCHWAuBZEZ7MXaN5sbtIgChQaiQlyQmyhiWozYnyHEh9212coaIMNtnbI9eivGc3xZsf6RfY0NIqhBFYGCbHhVFGInEVy5ZzZxa9P+FXNnRst/k2QSBQy1nof4k1aA6vcu9GxI4iOjKOMG9Stp+0DlwEPpGAIC5TaxBElKUedlbQdvslp4Fc+aAumNr2x4aTnXwXx2ivm4NsxNP0gi/0rS/G6BgMEAAAAJgAQDye8CiFuH8JRrABLR0z5Pjy7cMbMKwA='
decoded 'secondary_with_consecutive_delta' 1 315 'cGNvIQMKAAQBCjoBABEQPwKAIkECDAIAAwDIinmZs3L54nBcfDS51PgE7TnAOU0O6m6agYBzhmc/URoIUiW35dM9DPiGXIylRq6WiYWB6ohAYrAUIxwTPesfGoMH5y6X+a/7XIfKpv5BWuy1D6RS/18wQX0lqRfQrDJiW0CKdGdkCAA='
decoded 'secondary_with_lookback_delta_and_state' 8 2972 'cGNvIQMAC+cCBAEGmgoAEwAQANhwaQAMic20BUAAIAAAAAAAAAAAAAYAAQCyhjd3ukHMBSwkzgAgBQAAAAENAAAAAAQAAAAUEABQ219xNWHhQgRAAGAAAAAAAAAAAADB9HnA6CXzAmRJb8TPmWUq0bG+EpPTAWVyTLjaxqTFq/cMSroN0h1Ji9HoEkfFIlrgAU57No31cTyDIqqPZcJQW+Ov2kLlBjl7EfhQ39ZQw5IraPXZD+gpQcNosdJbR0w64LOPcJv2kTFA17AAAA=='

# The same stream as the first one, told or made wrong: it must be refused, not read as some other numbers.
refused 'one_number_less_is_expected' 8 699 "$STREAM" 'the stream holds more numbers than expected'
refused 'one_number_more_is_expected' 8 701 "$STREAM" 'the stream holds less numbers than expected'
refused 'numbers_of_another_size_are_expected' 4 1400 "$STREAM" 'the numbers are of another size'
refused 'stream_is_cut' 8 700 "$(echo "$STREAM" | base64 -d | head -c -20 | base64 -w 0)" 'the stream ends early'
refused 'stream_is_followed_by_a_byte' 8 700 "$({ echo "$STREAM" | base64 -d; echo -ne '\x00'; } | base64 -w 0)" 'there are bytes after the end of the stream'
