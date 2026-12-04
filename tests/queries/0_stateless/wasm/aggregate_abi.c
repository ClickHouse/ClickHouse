/* Aggregate functions for `CREATE AGGREGATE FUNCTION ... LANGUAGE WASM`.
 *
 * An aggregate function has three steps. Each step is an ordinary `BUFFERED_V1` function,
 * and the tests use `serialization_format = 'RowBinary'`. One row of a call is one group:
 *
 *   <prefix>_accumulate: state S, then one Array(T) for each argument -> S
 *   <prefix>_merge:      state S, others Array(S)                      -> S
 *   <prefix>_finalize:   state S                                       -> R
 */

#include <stddef.h>
#include <stdint.h>

typedef struct
{
    uint8_t * data;
    uint32_t size;
} Span;

/* A bump allocator. It releases all memory when the last buffer is destroyed. */
#define HEAP_SIZE (1 << 22)
static _Alignas(16) uint8_t heap[HEAP_SIZE];
static uint32_t heap_pos = 0;
static uint32_t live_buffers = 0;

Span * clickhouse_create_buffer(uint32_t size)
{
    if (size > HEAP_SIZE)
        return NULL;
    uint32_t total = ((uint32_t)sizeof(Span) + size + 15u) & ~15u;
    if (total > HEAP_SIZE - heap_pos)
        return NULL;
    Span * span = (Span *)&heap[heap_pos];
    heap_pos += total;
    span->data = (uint8_t *)(span + 1);
    span->size = size;
    ++live_buffers;
    return span;
}

void clickhouse_destroy_buffer(Span * span)
{
    (void)span;
    if (--live_buffers == 0)
        heap_pos = 0;
}

typedef struct
{
    const uint8_t * pos;
    const uint8_t * end;
} Reader;

static uint64_t read_varint(Reader * in)
{
    uint64_t value = 0;
    for (uint32_t shift = 0; shift < 64 && in->pos < in->end; shift += 7)
    {
        uint8_t byte = *in->pos++;
        value |= (uint64_t)(byte & 0x7f) << shift;
        if (!(byte & 0x80))
            break;
    }
    return value;
}

static uint64_t read_u64(Reader * in)
{
    uint64_t value;
    __builtin_memcpy(&value, in->pos, 8);
    in->pos += 8;
    return value;
}

static double read_f64(Reader * in)
{
    double value;
    __builtin_memcpy(&value, in->pos, 8);
    in->pos += 8;
    return value;
}

static uint8_t * write_u64(uint8_t * out, uint64_t value)
{
    __builtin_memcpy(out, &value, 8);
    return out + 8;
}

static uint8_t * write_f64(uint8_t * out, double value)
{
    __builtin_memcpy(out, &value, 8);
    return out + 8;
}

static uint8_t * write_varint(uint8_t * out, uint64_t value)
{
    while (value >= 0x80)
    {
        *out++ = (uint8_t)(value | 0x80);
        value >>= 7;
    }
    *out++ = (uint8_t)value;
    return out;
}

/* The volatile access stops the compiler from the use of `memcpy`, which the module does not have. */
static uint8_t * write_bytes(uint8_t * out, const uint8_t * data, uint32_t size)
{
    volatile uint8_t * dst = out;
    for (uint32_t i = 0; i < size; ++i)
        dst[i] = data[i];
    return out + size;
}

/* wsum(x Int64, w Int64): the sum of x * w. The state is Int64, and the result is the state. */

Span * wsum_accumulate(Span * input, uint32_t num_rows)
{
    Span * res = clickhouse_create_buffer(num_rows * 8);
    if (!res)
        return NULL;

    Reader in = {input->data, input->data + input->size};
    uint8_t * out = res->data;
    for (uint32_t row = 0; row < num_rows; ++row)
    {
        uint64_t state = read_u64(&in);

        uint64_t num_values = read_varint(&in);
        const uint8_t * values = in.pos;
        in.pos += num_values * 8;

        uint64_t num_weights = read_varint(&in);
        if (num_weights != num_values)
            return NULL;

        Reader x = {values, values + num_values * 8};
        for (uint64_t i = 0; i < num_values; ++i)
            state += read_u64(&x) * read_u64(&in);

        out = write_u64(out, state);
    }
    return res;
}

Span * wsum_merge(Span * input, uint32_t num_rows)
{
    Span * res = clickhouse_create_buffer(num_rows * 8);
    if (!res)
        return NULL;

    Reader in = {input->data, input->data + input->size};
    uint8_t * out = res->data;
    for (uint32_t row = 0; row < num_rows; ++row)
    {
        uint64_t state = read_u64(&in);
        uint64_t num_others = read_varint(&in);
        for (uint64_t i = 0; i < num_others; ++i)
            state += read_u64(&in);
        out = write_u64(out, state);
    }
    return res;
}

/* avg(x Float64): the state is Tuple(sum Float64, count UInt64), and `finalize` returns Float64. */

Span * avg_accumulate(Span * input, uint32_t num_rows)
{
    Span * res = clickhouse_create_buffer(num_rows * 16);
    if (!res)
        return NULL;

    Reader in = {input->data, input->data + input->size};
    uint8_t * out = res->data;
    for (uint32_t row = 0; row < num_rows; ++row)
    {
        double sum = read_f64(&in);
        uint64_t count = read_u64(&in);

        uint64_t num_values = read_varint(&in);
        for (uint64_t i = 0; i < num_values; ++i)
            sum += read_f64(&in);

        out = write_f64(out, sum);
        out = write_u64(out, count + num_values);
    }
    return res;
}

Span * avg_merge(Span * input, uint32_t num_rows)
{
    Span * res = clickhouse_create_buffer(num_rows * 16);
    if (!res)
        return NULL;

    Reader in = {input->data, input->data + input->size};
    uint8_t * out = res->data;
    for (uint32_t row = 0; row < num_rows; ++row)
    {
        double sum = read_f64(&in);
        uint64_t count = read_u64(&in);

        uint64_t num_others = read_varint(&in);
        for (uint64_t i = 0; i < num_others; ++i)
        {
            sum += read_f64(&in);
            count += read_u64(&in);
        }

        out = write_f64(out, sum);
        out = write_u64(out, count);
    }
    return res;
}

Span * avg_finalize(Span * input, uint32_t num_rows)
{
    Span * res = clickhouse_create_buffer(num_rows * 8);
    if (!res)
        return NULL;

    Reader in = {input->data, input->data + input->size};
    uint8_t * out = res->data;
    for (uint32_t row = 0; row < num_rows; ++row)
    {
        double sum = read_f64(&in);
        uint64_t count = read_u64(&in);
        out = write_f64(out, count ? sum / (double)count : 0);
    }
    return res;
}

/* maxstr(s String): the greatest string. The state is String.
 * `accumulate` and `merge` have the same input: a string, then an array of strings. */

static int is_less(const uint8_t * lhs, uint32_t lhs_size, const uint8_t * rhs, uint32_t rhs_size)
{
    uint32_t common = lhs_size < rhs_size ? lhs_size : rhs_size;
    for (uint32_t i = 0; i < common; ++i)
    {
        if (lhs[i] != rhs[i])
            return lhs[i] < rhs[i];
    }
    return lhs_size < rhs_size;
}

static Span * max_string(Span * input, uint32_t num_rows)
{
    /* Each result is a string of the input, so the output is not longer than the input. */
    Span * res = clickhouse_create_buffer(input->size);
    if (!res)
        return NULL;

    Reader in = {input->data, input->data + input->size};
    uint8_t * out = res->data;
    for (uint32_t row = 0; row < num_rows; ++row)
    {
        uint32_t best_size = (uint32_t)read_varint(&in);
        const uint8_t * best = in.pos;
        in.pos += best_size;

        uint64_t num_values = read_varint(&in);
        for (uint64_t i = 0; i < num_values; ++i)
        {
            uint32_t size = (uint32_t)read_varint(&in);
            if (is_less(best, best_size, in.pos, size))
            {
                best = in.pos;
                best_size = size;
            }
            in.pos += size;
        }

        out = write_varint(out, best_size);
        out = write_bytes(out, best, best_size);
    }
    res->size = (uint32_t)(out - res->data);
    return res;
}

Span * maxstr_accumulate(Span * input, uint32_t num_rows)
{
    return max_string(input, num_rows);
}

Span * maxstr_merge(Span * input, uint32_t num_rows)
{
    return max_string(input, num_rows);
}

/* The length of the greatest string, for a definition with `RETURNS UInt64`. */
Span * maxstr_finalize(Span * input, uint32_t num_rows)
{
    Span * res = clickhouse_create_buffer(num_rows * 8);
    if (!res)
        return NULL;

    Reader in = {input->data, input->data + input->size};
    uint8_t * out = res->data;
    for (uint32_t row = 0; row < num_rows; ++row)
    {
        uint64_t size = read_varint(&in);
        in.pos += size;
        out = write_u64(out, size);
    }
    return res;
}

/* A function without the `merge` step. */

Span * nomerge_accumulate(Span * input, uint32_t num_rows)
{
    return wsum_merge(input, num_rows);
}

/* `accumulate` does not return. */

static volatile uint32_t spin = 1;

Span * loop_accumulate(Span * input, uint32_t num_rows)
{
    (void)input;
    (void)num_rows;
    while (spin)
        ++spin;
    return NULL;
}

Span * loop_merge(Span * input, uint32_t num_rows)
{
    return wsum_merge(input, num_rows);
}

/* `accumulate` returns one state too many. */

Span * extrarow_accumulate(Span * input, uint32_t num_rows)
{
    (void)input;
    Span * res = clickhouse_create_buffer((num_rows + 1) * 8);
    if (!res)
        return NULL;
    uint8_t * out = res->data;
    for (uint32_t row = 0; row <= num_rows; ++row)
        out = write_u64(out, row);
    return res;
}

Span * extrarow_merge(Span * input, uint32_t num_rows)
{
    return wsum_merge(input, num_rows);
}
