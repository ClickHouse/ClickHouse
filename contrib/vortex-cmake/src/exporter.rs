//! Exports a scan split into ClickHouse column buffers. The split owns the decoded Vortex buffers
//! while the host exports successive row ranges. Only the host allocates storage for the
//! resulting columns.

use std::ffi::{c_char, CString};
use std::mem::MaybeUninit;
use std::ops::Range;

use vortex::array::arrays::bool::BoolArrayExt;
use vortex::array::arrays::dict::DictArraySlotsExt;
use vortex::array::arrays::extension::ExtensionArrayExt;
use vortex::array::arrays::list::ListArraySlotsExt;
use vortex::array::arrays::listview::{
    ListViewArrayExt, ListViewArraySlotsExt, ListViewRebuildMode,
};
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::array::arrays::varbinview::BinaryView;
use vortex::array::arrays::{
    BoolArray, DecimalArray, Dict, ExtensionArray, FixedSizeListArray, List, ListViewArray,
    MapArray, PrimitiveArray, StructArray, VarBinViewArray,
};
use vortex::array::builtins::ArrayBuiltins;
use vortex::array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex::buffer::{BitBuffer, Buffer, ByteBuffer};
use vortex::dtype::{DType, Nullability, PType};
use vortex::encodings::uuid::Uuid;
use vortex::error::{vortex_ensure, vortex_err, VortexResult};
use vortex::extension::datetime::{AnyTemporal, TemporalMetadata, TimeUnit};
use vortex::mask::{AllOr, Mask};

use crate::ffi_wrap;
use crate::runtime::DropDeferredOnExit;

/// A decoded column owned by the split.
#[repr(C)]
pub struct FFI_VortexColumn {
    validity: Mask,
    visible: Mask,
    values: Values,
    /// The ClickHouse type of the written values, if the column writes values. The host checks
    /// it against the column it allocates. A timestamp has no time zone, because the time zone
    /// does not change the values.
    clickhouse_type: Option<CString>,
}

enum Values {
    Null,
    Fixed {
        bytes: ByteBuffer,
        src_width: usize,
        dst_width: usize,
    },
    Bool(BitBuffer),
    Strings {
        array: VarBinViewArray,
        byte_len: usize,
    },
    /// The strings of a dictionary column: its decoded values and the code of every row. Writing
    /// a row copies the bytes of its value, so the rows of the column are never decoded into
    /// views of their own.
    DictStrings {
        values: VarBinViewArray,
        codes: Buffer<u32>,
        byte_len: usize,
    },
    List {
        ends: Buffer<u64>,
        child: Box<FFI_VortexColumn>,
    },
    Struct(Vec<FFI_VortexColumn>),
    DateMillis(Buffer<i64>),
    Uuid(Buffer<u8>),
}

impl FFI_VortexColumn {
    pub(crate) fn batch(
        chunk: ArrayRef,
        expected: &DType,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Self> {
        vortex_ensure!(
            chunk.dtype() == expected,
            "Vortex split has type {}, expected {expected}",
            chunk.dtype()
        );
        let parent_visible = Mask::AllTrue(chunk.len());
        let root = Self::new(chunk, &parent_visible, ctx)?;
        vortex_ensure!(root.validity.all_true(), "Vortex scan returned null rows");
        Ok(root)
    }

    fn new(array: ArrayRef, parent_visible: &Mask, ctx: &mut ExecutionCtx) -> VortexResult<Self> {
        let validity = array.validity()?.execute_mask(array.len(), ctx)?;
        let visible = &validity & parent_visible;
        let dtype = array.dtype();
        let (values, clickhouse_type) = match dtype {
            DType::Null => (Values::Null, None),
            DType::Bool(_) => (
                Values::Bool(array.execute::<BoolArray>(ctx)?.to_bit_buffer()),
                Some("Bool".to_string()),
            ),
            DType::Primitive(ptype, _) => {
                // ClickHouse has no 16-bit float.
                let ptype = *ptype;
                let (array, ptype) = if ptype == PType::F16 {
                    let float = DType::Primitive(PType::F32, dtype.nullability());
                    (array.cast(float)?, PType::F32)
                } else {
                    (array, ptype)
                };
                (
                    Self::fixed(array, ctx)?,
                    Some(primitive_type(ptype)?.to_string()),
                )
            }
            DType::Extension(ext) if ext.is::<Uuid>() => {
                let extension = array.execute::<ExtensionArray>(ctx)?;
                let storage = extension
                    .storage_array()
                    .clone()
                    .execute::<FixedSizeListArray>(ctx)?;
                let bytes = storage
                    .into_data_parts()
                    .elements
                    .execute::<PrimitiveArray>(ctx)?
                    .into_buffer::<u8>();
                (Values::Uuid(bytes), Some("UUID".to_string()))
            }
            DType::Extension(ext) => match ext.metadata_opt::<AnyTemporal>() {
                Some(TemporalMetadata::Date(TimeUnit::Days)) => (
                    Self::fixed(extension_storage(array, PType::I32, ctx)?, ctx)?,
                    Some("Date32".to_string()),
                ),
                Some(TemporalMetadata::Date(TimeUnit::Milliseconds)) => {
                    let millis = extension_storage(array, PType::I64, ctx)?
                        .execute::<PrimitiveArray>(ctx)?;
                    (
                        Values::DateMillis(millis.into_buffer::<i64>()),
                        Some("DateTime".to_string()),
                    )
                }
                Some(TemporalMetadata::Timestamp(unit, _)) => {
                    let name = format!("DateTime64({})", time_scale(*unit)?);
                    (
                        Self::fixed(extension_storage(array, PType::I64, ctx)?, ctx)?,
                        Some(name),
                    )
                }
                Some(TemporalMetadata::Time(unit)) => {
                    let name = format!("Time64({})", time_scale(*unit)?);
                    (
                        Self::fixed(extension_storage(array, PType::I64, ctx)?, ctx)?,
                        Some(name),
                    )
                }
                _ => return Err(vortex_err!("Unsupported ClickHouse export type {dtype}")),
            },
            DType::Decimal(decimal, _) => {
                let name = format!("Decimal({}, {})", decimal.precision(), decimal.scale());
                let array = array.execute::<DecimalArray>(ctx)?;
                let dst_width = match array.precision() {
                    0..=9 => 4,
                    10..=18 => 8,
                    19..=38 => 16,
                    _ => 32,
                };
                (
                    Values::Fixed {
                        bytes: array.buffer_handle().clone().into_host_sync(),
                        src_width: array.values_type().byte_width(),
                        dst_width,
                    },
                    Some(name),
                )
            }
            DType::Binary(_) | DType::Utf8(_) => {
                // A dictionary with more values than rows is left to the canonical decoding,
                // which may take the referenced values without decoding the others.
                let dict = array
                    .as_opt::<Dict>()
                    .filter(|dict| dict.values().len() <= dict.codes().len())
                    .map(|dict| (dict.codes().clone(), dict.values().clone()));
                let values = match dict {
                    Some((codes, values)) => Self::dict_strings(codes, values, &visible, ctx)?,
                    None => {
                        let array = array.execute::<VarBinViewArray>(ctx)?;
                        let byte_len = array.views().iter().zip(visible.iter()).try_fold(
                            0usize,
                            |len, (view, valid)| {
                                len.checked_add(if valid { view.len() as usize } else { 0 })
                                    .ok_or_else(|| vortex_err!("Vortex string column is too large"))
                            },
                        )?;
                        Values::Strings { array, byte_len }
                    }
                };
                (values, Some("String".to_string()))
            }
            DType::List(..) | DType::FixedSizeList(..) => (Self::list(array, &visible, ctx)?, None),
            DType::Map(..) => {
                let entries = array.execute::<MapArray>(ctx)?.into_data_parts().entries;
                (Self::list(entries.into_array(), &visible, ctx)?, None)
            }
            DType::Struct(..) => {
                let array = array.execute::<StructArray>(ctx)?;
                let children = array
                    .iter_unmasked_fields()
                    .map(|array| Self::new(array.clone(), &visible, ctx))
                    .collect::<VortexResult<_>>()?;
                (Values::Struct(children), None)
            }
            _ => return Err(vortex_err!("Unsupported ClickHouse export type {dtype}")),
        };
        Ok(Self {
            validity,
            visible,
            values,
            clickhouse_type: clickhouse_type
                .map(CString::new)
                .transpose()
                .map_err(|e| vortex_err!("Invalid ClickHouse type name: {e}"))?,
        })
    }

    fn list(array: ArrayRef, validity: &Mask, ctx: &mut ExecutionCtx) -> VortexResult<Values> {
        // A null list becomes an empty ClickHouse array. Remove its child range before decoding
        // the elements, including when the storage gives that null list a nonempty range.
        let array = if validity.all_true() {
            array
        } else {
            array.filter(validity.clone())?
        };
        let (child, mut ends) = if let DType::FixedSizeList(_, width, _) = array.dtype() {
            let width = u64::from(*width);
            let ends = (1..=array.len() as u64).map(|i| i * width).collect();
            (
                array
                    .execute::<FixedSizeListArray>(ctx)?
                    .into_data_parts()
                    .elements,
                ends,
            )
        } else if let Some(list) = array.as_opt::<List>() {
            let offsets = list
                .offsets()
                .clone()
                .cast(DType::Primitive(PType::U64, Nullability::NonNullable))?
                .execute::<PrimitiveArray>(ctx)?
                .into_buffer::<u64>();
            vortex_ensure!(
                offsets.len() == array.len() + 1 && offsets.is_sorted(),
                "Invalid Vortex list offsets"
            );
            let begin = offsets[0];
            let end = offsets[array.len()];
            let child = list
                .elements()
                .slice(usize::try_from(begin)?..usize::try_from(end)?)?;
            let ends = if begin == 0 {
                offsets.slice(1..)
            } else {
                offsets[1..].iter().map(|o| o - begin).collect()
            };
            (child, ends)
        } else {
            let view = array
                .execute::<ListViewArray>(ctx)?
                .rebuild(ListViewRebuildMode::MakeZeroCopyToList, ctx)?;
            if view.is_empty() {
                (view.elements().slice(0..0)?, Buffer::empty())
            } else {
                let starts = view
                    .offsets()
                    .clone()
                    .cast(DType::Primitive(PType::U64, Nullability::NonNullable))?
                    .execute::<PrimitiveArray>(ctx)?
                    .into_buffer::<u64>();
                let begin = starts[0];
                let last = view.len() - 1;
                let end = starts[last]
                    .checked_add(view.size_at(last, ctx) as u64)
                    .ok_or_else(|| vortex_err!("Vortex list end offset overflow"))?;
                vortex_ensure!(starts.is_sorted(), "Invalid Vortex list view offsets");
                let child = view
                    .elements()
                    .slice(usize::try_from(begin)?..usize::try_from(end)?)?;
                // A contiguous view's next start is the preceding row's end. Its backing
                // offsets may be too narrow to represent the final end, so append it as u64.
                let ends = starts[1..]
                    .iter()
                    .copied()
                    .chain(std::iter::once(end))
                    .map(|o| o - begin)
                    .collect();
                (child, ends)
            }
        };
        if !validity.all_true() {
            let mut visible_ends = ends.iter();
            let mut end = 0;
            ends = validity
                .iter()
                .map(|valid| {
                    if valid {
                        end = *visible_ends.next().expect("one offset per visible list");
                    }
                    end
                })
                .collect();
        }
        let child_visible = Mask::AllTrue(child.len());
        Ok(Values::List {
            ends,
            child: Box::new(Self::new(child, &child_visible, ctx)?),
        })
    }

    fn dict_strings(
        codes: ArrayRef,
        values: ArrayRef,
        visible: &Mask,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Values> {
        let values = values.execute::<VarBinViewArray>(ctx)?;
        let codes = codes
            .cast(DType::Primitive(PType::U32, codes.dtype().nullability()))?
            .execute::<PrimitiveArray>(ctx)?
            .into_buffer::<u32>();
        // The codes come from the file: a visible row whose code is out of the values fails here,
        // before any code indexes the values. A row that is not visible is never written.
        let views = values.views();
        let mut byte_len = 0usize;
        let mut add = |code: u32| -> VortexResult<()> {
            let view = views.get(code as usize).ok_or_else(|| {
                vortex_err!(
                    "Vortex dictionary code {code} is out of its {} values",
                    views.len()
                )
            })?;
            byte_len = byte_len
                .checked_add(view.len() as usize)
                .ok_or_else(|| vortex_err!("Vortex string column is too large"))?;
            Ok(())
        };
        match visible.bit_buffer() {
            AllOr::All => codes.iter().try_for_each(|&code| add(code))?,
            AllOr::None => {}
            AllOr::Some(bits) => {
                for (codes, word) in codes.chunks(64).zip(bits.chunks().iter_padded()) {
                    for (bit, &code) in codes.iter().enumerate() {
                        if (word >> bit) & 1 != 0 {
                            add(code)?;
                        }
                    }
                }
            }
        }
        Ok(Values::DictStrings {
            values,
            codes,
            byte_len,
        })
    }

    fn fixed(array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Values> {
        let array = array.execute::<PrimitiveArray>(ctx)?;
        let width = array.ptype().byte_width();
        Ok(Values::Fixed {
            bytes: array.buffer_handle().clone().into_host_sync(),
            src_width: width,
            dst_width: width,
        })
    }

    /// The number of rows.
    fn len(&self) -> usize {
        self.validity.len()
    }

    fn children(&self) -> &[FFI_VortexColumn] {
        match &self.values {
            Values::Struct(children) => children,
            Values::List { child, .. } => std::slice::from_ref(child.as_ref()),
            _ => &[],
        }
    }

    fn view(&self, range: Range<usize>) -> FFI_VortexColumnView {
        let rows = range.len();
        let value_bytes = match &self.values {
            Values::Fixed { dst_width, .. } => rows * dst_width,
            Values::Bool(_) => rows,
            Values::Uuid(_) => rows * 16,
            Values::DateMillis(_) => rows * size_of::<u32>(),
            Values::Strings { array, byte_len } => {
                if rows == self.validity.len() {
                    *byte_len
                } else {
                    // The sum for the entire column was checked when decoding the split.
                    array.views()[range.clone()]
                        .iter()
                        .zip(self.visible.slice(range.clone()).iter())
                        .filter_map(|(view, valid)| valid.then_some(view.len() as usize))
                        .sum()
                }
            }
            Values::DictStrings {
                values,
                codes,
                byte_len,
            } => {
                if rows == self.validity.len() {
                    *byte_len
                } else {
                    // Every visible code was checked against the values when decoding the split.
                    let views = values.views();
                    codes[range.clone()]
                        .iter()
                        .zip(self.visible.slice(range.clone()).iter())
                        .filter_map(|(&code, valid)| {
                            valid.then(|| views[code as usize].len() as usize)
                        })
                        .sum()
                }
            }
            _ => 0,
        };

        FFI_VortexColumnView {
            column: self,
            offset: range.start,
            rows,
            value_bytes,
            num_children: self.children().len(),
            clickhouse_type: self
                .clickhouse_type
                .as_ref()
                .map_or(std::ptr::null(), |name| name.as_ptr()),
        }
    }

    fn child_view(&self, range: Range<usize>, index: usize) -> FFI_VortexColumnView {
        let child_range = match &self.values {
            Values::List { ends, .. } => {
                let boundary = |row: usize| ends[..row].last().copied().unwrap_or(0) as usize;
                boundary(range.start)..boundary(range.end)
            }
            _ => range,
        };

        self.children()[index].view(child_range)
    }

    fn write(
        &self,
        view: FFI_VortexColumnView,
        data: &mut [MaybeUninit<u8>],
        offsets: &mut [MaybeUninit<u64>],
        nulls: &mut [MaybeUninit<u8>],
    ) -> VortexResult<()> {
        let len = view.rows;
        let range = view.offset..view.offset + len;
        let validity = self.validity.slice(range.clone());
        let visible = self.visible.slice(range.clone());

        let has_offsets = matches!(
            self.values,
            Values::Strings { .. } | Values::DictStrings { .. } | Values::List { .. }
        );
        vortex_ensure!(
            data.len() == view.value_bytes && offsets.len() == if has_offsets { len } else { 0 },
            "ClickHouse column buffer sizes differ from the Vortex exporter"
        );
        vortex_ensure!(
            nulls.len() == len
                || (nulls.is_empty()
                    && (validity.all_true() || matches!(self.values, Values::List { .. }))),
            "Invalid ClickHouse null map size"
        );
        write_null_map(nulls, &validity);

        match &self.values {
            Values::Fixed {
                bytes,
                src_width,
                dst_width,
            } => {
                let bytes = &bytes[range.start * src_width..range.end * src_width];
                if src_width == dst_width {
                    data.write_copy_of_slice(bytes);
                } else {
                    // Decimal storage can be narrower or wider than its declared precision.
                    resize_integers(data, bytes, *src_width, *dst_width)?;
                }
                clear_hidden_values(data, *dst_width, &visible);
            }
            Values::Bool(bits) => {
                let values = bits.slice(range);
                match visible.bit_buffer() {
                    AllOr::All => write_bits(data, values.chunks().iter_padded()),
                    AllOr::None => data.fill(MaybeUninit::new(0)),
                    AllOr::Some(visible) => write_bits(
                        data,
                        values
                            .chunks()
                            .iter_padded()
                            .zip(visible.chunks().iter_padded())
                            .map(|(values, visible)| values & visible),
                    ),
                }
            }
            Values::Strings { array, .. } => {
                let views = &array.views()[range];
                write_strings(array, |row| &views[row], &visible, data, offsets);
            }
            Values::DictStrings { values, codes, .. } => {
                let views = values.views();
                let codes = &codes[range];
                write_strings(
                    values,
                    |row| &views[codes[row] as usize],
                    &visible,
                    data,
                    offsets,
                );
            }
            Values::DateMillis(millis) => {
                for (dst, millis) in data.as_chunks_mut::<4>().0.iter_mut().zip(&millis[range]) {
                    dst.write_copy_of_slice(&((millis / 1000) as u32).to_ne_bytes());
                }
                clear_hidden_values(data, 4, &visible);
            }
            Values::Uuid(bytes) => {
                // ClickHouse stores each of the two 64-bit halves in reverse byte order.
                for (dst, src) in data
                    .as_chunks_mut::<16>()
                    .0
                    .iter_mut()
                    .zip(&bytes.as_chunks::<16>().0[range])
                {
                    let mut value = *src;
                    value[..8].reverse();
                    value[8..].reverse();
                    dst.write_copy_of_slice(&value);
                }
                clear_hidden_values(data, 16, &visible);
            }
            Values::List { ends, .. } => {
                let base = ends[..range.start].last().copied().unwrap_or(0);
                if base == 0 {
                    offsets.write_copy_of_slice(&ends[range]);
                } else {
                    for (slot, end) in offsets.iter_mut().zip(&ends[range]) {
                        slot.write(end - base);
                    }
                }
            }
            Values::Struct(_) => {}
            Values::Null => return Err(vortex_err!("Vortex field has no writable column buffers")),
        }
        Ok(())
    }
}

/// Writes the bytes of the visible rows one after another and the end offset of every row. The
/// views of `view_of` point into the buffers of `array`.
fn write_strings<'a>(
    array: &'a VarBinViewArray,
    view_of: impl Fn(usize) -> &'a BinaryView,
    visible: &Mask,
    data: &mut [MaybeUninit<u8>],
    offsets: &mut [MaybeUninit<u64>],
) {
    // The data buffers are looked up once, not for every row.
    let buffers: Vec<&[u8]> = (0..array.data_buffers().len())
        .map(|index| array.buffer(index).as_slice())
        .collect();
    let mut pos = 0;
    let mut copy = |view: &BinaryView, pos: &mut usize| {
        let bytes = if view.is_inlined() {
            // Copying all inlined bytes is cheaper than copying the exact length. The bytes after
            // the value belong to the next values, which are written later.
            let inlined = view.as_inlined();
            if *pos + inlined.data.len() <= data.len() {
                data[*pos..*pos + inlined.data.len()].write_copy_of_slice(&inlined.data);
                *pos += inlined.size as usize;
                return;
            }
            inlined.value()
        } else {
            let view = view.as_view();
            &buffers[view.buffer_index as usize][view.as_range()]
        };
        data[*pos..*pos + bytes.len()].write_copy_of_slice(bytes);
        *pos += bytes.len();
    };
    match visible.bit_buffer() {
        AllOr::All => {
            for (row, off) in offsets.iter_mut().enumerate() {
                copy(view_of(row), &mut pos);
                off.write(pos as u64);
            }
        }
        AllOr::None => offsets.fill(MaybeUninit::new(0)),
        AllOr::Some(bits) => {
            for (chunk, (offsets, word)) in offsets
                .chunks_mut(64)
                .zip(bits.chunks().iter_padded())
                .enumerate()
            {
                for (bit, off) in offsets.iter_mut().enumerate() {
                    if (word >> bit) & 1 != 0 {
                        copy(view_of(chunk * 64 + bit), &mut pos);
                    }
                    off.write(pos as u64);
                }
            }
        }
    }
}

/// Writes 1 for a null row and 0 otherwise.
fn write_null_map(nulls: &mut [MaybeUninit<u8>], validity: &Mask) {
    if nulls.is_empty() {
        return;
    }
    match validity.bit_buffer() {
        AllOr::All => nulls.fill(MaybeUninit::new(0)),
        AllOr::None => nulls.fill(MaybeUninit::new(1)),
        AllOr::Some(bits) => write_bits(nulls, bits.chunks().iter_padded().map(|word| !word)),
    }
}

/// Writes one byte, 0 or 1, for each bit of `words`, the least significant bit first. The bits of
/// each byte of a word are spread into 8 bytes at once, as `expandBitmapToBytes` of the Arrow IPC
/// reader does.
fn write_bits(out: &mut [MaybeUninit<u8>], words: impl Iterator<Item = u64>) {
    for (slots, word) in out.chunks_mut(64).zip(words) {
        if slots.len() == 64 {
            for (slots, byte) in slots
                .as_chunks_mut::<8>()
                .0
                .iter_mut()
                .zip(word.to_le_bytes())
            {
                let mut bytes = u64::from(byte);
                bytes = (bytes | (bytes << 28)) & 0x0000_000f_0000_000f;
                bytes = (bytes | (bytes << 14)) & 0x0003_0003_0003_0003;
                bytes = (bytes | (bytes << 7)) & 0x0101_0101_0101_0101;
                slots.write_copy_of_slice(&bytes.to_le_bytes());
            }
        } else {
            for (bit, slot) in slots.iter_mut().enumerate() {
                slot.write(((word >> bit) & 1) as u8);
            }
        }
    }
}

/// Copies little-endian signed integers of `src_width` bytes into integers of `dst_width` bytes,
/// extending the sign or dropping the high bytes. Each pair of widths gets its own loop, because
/// a loop over widths known only at run time copies the values one by one.
fn resize_integers(
    data: &mut [MaybeUninit<u8>],
    bytes: &[u8],
    src_width: usize,
    dst_width: usize,
) -> VortexResult<()> {
    fn resize<const S: usize, const D: usize>(data: &mut [MaybeUninit<u8>], bytes: &[u8]) {
        for (dst, src) in data
            .as_chunks_mut::<D>()
            .0
            .iter_mut()
            .zip(bytes.as_chunks::<S>().0)
        {
            let sign = ((src[S - 1] as i8) >> 7) as u8;
            for (k, slot) in dst.iter_mut().enumerate() {
                slot.write(if k < S { src[k] } else { sign });
            }
        }
    }
    macro_rules! dispatch {
        ($(($s:literal, $d:literal)),*) => {
            match (src_width, dst_width) {
                $(($s, $d) => resize::<$s, $d>(data, bytes),)*
                _ => {
                    return Err(vortex_err!(
                        "Cannot write a {src_width}-byte Vortex decimal as {dst_width} bytes"
                    ))
                }
            }
        };
    }
    dispatch!(
        (1, 4),
        (2, 4),
        (8, 4),
        (16, 4),
        (32, 4),
        (1, 8),
        (2, 8),
        (4, 8),
        (16, 8),
        (32, 8),
        (1, 16),
        (2, 16),
        (4, 16),
        (8, 16),
        (32, 16),
        (1, 32),
        (2, 32),
        (4, 32),
        (8, 32),
        (16, 32)
    );
    Ok(())
}

/// Sets the values of the rows that `visible` hides to zero, the default value that ClickHouse
/// expects under a null. Only the hidden rows are visited, and each width gets its own loop, so that
/// a value is not cleared by a call of `memset`.
fn clear_hidden_values(data: &mut [MaybeUninit<u8>], width: usize, visible: &Mask) {
    fn clear<const W: usize>(data: &mut [MaybeUninit<u8>], bits: &BitBuffer) {
        let values = data.as_chunks_mut::<W>().0;
        for (index, word) in bits.chunks().iter_padded().enumerate() {
            let mut hidden = !word;
            while hidden != 0 {
                let row = index * 64 + hidden.trailing_zeros() as usize;
                if row >= values.len() {
                    break;
                }
                values[row] = [MaybeUninit::new(0); W];
                hidden &= hidden - 1;
            }
        }
    }
    match visible.bit_buffer() {
        AllOr::All => {}
        AllOr::None => data.fill(MaybeUninit::new(0)),
        AllOr::Some(bits) => match width {
            1 => clear::<1>(data, bits),
            2 => clear::<2>(data, bits),
            4 => clear::<4>(data, bits),
            8 => clear::<8>(data, bits),
            16 => clear::<16>(data, bits),
            32 => clear::<32>(data, bits),
            _ => {
                for (row, chunk) in data.chunks_exact_mut(width).enumerate() {
                    if !bits.value(row) {
                        chunk.fill(MaybeUninit::new(0));
                    }
                }
            }
        },
    }
}

fn primitive_type(ptype: PType) -> VortexResult<&'static str> {
    Ok(match ptype {
        PType::U8 => "UInt8",
        PType::U16 => "UInt16",
        PType::U32 => "UInt32",
        PType::U64 => "UInt64",
        PType::I8 => "Int8",
        PType::I16 => "Int16",
        PType::I32 => "Int32",
        PType::I64 => "Int64",
        PType::F32 => "Float32",
        PType::F64 => "Float64",
        PType::F16 => return Err(vortex_err!("ClickHouse has no 16-bit float")),
    })
}

/// The storage values of an extension array as `ptype`. Vortex does not cast an extension array to its storage type,
/// the storage is read explicitly.
fn extension_storage(
    array: ArrayRef,
    ptype: PType,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let nullability = array.dtype().nullability();
    array
        .execute::<ExtensionArray>(ctx)?
        .storage_array()
        .clone()
        .cast(DType::Primitive(ptype, nullability))
}

/// The number of decimal digits of a time unit below one second.
fn time_scale(unit: TimeUnit) -> VortexResult<u32> {
    Ok(match unit {
        TimeUnit::Seconds => 0,
        TimeUnit::Milliseconds => 3,
        TimeUnit::Microseconds => 6,
        TimeUnit::Nanoseconds => 9,
        TimeUnit::Days => return Err(vortex_err!("A time unit of days has no ClickHouse scale")),
    })
}

/// The decoded columns of a split and the next row to export.
// The C representation gives the chunk callback the same CFI type name in Rust and C++.
#[repr(C)]
pub struct FFI_VortexSplit {
    root: FFI_VortexColumn,
    offset: usize,
}

impl FFI_VortexSplit {
    pub(crate) fn new(root: FFI_VortexColumn) -> Self {
        Self { root, offset: 0 }
    }

    /// The view of the next block of up to `max_rows` rows, and whether it is the last one.
    fn next(&mut self, max_rows: usize) -> (FFI_VortexColumnView, bool) {
        let rows = self.root.len();
        let end = self.offset.saturating_add(max_rows).min(rows);
        let view = self.root.view(self.offset..end);
        self.offset = end;
        (view, end == rows)
    }
}

/// For the tests, which read a split several times in blocks of different sizes.
#[cfg(test)]
impl FFI_VortexSplit {
    /// The number of rows that `vortex_ffi_split_next` has not returned yet.
    pub(crate) fn rows_left(&self) -> usize {
        self.root.len() - self.offset
    }

    /// The first row that `vortex_ffi_split_next` returns next.
    pub(crate) fn offset(&self) -> usize {
        self.offset
    }

    /// Makes `vortex_ffi_split_next` return the rows from `offset` again.
    pub(crate) fn rewind(&mut self, offset: usize) {
        self.offset = offset;
    }
}

/// A borrowed row range and the dimensions needed to allocate its ClickHouse buffers.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct FFI_VortexColumnView {
    pub column: *const FFI_VortexColumn,
    pub offset: usize,
    pub rows: usize,
    pub value_bytes: usize,
    pub num_children: usize,
    /// The ClickHouse type of the values that `vortex_ffi_column_write` writes, or null if the
    /// column writes no values. A timestamp type has no time zone.
    pub clickhouse_type: *const c_char,
}

/// Takes the next block of up to `max_rows` rows and sets `last` when no rows are left. The view
/// and its children are valid until `on_chunk` returns, or for a split of
/// `vortex_ffi_reader_min_max`, until it is freed.
///
/// # Safety
/// `split` must be the split of the current `on_chunk` call or a live one of
/// `vortex_ffi_reader_min_max`, `max_rows` must be positive, and `last` must be writable.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_split_next(
    split: *mut FFI_VortexSplit,
    max_rows: usize,
    last: *mut bool,
) -> FFI_VortexColumnView {
    let split = unsafe { &mut *split };

    let (view, is_last) = split.next(max_rows);
    unsafe { *last = is_last };
    view
}

/// Frees a split of `vortex_ffi_reader_min_max`. The split of an `on_chunk` call is the scan's.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_split_free(split: *mut FFI_VortexSplit) {
    if !split.is_null() {
        let _drop_deferred = DropDeferredOnExit;
        unsafe { drop(Box::from_raw(split)) };
    }
}

/// Returns a child view covering the parent rows or their list elements.
///
/// # Safety
/// `view` must be an unmodified view of a live split and `index` must be below `num_children`.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_column_child(
    view: FFI_VortexColumnView,
    index: usize,
) -> FFI_VortexColumnView {
    unsafe { &*view.column }.child_view(view.offset..view.offset + view.rows, index)
}

/// Fills the host column's value storage, end offsets and byte null map.
///
/// # Safety
/// `view` must be an unmodified view of a live split. Each output buffer
/// must be disjoint, aligned and writable for its given length. Empty buffers may be null.
/// A non-null `error` must point to a writable error pointer.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_column_write(
    view: FFI_VortexColumnView,
    values: *mut u8,
    value_bytes: usize,
    offsets: *mut u64,
    num_offsets: usize,
    nulls: *mut u8,
    num_nulls: usize,
    error: *mut *mut c_char,
) -> i32 {
    unsafe fn buffer<'a, T>(ptr: *mut T, len: usize) -> &'a mut [std::mem::MaybeUninit<T>] {
        if len == 0 {
            &mut []
        } else {
            unsafe { std::slice::from_raw_parts_mut(ptr.cast(), len) }
        }
    }
    unsafe {
        ffi_wrap(error, -1, || {
            (*view.column)
                .write(
                    view,
                    buffer(values, value_bytes),
                    buffer(offsets, num_offsets),
                    buffer(nulls, num_nulls),
                )
                .map_err(|e| e.to_string())?;
            Ok(0)
        })
    }
}
