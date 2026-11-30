//! Exports a scan split into ClickHouse column buffers. The split owns the decoded Vortex buffers
//! while the host exports successive row ranges. Only the host allocates storage for the
//! resulting columns.

use std::ffi::CString;
use std::mem::MaybeUninit;
use std::ops::Range;

use super::FFI_VortexColumnView;

use vortex::array::arrays::bool::BoolArrayExt;
use vortex::array::arrays::extension::ExtensionArrayExt;
use vortex::array::arrays::list::ListArraySlotsExt;
use vortex::array::arrays::listview::{
    ListViewArrayExt, ListViewArraySlotsExt, ListViewRebuildMode,
};
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::array::arrays::{
    BoolArray, DecimalArray, ExtensionArray, FixedSizeListArray, List, ListViewArray, MapArray,
    PrimitiveArray, StructArray, VarBinViewArray,
};
use vortex::array::builtins::ArrayBuiltins;
use vortex::array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex::buffer::{BitBuffer, Buffer, ByteBuffer};
use vortex::dtype::{DType, Nullability, PType};
use vortex::error::{vortex_ensure, vortex_err, VortexResult};
use vortex::extension::datetime::{AnyTemporal, TemporalMetadata, TimeUnit};
use vortex::extension::uuid::Uuid;
use vortex::mask::Mask;

/// A decoded column owned by the split.
#[repr(C)]
pub struct FFI_VortexColumn {
    pub(super) validity: Mask,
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
        /// The lengths of the shortest and the longest visible value, or `usize::MAX` and 0 if no
        /// value is visible.
        min_len: usize,
        max_len: usize,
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
    pub(super) fn batch(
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
                    Self::fixed(
                        array.cast(DType::Primitive(PType::I32, dtype.nullability()))?,
                        ctx,
                    )?,
                    Some("Date32".to_string()),
                ),
                Some(TemporalMetadata::Date(TimeUnit::Milliseconds)) => {
                    let millis = array
                        .cast(DType::Primitive(PType::I64, dtype.nullability()))?
                        .execute::<PrimitiveArray>(ctx)?;
                    (
                        Values::DateMillis(millis.into_buffer::<i64>()),
                        Some("DateTime".to_string()),
                    )
                }
                Some(TemporalMetadata::Timestamp(unit, _)) => (
                    Self::fixed(
                        array.cast(DType::Primitive(PType::I64, dtype.nullability()))?,
                        ctx,
                    )?,
                    Some(format!("DateTime64({})", time_scale(*unit)?)),
                ),
                Some(TemporalMetadata::Time(unit)) => (
                    Self::fixed(
                        array.cast(DType::Primitive(PType::I64, dtype.nullability()))?,
                        ctx,
                    )?,
                    Some(format!("Time64({})", time_scale(*unit)?)),
                ),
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
                let array = array.execute::<VarBinViewArray>(ctx)?;
                let (mut byte_len, mut min_len, mut max_len) = (0usize, usize::MAX, 0);
                for (view, valid) in array.views().iter().zip(visible.iter()) {
                    if valid {
                        let len = view.len() as usize;
                        byte_len = byte_len
                            .checked_add(len)
                            .ok_or_else(|| vortex_err!("Vortex string column is too large"))?;
                        min_len = min_len.min(len);
                        max_len = max_len.max(len);
                    }
                }
                (
                    Values::Strings {
                        array,
                        byte_len,
                        min_len,
                        max_len,
                    },
                    Some("String".to_string()),
                )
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
                    .checked_add(view.size_at(last) as u64)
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

    fn fixed(array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Values> {
        let array = array.execute::<PrimitiveArray>(ctx)?;
        let width = array.ptype().byte_width();
        Ok(Values::Fixed {
            bytes: array.buffer_handle().clone().into_host_sync(),
            src_width: width,
            dst_width: width,
        })
    }

    fn children(&self) -> &[FFI_VortexColumn] {
        match &self.values {
            Values::Struct(children) => children,
            Values::List { child, .. } => std::slice::from_ref(child.as_ref()),
            _ => &[],
        }
    }

    pub(super) fn view(&self, range: Range<usize>) -> FFI_VortexColumnView {
        let rows = range.len();
        let value_bytes = match &self.values {
            Values::Fixed { dst_width, .. } => rows * dst_width,
            Values::Bool(_) => rows,
            Values::Uuid(_) => rows * 16,
            Values::DateMillis(_) => rows * size_of::<u32>(),
            Values::Strings {
                array, byte_len, ..
            } => {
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

    pub(super) fn child_view(&self, range: Range<usize>, index: usize) -> FFI_VortexColumnView {
        let child_range = match &self.values {
            Values::List { ends, .. } => {
                let boundary = |row: usize| ends[..row].last().copied().unwrap_or(0) as usize;
                boundary(range.start)..boundary(range.end)
            }
            _ => range,
        };

        self.children()[index].view(child_range)
    }

    /// Whether every visible value is `width` bytes long. The column holds the whole split, so the
    /// answer is the same for every block of the split.
    pub(super) fn values_have_width(&self, width: usize) -> bool {
        match self.values {
            Values::Strings {
                min_len, max_len, ..
            } => min_len >= width && max_len <= width,
            _ => false,
        }
    }

    pub(super) fn write(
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

        let has_offsets = matches!(self.values, Values::Strings { .. } | Values::List { .. });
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
        for (slot, valid) in nulls.iter_mut().zip(validity.iter()) {
            slot.write(u8::from(!valid));
        }

        match &self.values {
            Values::Fixed {
                bytes,
                src_width,
                dst_width,
            } => {
                let bytes = &bytes[range.start * src_width..range.end * src_width];
                if src_width == dst_width && visible.all_true() {
                    data.write_copy_of_slice(bytes);
                } else {
                    for ((dst, src), valid) in data
                        .chunks_exact_mut(*dst_width)
                        .zip(bytes.chunks_exact(*src_width))
                        .zip(visible.iter())
                    {
                        if valid {
                            // Decimal storage can be narrower or wider than its declared precision.
                            // Both engines store the signed integer in little-endian order.
                            if dst_width > src_width {
                                dst.fill(MaybeUninit::new(if src[src_width - 1] & 0x80 != 0 {
                                    0xff
                                } else {
                                    0
                                }));
                            }
                            let width = (*dst_width).min(*src_width);
                            dst[..width].write_copy_of_slice(&src[..width]);
                        } else {
                            dst.fill(MaybeUninit::new(0));
                        }
                    }
                }
            }
            Values::Bool(bits) => {
                for ((dst, bit), valid) in data
                    .iter_mut()
                    .zip(bits.slice(range).iter())
                    .zip(visible.iter())
                {
                    dst.write(u8::from(valid && bit));
                }
            }
            Values::Strings { array, .. } => {
                let mut pos = 0;
                for ((off, view), valid) in offsets
                    .iter_mut()
                    .zip(&array.views()[range])
                    .zip(visible.iter())
                {
                    if valid {
                        let bytes = if view.is_inlined() {
                            view.as_inlined().value()
                        } else {
                            let view = view.as_view();
                            &array.buffer(view.buffer_index as usize)[view.as_range()]
                        };
                        data[pos..pos + bytes.len()].write_copy_of_slice(bytes);
                        pos += bytes.len();
                    }
                    off.write(pos as u64);
                }
            }
            Values::DateMillis(millis) => {
                for ((dst, millis), valid) in data
                    .as_chunks_mut::<4>()
                    .0
                    .iter_mut()
                    .zip(&millis[range])
                    .zip(visible.iter())
                {
                    let seconds = if valid { (millis / 1000) as u32 } else { 0 };
                    dst.write_copy_of_slice(&seconds.to_ne_bytes());
                }
            }
            Values::Uuid(bytes) => {
                // ClickHouse stores each of the two 64-bit halves in reverse byte order.
                for ((dst, src), valid) in data
                    .as_chunks_mut::<16>()
                    .0
                    .iter_mut()
                    .zip(&bytes.as_chunks::<16>().0[range])
                    .zip(visible.iter())
                {
                    for (slot, value) in dst
                        .iter_mut()
                        .zip(src[..8].iter().rev().chain(src[8..].iter().rev()))
                    {
                        slot.write(if valid { *value } else { 0 });
                    }
                }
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
