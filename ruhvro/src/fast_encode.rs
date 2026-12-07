//! Fast-path Arrow → Avro encoder. Symmetric to [`crate::fast_decode`].
//!
//! Walks Arrow arrays + Avro schema in lockstep and writes wire bytes directly
//! into a per-row buffer, skipping `apache_avro::types::Value` construction.
//!
//! Same supported subset as the decoder: primitives, logical types, enum,
//! nested record, 2-variant null unions, N-variant sparse unions.
//!
//! The per-row writers trust the Arrow data: they never look at the null
//! buffer of a non-nullable Avro type. [`check_record_nulls`] runs first and
//! rejects any null the writers would otherwise turn into a default value
//! (issue #18). See the "Null validation" section.

use crate::fast_decode;
use anyhow::{anyhow, bail, Result};
use apache_avro::schema::{EnumSchema, RecordSchema, SchemaKind, UnionSchema};
use apache_avro::Schema as AvroSchema;
use arrow::array::{
    Array, ArrayRef, BooleanArray, Date32Array, Float32Array, Float64Array, GenericBinaryArray,
    GenericBinaryBuilder, Int32Array, Int64Array, ListArray, MapArray, StringArray, StructArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, UnionArray,
};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::datatypes::DataType;
use std::collections::HashMap;

/// Same subset as [`fast_decode::is_supported`] — schemas must match shapes on
/// both directions.
pub fn is_supported(schema: &AvroSchema) -> bool {
    fast_decode::is_supported(schema)
}

/// Per-chunk fast serialize. Caller must have verified [`is_supported`].
///
/// `row_offset` is the index of this chunk's first row within the whole
/// `RecordBatch`; it is only used to report the failing row in errors.
pub fn serialize_chunk(
    schema: &AvroSchema,
    struct_arry: &ArrayRef,
    row_offset: usize,
) -> Result<GenericBinaryArray<i32>> {
    let sa = struct_arry
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| anyhow!("fast_encode: expected StructArray"))?;
    let rs = match schema {
        AvroSchema::Record(rs) => rs,
        _ => bail!("fast_encode: top-level schema must be a Record"),
    };
    // Build first: it reports missing columns and type mismatches, which the
    // null check below then doesn't have to handle.
    let encoder = build_record_encoder(rs, sa)?;
    if let Err(v) = check_record_nulls(rs, sa, None, "") {
        bail!(
            "row {}: null value for non-nullable Avro field '{}' (make it nullable in the \
             Avro schema, e.g. [\"null\", ...], or fill the nulls before serializing)",
            row_offset + v.index,
            v.path
        );
    }
    let n = sa.len();

    // Rough capacity hint: assume ~32 bytes per record on average. Both
    // buffers grow as needed; the hint just amortizes early reallocs.
    let mut builder = GenericBinaryBuilder::<i32>::with_capacity(n, n * 32);
    let mut row_buf: Vec<u8> = Vec::with_capacity(64);

    for i in 0..n {
        row_buf.clear();
        encoder.write_record(&mut row_buf, i)?;
        builder.append_value(&row_buf);
    }
    Ok(builder.finish())
}

// ============================================================================
// Encoder tree
// ============================================================================

enum FieldEncoder<'a> {
    // ---- primitives ----
    Int(&'a Int32Array),
    Long(&'a Int64Array),
    Float(&'a Float32Array),
    Double(&'a Float64Array),
    Bool(&'a BooleanArray),
    String(&'a StringArray),

    // ---- logical types (same wire as int/long) ----
    Date(&'a Date32Array),
    TimestampMillis(&'a TimestampMillisecondArray),
    TimestampMicros(&'a TimestampMicrosecondArray),

    // ---- enum: arrow holds the symbol name; encode as zigzag index ----
    Enum {
        array: &'a StringArray,
        symbol_to_idx: HashMap<&'a str, i64>,
    },

    // ---- 2-variant null unions over the inline types ----
    NullableInt { array: &'a Int32Array, null_first: bool },
    NullableLong { array: &'a Int64Array, null_first: bool },
    NullableFloat { array: &'a Float32Array, null_first: bool },
    NullableDouble { array: &'a Float64Array, null_first: bool },
    NullableBool { array: &'a BooleanArray, null_first: bool },
    NullableString { array: &'a StringArray, null_first: bool },
    NullableDate { array: &'a Date32Array, null_first: bool },
    NullableTimestampMillis {
        array: &'a TimestampMillisecondArray,
        null_first: bool,
    },
    NullableTimestampMicros {
        array: &'a TimestampMicrosecondArray,
        null_first: bool,
    },
    NullableEnum {
        array: &'a StringArray,
        symbol_to_idx: HashMap<&'a str, i64>,
        null_first: bool,
    },

    // ---- Null variant inside a union (no bytes written) ----
    Null,

    // ---- nested record ----
    Record(Box<RecordEncoder<'a>>),
    NullableRecord {
        encoder: Box<RecordEncoder<'a>>,
        null_first: bool,
    },

    // ---- N-variant sparse union ----
    Union(Box<UnionEncoder<'a>>),

    // ---- array<T> / nullable array<T> ----
    List(Box<ListEncoder<'a>>),
    NullableList { encoder: Box<ListEncoder<'a>>, null_first: bool },

    // ---- map<string, T> / nullable map<string, T> ----
    Map(Box<MapEncoder<'a>>),
    NullableMap { encoder: Box<MapEncoder<'a>>, null_first: bool },
}

struct RecordEncoder<'a> {
    children: Vec<FieldEncoder<'a>>,
    /// `Some` for nested-nullable records — the StructArray's own null buffer.
    /// `None` for top-level (or non-nullable nested) records.
    nulls: Option<&'a arrow::buffer::NullBuffer>,
}

struct UnionEncoder<'a> {
    /// Per-row Arrow type id; for sparse unions this also points into `children`.
    type_ids: &'a [i8],
    children: Vec<FieldEncoder<'a>>,
}

struct ListEncoder<'a> {
    array: &'a ListArray,
    inner: FieldEncoder<'a>,
}

struct MapEncoder<'a> {
    array: &'a MapArray,
    /// Keys are always strings in Avro (and in the Arrow representation
    /// produced by schema::translate).
    keys: &'a StringArray,
    values: FieldEncoder<'a>,
}

// ============================================================================
// Construction
// ============================================================================

fn build_record_encoder<'a>(
    rs: &'a RecordSchema,
    sa: &'a StructArray,
) -> Result<RecordEncoder<'a>> {
    // Match arrow columns to avro fields by NAME, not position — same behavior
    // as serialization_containers::StructArrayContainer::try_new. This makes
    // reordered RecordBatches work and produces a clean error for missing
    // columns.
    let arrow_name_to_idx: HashMap<&str, usize> = sa
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| (f.name().as_str(), i))
        .collect();
    let mut children = Vec::with_capacity(rs.fields.len());
    for field in rs.fields.iter() {
        let arrow_idx = arrow_name_to_idx
            .get(field.name.as_str())
            .ok_or_else(|| {
                let available: Vec<&str> =
                    sa.fields().iter().map(|f| f.name().as_str()).collect();
                anyhow!(
                    "Arrow struct missing column '{}' required by Avro schema. Available columns: {:?}",
                    field.name,
                    available
                )
            })?;
        children.push(build_field_encoder(&field.schema, sa.column(*arrow_idx))?);
    }
    // Top-level RecordEncoder doesn't carry its own null buffer; nullability
    // is handled by the parent NullableRecord wrapper (which reads the struct
    // array's nulls).
    Ok(RecordEncoder {
        children,
        nulls: None,
    })
}

fn build_field_encoder<'a>(
    schema: &'a AvroSchema,
    array: &'a ArrayRef,
) -> Result<FieldEncoder<'a>> {
    Ok(match schema {
        AvroSchema::Int => FieldEncoder::Int(downcast(array)?),
        AvroSchema::Long => FieldEncoder::Long(downcast(array)?),
        AvroSchema::Float => FieldEncoder::Float(downcast(array)?),
        AvroSchema::Double => FieldEncoder::Double(downcast(array)?),
        AvroSchema::Boolean => FieldEncoder::Bool(downcast(array)?),
        AvroSchema::String => FieldEncoder::String(downcast(array)?),
        AvroSchema::Date => FieldEncoder::Date(downcast(array)?),
        AvroSchema::TimestampMillis => FieldEncoder::TimestampMillis(downcast(array)?),
        AvroSchema::TimestampMicros => FieldEncoder::TimestampMicros(downcast(array)?),
        AvroSchema::Enum(EnumSchema { symbols, .. }) => FieldEncoder::Enum {
            array: downcast(array)?,
            symbol_to_idx: build_symbol_map(symbols),
        },
        AvroSchema::Null => FieldEncoder::Null,
        AvroSchema::Record(rs) => {
            let sa = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| anyhow!("fast_encode: expected StructArray for record"))?;
            let mut inner = build_record_encoder(rs, sa)?;
            // Non-null record nested directly (not via null union): no parent
            // null tracking needed.
            inner.nulls = None;
            FieldEncoder::Record(Box::new(inner))
        }
        AvroSchema::Union(u) => build_union_encoder(u, array)?,
        AvroSchema::Array(a) => FieldEncoder::List(Box::new(build_list_encoder(&a.items, array)?)),
        AvroSchema::Map(m) => FieldEncoder::Map(Box::new(build_map_encoder(&m.types, array)?)),
        other => bail!("fast_encode: unsupported schema: {other:?}"),
    })
}

fn build_list_encoder<'a>(
    item_schema: &'a AvroSchema,
    array: &'a ArrayRef,
) -> Result<ListEncoder<'a>> {
    let la = array
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| anyhow!("fast_encode: expected ListArray for array schema"))?;
    let inner = build_field_encoder(item_schema, la.values())?;
    Ok(ListEncoder { array: la, inner })
}

fn build_map_encoder<'a>(
    value_schema: &'a AvroSchema,
    array: &'a ArrayRef,
) -> Result<MapEncoder<'a>> {
    let ma = array
        .as_any()
        .downcast_ref::<MapArray>()
        .ok_or_else(|| anyhow!("fast_encode: expected MapArray for map schema"))?;
    let keys = ma
        .keys()
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| anyhow!("fast_encode: map keys must be StringArray"))?;
    // ma.values() returns &ArrayRef.
    let values = build_field_encoder(value_schema, ma.values())?;
    Ok(MapEncoder { array: ma, keys, values })
}

fn build_union_encoder<'a>(
    u: &'a UnionSchema,
    array: &'a ArrayRef,
) -> Result<FieldEncoder<'a>> {
    // 2-variant null union becomes a nullable inner-type encoder.
    if let Some((inner, null_first)) = split_null_union(u) {
        return build_nullable_encoder(inner, array, null_first);
    }
    // N-variant sparse union: Arrow side is a UnionArray.
    let ua = array
        .as_any()
        .downcast_ref::<UnionArray>()
        .ok_or_else(|| anyhow!("fast_encode: expected UnionArray for multi-variant union"))?;
    let type_ids: &[i8] = ua.type_ids();
    let variants = u.variants();
    let mut children = Vec::with_capacity(variants.len());
    for (i, variant) in variants.iter().enumerate() {
        // schema::translate emits type_ids 0..N in order; we rely on that here.
        let child_arr = ua.child(i as i8);
        children.push(build_field_encoder(variant, child_arr)?);
    }
    Ok(FieldEncoder::Union(Box::new(UnionEncoder {
        type_ids,
        children,
    })))
}

fn build_nullable_encoder<'a>(
    inner: &'a AvroSchema,
    array: &'a ArrayRef,
    null_first: bool,
) -> Result<FieldEncoder<'a>> {
    Ok(match inner {
        AvroSchema::Int => FieldEncoder::NullableInt {
            array: downcast(array)?,
            null_first,
        },
        AvroSchema::Long => FieldEncoder::NullableLong {
            array: downcast(array)?,
            null_first,
        },
        AvroSchema::Float => FieldEncoder::NullableFloat {
            array: downcast(array)?,
            null_first,
        },
        AvroSchema::Double => FieldEncoder::NullableDouble {
            array: downcast(array)?,
            null_first,
        },
        AvroSchema::Boolean => FieldEncoder::NullableBool {
            array: downcast(array)?,
            null_first,
        },
        AvroSchema::String => FieldEncoder::NullableString {
            array: downcast(array)?,
            null_first,
        },
        AvroSchema::Date => FieldEncoder::NullableDate {
            array: downcast(array)?,
            null_first,
        },
        AvroSchema::TimestampMillis => FieldEncoder::NullableTimestampMillis {
            array: downcast(array)?,
            null_first,
        },
        AvroSchema::TimestampMicros => FieldEncoder::NullableTimestampMicros {
            array: downcast(array)?,
            null_first,
        },
        AvroSchema::Enum(EnumSchema { symbols, .. }) => FieldEncoder::NullableEnum {
            array: downcast(array)?,
            symbol_to_idx: build_symbol_map(symbols),
            null_first,
        },
        AvroSchema::Record(rs) => {
            let sa = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| anyhow!("fast_encode: expected StructArray for record"))?;
            let mut inner_enc = build_record_encoder(rs, sa)?;
            inner_enc.nulls = sa.nulls();
            FieldEncoder::NullableRecord {
                encoder: Box::new(inner_enc),
                null_first,
            }
        }
        AvroSchema::Array(a) => FieldEncoder::NullableList {
            encoder: Box::new(build_list_encoder(&a.items, array)?),
            null_first,
        },
        AvroSchema::Map(m) => FieldEncoder::NullableMap {
            encoder: Box::new(build_map_encoder(&m.types, array)?),
            null_first,
        },
        other => bail!("fast_encode: unsupported nullable inner type: {other:?}"),
    })
}

fn build_symbol_map(symbols: &[String]) -> HashMap<&str, i64> {
    symbols
        .iter()
        .enumerate()
        .map(|(i, s)| (s.as_str(), i as i64))
        .collect()
}

fn downcast<'a, T: Array + 'static>(array: &'a ArrayRef) -> Result<&'a T> {
    array
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| anyhow!("fast_encode: arrow array downcast failed"))
}

fn split_null_union(u: &UnionSchema) -> Option<(&AvroSchema, bool)> {
    let variants = u.variants();
    if variants.len() != 2 {
        return None;
    }
    match (&variants[0], &variants[1]) {
        (AvroSchema::Null, other) => Some((other, true)),
        (other, AvroSchema::Null) => Some((other, false)),
        _ => None,
    }
}

// ============================================================================
// Null validation (issue #18)
// ============================================================================
//
// Every non-union Avro type is non-nullable, but Arrow nullability is no guide
// to it: `schema::translate` marks every child of a nullable record and every
// list item nullable, and callers may declare any column nullable. So before
// encoding, walk the schema and the arrays together and fail if any slot the
// writers will actually *write* is null under a non-nullable type.
//
// "Will be written" matters. The children of a null nullable record, and the
// branches a sparse union row did not select, legitimately hold nulls; the
// writers never touch them. So the walk carries a `written` mask, the set of
// slots of the current array that get encoded (`None` = all of them):
//
//   * nullable union ["null", T]: T's children are written only where the
//     value itself is valid (`written AND validity`);
//   * N-variant union: branch i is written where `type_id == i`;
//   * array / map: an element is written when its parent row is, expanded
//     through the offsets.
//
// All of this is word-at-a-time bitmap work, done once per chunk. The per-row
// writers are untouched, and a batch with no nulls anywhere is cleared by
// `has_nulls_deep` before any mask is built.

/// First written null found by the walk: the slot index *at the top level*
/// (list/map levels map element indices back to their parent row on the way
/// up) and the Avro path of the field, e.g. `quote.price`, `tags[]` (array
/// item), `attrs{}` (map value), `u<int>` (union branch).
#[derive(Debug)]
struct NullViolation {
    index: usize,
    path: String,
}

impl NullViolation {
    /// Map an element index of a list/map's child array to the row that owns
    /// it. Error path only.
    fn into_parent_row(mut self, offsets: &[i32]) -> Self {
        let idx = self.index;
        self.index = offsets.partition_point(|&o| o as usize <= idx) - 1;
        self
    }
}

type NullCheck = std::result::Result<(), NullViolation>;

/// The null check runs after `build_record_encoder`, which has already
/// downcast every array it visits and bailed on a mismatch.
const VERIFIED: &str = "array type verified by build_record_encoder";

fn check_record_nulls(
    rs: &RecordSchema,
    sa: &StructArray,
    written: Option<&BooleanBuffer>,
    path: &str,
) -> NullCheck {
    for field in &rs.fields {
        // Columns are matched by name, as in `build_record_encoder`, which has
        // already rejected missing ones.
        let Some(column) = sa.column_by_name(&field.name) else {
            continue;
        };
        let field_path = if path.is_empty() {
            field.name.clone()
        } else {
            format!("{path}.{}", field.name)
        };
        check_field_nulls(&field.schema, column, written, &field_path)?;
    }
    Ok(())
}

fn check_field_nulls(
    schema: &AvroSchema,
    array: &ArrayRef,
    written: Option<&BooleanBuffer>,
    path: &str,
) -> NullCheck {
    if !has_nulls_deep(array.as_ref()) {
        return Ok(());
    }
    match schema {
        AvroSchema::Null => Ok(()),
        AvroSchema::Union(u) => match split_null_union(u) {
            // ["null", T]: a null here is fine; T's insides are written only
            // where the value is present.
            Some((inner, _)) => {
                let present = and_valid(written, array.nulls());
                check_children_nulls(inner, array, present.as_ref(), path)
            }
            None => {
                let ua = array.as_any().downcast_ref::<UnionArray>().expect(VERIFIED);
                let type_ids = ua.type_ids();
                for (i, variant) in u.variants().iter().enumerate() {
                    let selected = BooleanBuffer::collect_bool(ua.len(), |r| {
                        type_ids[r] == i as i8 && written.is_none_or(|w| w.value(r))
                    });
                    let branch_path = format!("{path}<{}>", branch_label(variant));
                    check_field_nulls(variant, ua.child(i as i8), Some(&selected), &branch_path)?;
                }
                Ok(())
            }
        },
        // Any other type is non-nullable: no written slot may be null.
        _ => {
            if let Some(index) = first_written_null(array.nulls(), written) {
                return Err(NullViolation {
                    index,
                    path: path.to_owned(),
                });
            }
            check_children_nulls(schema, array, written, path)
        }
    }
}

/// Recurse into the parts of a value that is known to be present wherever it
/// is written.
fn check_children_nulls(
    schema: &AvroSchema,
    array: &ArrayRef,
    written: Option<&BooleanBuffer>,
    path: &str,
) -> NullCheck {
    match schema {
        AvroSchema::Record(rs) => {
            let sa = array
                .as_any()
                .downcast_ref::<StructArray>()
                .expect(VERIFIED);
            check_record_nulls(rs, sa, written, path)
        }
        AvroSchema::Array(a) => {
            let la = array.as_any().downcast_ref::<ListArray>().expect(VERIFIED);
            let offsets = la.value_offsets();
            let items = expand_to_elements(offsets, la.values().len(), written);
            check_field_nulls(&a.items, la.values(), Some(&items), &format!("{path}[]"))
                .map_err(|v| v.into_parent_row(offsets))
        }
        AvroSchema::Map(m) => {
            let ma = array.as_any().downcast_ref::<MapArray>().expect(VERIFIED);
            let offsets = ma.value_offsets();
            let values = expand_to_elements(offsets, ma.values().len(), written);
            check_field_nulls(&m.types, ma.values(), Some(&values), &format!("{path}{{}}"))
                .map_err(|v| v.into_parent_row(offsets))
        }
        _ => Ok(()),
    }
}

/// Does `array`, or any array nested in it, contain a null? Cheap: reads
/// cached null counts only.
fn has_nulls_deep(array: &dyn Array) -> bool {
    if array.null_count() > 0 {
        return true;
    }
    match array.data_type() {
        DataType::Struct(_) => array
            .as_any()
            .downcast_ref::<StructArray>()
            .is_some_and(|sa| sa.columns().iter().any(|c| has_nulls_deep(c.as_ref()))),
        DataType::List(_) => array
            .as_any()
            .downcast_ref::<ListArray>()
            .is_some_and(|la| has_nulls_deep(la.values().as_ref())),
        DataType::Map(..) => array
            .as_any()
            .downcast_ref::<MapArray>()
            .is_some_and(|ma| has_nulls_deep(ma.values().as_ref())),
        DataType::Union(fields, _) => {
            array
                .as_any()
                .downcast_ref::<UnionArray>()
                .is_some_and(|ua| {
                    fields
                        .iter()
                        .any(|(id, _)| has_nulls_deep(ua.child(id).as_ref()))
                })
        }
        _ => false,
    }
}

/// First slot that is both written and null.
fn first_written_null(
    nulls: Option<&NullBuffer>,
    written: Option<&BooleanBuffer>,
) -> Option<usize> {
    let nulls = nulls.filter(|n| n.null_count() > 0)?;
    let is_null = !nulls.inner();
    match written {
        None => is_null.set_indices().next(),
        Some(w) => (w & &is_null).set_indices().next(),
    }
}

/// `written AND validity`, keeping `None` for "every slot".
fn and_valid(written: Option<&BooleanBuffer>, nulls: Option<&NullBuffer>) -> Option<BooleanBuffer> {
    match (written, nulls) {
        (None, None) => None,
        (Some(w), None) => Some(w.clone()),
        (None, Some(n)) => Some(n.inner().clone()),
        (Some(w), Some(n)) => Some(w & n.inner()),
    }
}

/// Per-row `written` mask → per-element mask over a list/map's child array.
/// Offsets of a sliced array need not start at 0 and the child array is not
/// sliced, so slots outside `offsets[0]..offsets[len]` are marked unwritten.
fn expand_to_elements(
    offsets: &[i32],
    child_len: usize,
    written: Option<&BooleanBuffer>,
) -> BooleanBuffer {
    let mut mask = arrow::array::BooleanBufferBuilder::new(child_len);
    mask.append_n(offsets[0] as usize, false);
    for (row, pair) in offsets.windows(2).enumerate() {
        let len = (pair[1] - pair[0]) as usize;
        mask.append_n(len, written.is_none_or(|w| w.value(row)));
    }
    mask.append_n(child_len - mask.len(), false);
    mask.finish()
}

/// Short name for a union branch in error paths: the type name for named
/// types (`Quote`), the lowercase kind otherwise (`int`, `string`, `array`).
fn branch_label(schema: &AvroSchema) -> String {
    match schema.name() {
        Some(name) => name.name().to_owned(),
        None => format!("{:?}", SchemaKind::from(schema)).to_lowercase(),
    }
}

// ============================================================================
// Per-row encoding
// ============================================================================

impl<'a> RecordEncoder<'a> {
    #[inline]
    fn write_record(&self, out: &mut Vec<u8>, row: usize) -> Result<()> {
        for child in &self.children {
            child.write(out, row)?;
        }
        Ok(())
    }
}

impl<'a> FieldEncoder<'a> {
    #[inline]
    fn write(&self, out: &mut Vec<u8>, row: usize) -> Result<()> {
        match self {
            Self::Int(a) => write_zigzag_long(out, a.value(row) as i64),
            Self::Long(a) => write_zigzag_long(out, a.value(row)),
            Self::Float(a) => out.extend_from_slice(&a.value(row).to_le_bytes()),
            Self::Double(a) => out.extend_from_slice(&a.value(row).to_le_bytes()),
            Self::Bool(a) => out.push(if a.value(row) { 1 } else { 0 }),
            Self::String(a) => write_string(out, a.value(row)),
            Self::Date(a) => write_zigzag_long(out, a.value(row) as i64),
            Self::TimestampMillis(a) => write_zigzag_long(out, a.value(row)),
            Self::TimestampMicros(a) => write_zigzag_long(out, a.value(row)),
            Self::Enum { array, symbol_to_idx } => {
                write_enum_idx(out, array.value(row), symbol_to_idx)?;
            }
            Self::Null => {}
            Self::NullableInt { array, null_first } => {
                write_nullable(out, array.is_null(row), *null_first, |o| {
                    write_zigzag_long(o, array.value(row) as i64)
                });
            }
            Self::NullableLong { array, null_first } => {
                write_nullable(out, array.is_null(row), *null_first, |o| {
                    write_zigzag_long(o, array.value(row))
                });
            }
            Self::NullableFloat { array, null_first } => {
                write_nullable(out, array.is_null(row), *null_first, |o| {
                    o.extend_from_slice(&array.value(row).to_le_bytes())
                });
            }
            Self::NullableDouble { array, null_first } => {
                write_nullable(out, array.is_null(row), *null_first, |o| {
                    o.extend_from_slice(&array.value(row).to_le_bytes())
                });
            }
            Self::NullableBool { array, null_first } => {
                write_nullable(out, array.is_null(row), *null_first, |o| {
                    o.push(if array.value(row) { 1 } else { 0 })
                });
            }
            Self::NullableString { array, null_first } => {
                write_nullable(out, array.is_null(row), *null_first, |o| {
                    write_string(o, array.value(row))
                });
            }
            Self::NullableDate { array, null_first } => {
                write_nullable(out, array.is_null(row), *null_first, |o| {
                    write_zigzag_long(o, array.value(row) as i64)
                });
            }
            Self::NullableTimestampMillis { array, null_first } => {
                write_nullable(out, array.is_null(row), *null_first, |o| {
                    write_zigzag_long(o, array.value(row))
                });
            }
            Self::NullableTimestampMicros { array, null_first } => {
                write_nullable(out, array.is_null(row), *null_first, |o| {
                    write_zigzag_long(o, array.value(row))
                });
            }
            Self::NullableEnum { array, symbol_to_idx, null_first } => {
                if array.is_null(row) {
                    write_zigzag_long(out, if *null_first { 0 } else { 1 });
                } else {
                    write_zigzag_long(out, if *null_first { 1 } else { 0 });
                    write_enum_idx(out, array.value(row), symbol_to_idx)?;
                }
            }
            Self::Record(r) => r.write_record(out, row)?,
            Self::NullableRecord { encoder, null_first } => {
                let is_null = encoder
                    .nulls
                    .map(|nb| nb.is_null(row))
                    .unwrap_or(false);
                if is_null {
                    write_zigzag_long(out, if *null_first { 0 } else { 1 });
                } else {
                    write_zigzag_long(out, if *null_first { 1 } else { 0 });
                    encoder.write_record(out, row)?;
                }
            }
            Self::Union(u) => u.write(out, row)?,
            Self::List(l) => l.write(out, row)?,
            Self::NullableList { encoder, null_first } => {
                if encoder.array.is_null(row) {
                    write_zigzag_long(out, if *null_first { 0 } else { 1 });
                } else {
                    write_zigzag_long(out, if *null_first { 1 } else { 0 });
                    encoder.write(out, row)?;
                }
            }
            Self::Map(m) => m.write(out, row)?,
            Self::NullableMap { encoder, null_first } => {
                if encoder.array.is_null(row) {
                    write_zigzag_long(out, if *null_first { 0 } else { 1 });
                } else {
                    write_zigzag_long(out, if *null_first { 1 } else { 0 });
                    encoder.write(out, row)?;
                }
            }
        }
        Ok(())
    }
}

impl<'a> UnionEncoder<'a> {
    fn write(&self, out: &mut Vec<u8>, row: usize) -> Result<()> {
        let type_id = self.type_ids[row];
        if type_id < 0 || (type_id as usize) >= self.children.len() {
            bail!("fast_encode: union type_id {type_id} out of range");
        }
        write_zigzag_long(out, type_id as i64);
        // For sparse unions, all children share the same row index as the
        // outer array.
        self.children[type_id as usize].write(out, row)?;
        Ok(())
    }
}

impl<'a> ListEncoder<'a> {
    #[inline]
    fn write(&self, out: &mut Vec<u8>, row: usize) -> Result<()> {
        let offsets = self.array.value_offsets();
        let start = offsets[row] as usize;
        let end = offsets[row + 1] as usize;
        let n = end - start;
        if n > 0 {
            write_zigzag_long(out, n as i64);
            for i in start..end {
                self.inner.write(out, i)?;
            }
        }
        // 0 terminator (always; an empty list emits just 0).
        write_zigzag_long(out, 0);
        Ok(())
    }
}

impl<'a> MapEncoder<'a> {
    #[inline]
    fn write(&self, out: &mut Vec<u8>, row: usize) -> Result<()> {
        let offsets = self.array.value_offsets();
        let start = offsets[row] as usize;
        let end = offsets[row + 1] as usize;
        let n = end - start;
        if n > 0 {
            write_zigzag_long(out, n as i64);
            for i in start..end {
                write_string(out, self.keys.value(i));
                self.values.write(out, i)?;
            }
        }
        write_zigzag_long(out, 0);
        Ok(())
    }
}

#[inline]
fn write_nullable(
    out: &mut Vec<u8>,
    is_null: bool,
    null_first: bool,
    write_value: impl FnOnce(&mut Vec<u8>),
) {
    if is_null {
        write_zigzag_long(out, if null_first { 0 } else { 1 });
    } else {
        write_zigzag_long(out, if null_first { 1 } else { 0 });
        write_value(out);
    }
}

#[inline]
fn write_enum_idx(out: &mut Vec<u8>, sym: &str, map: &HashMap<&str, i64>) -> Result<()> {
    let idx = map
        .get(sym)
        .copied()
        .ok_or_else(|| anyhow!("fast_encode: enum symbol '{sym}' not in schema"))?;
    write_zigzag_long(out, idx);
    Ok(())
}

// ============================================================================
// Wire-format byte writers
// ============================================================================

#[inline]
fn write_zigzag_long(out: &mut Vec<u8>, v: i64) {
    let mut zz: u64 = ((v << 1) ^ (v >> 63)) as u64;
    while (zz & !0x7F) != 0 {
        out.push(((zz & 0x7F) as u8) | 0x80);
        zz >>= 7;
    }
    out.push(zz as u8);
}

#[inline]
fn write_string(out: &mut Vec<u8>, s: &str) {
    write_zigzag_long(out, s.len() as i64);
    out.extend_from_slice(s.as_bytes());
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deserialize::per_datum_deserialize_baseline;
    use crate::serialize::serialize_record_batch;
    use apache_avro::to_avro_datum;
    use apache_avro::types::{Record, Value};
    use arrow::array::RecordBatch;

    /// End-to-end round trip via the fast path: avro bytes → fast decode →
    /// fast encode → bytes — assert decoding the result matches the original.
    fn assert_round_trip(schema_str: &str, n: usize, build: impl Fn(usize, &AvroSchema) -> Value) {
        let s = AvroSchema::parse_str(schema_str).unwrap();
        assert!(is_supported(&s), "schema not in fast-path subset");

        let owned: Vec<Vec<u8>> = (0..n)
            .map(|i| to_avro_datum(&s, build(i, &s)).unwrap())
            .collect();
        let refs: Vec<&[u8]> = owned.iter().map(Vec::as_slice).collect();

        // Decode via fast path, then serialize via fast path.
        let rb: RecordBatch = crate::fast_decode::decode(&refs, &s).unwrap();
        let bytes_chunks = serialize_record_batch(rb.clone(), std::sync::Arc::new(s.clone()), 1).unwrap();
        assert_eq!(bytes_chunks.len(), 1);
        let chunk = &bytes_chunks[0];

        // Decode the re-serialized bytes via the BASELINE path and assert it
        // matches the original RecordBatch — that proves the encoder is
        // wire-compatible with apache-avro.
        let round_refs: Vec<&[u8]> = (0..chunk.len()).map(|i| chunk.value(i)).collect();
        let round = per_datum_deserialize_baseline(&round_refs.iter().copied().collect(), &s).unwrap();
        assert_eq!(rb, round, "fast-encode output diverges from original");
    }

    #[test]
    fn encodes_flat_primitives() {
        assert_round_trip(
            r#"{"type":"record","name":"P","fields":[
                {"name":"i","type":"int"},
                {"name":"l","type":"long"},
                {"name":"f","type":"float"},
                {"name":"d","type":"double"},
                {"name":"b","type":"boolean"},
                {"name":"s","type":"string"}
            ]}"#,
            5,
            |i, sch| {
                let mut r = Record::new(sch).unwrap();
                r.put("i", Value::Int(i as i32));
                r.put("l", Value::Long(i as i64 * 100));
                r.put("f", Value::Float(i as f32 * 1.5));
                r.put("d", Value::Double(i as f64 * 2.25));
                r.put("b", Value::Boolean(i % 2 == 0));
                r.put("s", Value::String(format!("row-{i}")));
                r.into()
            },
        );
    }

    #[test]
    fn encodes_nullable_primitives() {
        assert_round_trip(
            r#"{"type":"record","name":"P","fields":[
                {"name":"i","type":["null","int"],"default":null},
                {"name":"s","type":["string","null"],"default":""}
            ]}"#,
            6,
            |i, sch| {
                let mut r = Record::new(sch).unwrap();
                let i_v = if i % 2 == 0 {
                    Value::Union(1, Box::new(Value::Int(i as i32)))
                } else {
                    Value::Union(0, Box::new(Value::Null))
                };
                let s_v = if i % 3 == 0 {
                    Value::Union(1, Box::new(Value::Null))
                } else {
                    Value::Union(0, Box::new(Value::String(format!("v-{i}"))))
                };
                r.put("i", i_v);
                r.put("s", s_v);
                r.into()
            },
        );
    }

    #[test]
    fn encodes_logical_types() {
        assert_round_trip(
            r#"{"type":"record","name":"L","fields":[
                {"name":"d","type":{"type":"int","logicalType":"date"}},
                {"name":"tm","type":{"type":"long","logicalType":"timestamp-millis"}},
                {"name":"tu","type":{"type":"long","logicalType":"timestamp-micros"}}
            ]}"#,
            4,
            |i, sch| {
                let mut r = Record::new(sch).unwrap();
                r.put("d", Value::Date(i as i32 * 7));
                r.put("tm", Value::TimestampMillis(1_700_000_000_000 + i as i64));
                r.put("tu", Value::TimestampMicros(1_700_000_000_000_000 + i as i64));
                r.into()
            },
        );
    }

    #[test]
    fn encodes_enum() {
        assert_round_trip(
            r#"{"type":"record","name":"R","fields":[
                {"name":"e","type":{"type":"enum","name":"E","symbols":["A","B","C"]}}
            ]}"#,
            6,
            |i, sch| {
                let mut r = Record::new(sch).unwrap();
                let sym = ["A", "B", "C"][i % 3];
                r.put("e", Value::Enum(i as u32 % 3, sym.to_string()));
                r.into()
            },
        );
    }

    #[test]
    fn encodes_nested_record() {
        assert_round_trip(
            r#"{"type":"record","name":"O","fields":[
                {"name":"outer_id","type":"long"},
                {"name":"inner","type":{"type":"record","name":"I","fields":[
                    {"name":"x","type":"int"},
                    {"name":"label","type":"string"}
                ]}}
            ]}"#,
            5,
            |i, sch| {
                let mut r = Record::new(sch).unwrap();
                let inner = Value::Record(vec![
                    ("x".to_string(), Value::Int(i as i32)),
                    ("label".to_string(), Value::String(format!("lbl-{i}"))),
                ]);
                r.put("outer_id", Value::Long(i as i64));
                r.put("inner", inner);
                r.into()
            },
        );
    }

    #[test]
    fn encodes_nullable_nested_record() {
        assert_round_trip(
            r#"{"type":"record","name":"O","fields":[
                {"name":"inner","type":["null",{"type":"record","name":"I","fields":[
                    {"name":"x","type":"int"}
                ]}],"default":null}
            ]}"#,
            6,
            |i, sch| {
                let mut r = Record::new(sch).unwrap();
                let inner = if i % 2 == 0 {
                    Value::Union(
                        1,
                        Box::new(Value::Record(vec![(
                            "x".to_string(),
                            Value::Int(i as i32),
                        )])),
                    )
                } else {
                    Value::Union(0, Box::new(Value::Null))
                };
                r.put("inner", inner);
                r.into()
            },
        );
    }

    #[test]
    fn encodes_multi_variant_union() {
        assert_round_trip(
            r#"{"type":"record","name":"M","fields":[
                {"name":"u","type":["null","string","int","boolean"]}
            ]}"#,
            8,
            |i, sch| {
                let mut r = Record::new(sch).unwrap();
                let v = match i % 4 {
                    0 => Value::Union(0, Box::new(Value::Null)),
                    1 => Value::Union(1, Box::new(Value::String(format!("s-{i}")))),
                    2 => Value::Union(2, Box::new(Value::Int(i as i32 * 11))),
                    _ => Value::Union(3, Box::new(Value::Boolean(i % 8 == 3))),
                };
                r.put("u", v);
                r.into()
            },
        );
    }

    #[test]
    fn encodes_array_of_string() {
        assert_round_trip(
            r#"{"type":"record","name":"C","fields":[
                {"name":"tags","type":{"type":"array","items":"string"}}
            ]}"#,
            6,
            |i, sch| {
                let mut r = Record::new(sch).unwrap();
                let tags = Value::Array(vec![
                    Value::String(format!("t-{i}-a")),
                    Value::String(format!("t-{i}-b")),
                ]);
                r.put("tags", tags);
                r.into()
            },
        );
    }

    /// Fast→fast round-trip. Use this when the baseline path's `HashMap`-based
    /// `Value::Map` randomizes key order — the bytes we emit are correct, but
    /// the baseline decoder shuffles them on the way back, so RecordBatch
    /// equality fails for a reason unrelated to fast_encode.
    fn assert_round_trip_fast_fast(
        schema_str: &str,
        n: usize,
        build: impl Fn(usize, &AvroSchema) -> Value,
    ) {
        let s = AvroSchema::parse_str(schema_str).unwrap();
        assert!(is_supported(&s), "schema not in fast-path subset");
        let owned: Vec<Vec<u8>> = (0..n)
            .map(|i| to_avro_datum(&s, build(i, &s)).unwrap())
            .collect();
        let refs: Vec<&[u8]> = owned.iter().map(Vec::as_slice).collect();

        let rb: RecordBatch = crate::fast_decode::decode(&refs, &s).unwrap();
        let bytes_chunks = serialize_record_batch(rb.clone(), std::sync::Arc::new(s.clone()), 1).unwrap();
        let chunk = &bytes_chunks[0];
        let round_refs: Vec<&[u8]> = (0..chunk.len()).map(|i| chunk.value(i)).collect();
        let round = crate::fast_decode::decode(&round_refs, &s).unwrap();
        assert_eq!(rb, round, "fast→fast round-trip diverges");
    }

    #[test]
    fn encodes_map_of_string() {
        // Use fast→fast verification: the baseline path uses HashMap
        // iteration order which is non-deterministic for maps.
        assert_round_trip_fast_fast(
            r#"{"type":"record","name":"C","fields":[
                {"name":"props","type":{"type":"map","values":"string"}}
            ]}"#,
            4,
            |i, sch| {
                let mut r = Record::new(sch).unwrap();
                let mut m = std::collections::HashMap::new();
                m.insert(format!("k{i}-1"), Value::String(format!("v{i}-1")));
                m.insert(format!("k{i}-2"), Value::String(format!("v{i}-2")));
                r.put("props", Value::Map(m));
                r.into()
            },
        );
    }
    /// Issue #18: a null under a non-nullable Avro type must be an error that
    /// names the field and batch row, never a silently written default.
    mod non_nullable_nulls {
        use crate::serialize::serialize_record_batch;
        use apache_avro::Schema as AvroSchema;
        use arrow::array::{
            Array, ArrayRef, Float64Array, Int32Array, Int64Array, ListArray, MapArray,
            RecordBatch, StringArray, StructArray, UnionArray,
        };
        use arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
        use arrow::datatypes::{DataType, Field, Fields, UnionFields};
        use std::sync::Arc;

        const QUOTE: &str = r#"{"type":"record","name":"Quote","fields":[
            {"name":"price","type":"double"},{"name":"size","type":"long"}]}"#;

        /// Every Arrow column is declared nullable (as pyarrow does by
        /// default), so Arrow's own validation lets all of these nulls through.
        fn serialize(
            fields_json: &str,
            cols: Vec<(&str, ArrayRef)>,
            num_chunks: usize,
        ) -> anyhow::Result<Vec<arrow::array::GenericBinaryArray<i32>>> {
            let schema = AvroSchema::parse_str(&format!(
                r#"{{"type":"record","name":"R","fields":[{fields_json}]}}"#
            ))
            .unwrap();
            let rb = RecordBatch::try_from_iter(cols).unwrap();
            serialize_record_batch(rb, Arc::new(schema), num_chunks)
        }

        fn serialize_err(fields_json: &str, cols: Vec<(&str, ArrayRef)>) -> String {
            match serialize(fields_json, cols, 1) {
                Ok(_) => panic!("expected an error, but serialization succeeded"),
                Err(e) => e.to_string(),
            }
        }

        fn quote(
            price: Vec<Option<f64>>,
            size: Vec<Option<i64>>,
            nulls: Option<NullBuffer>,
        ) -> ArrayRef {
            Arc::new(StructArray::new(
                Fields::from(vec![
                    Field::new("price", DataType::Float64, true),
                    Field::new("size", DataType::Int64, true),
                ]),
                vec![
                    Arc::new(Float64Array::from(price)) as ArrayRef,
                    Arc::new(Int64Array::from(size)) as ArrayRef,
                ],
                nulls,
            ))
        }

        fn int_list(
            offsets: Vec<i32>,
            items: Vec<Option<i32>>,
            nulls: Option<NullBuffer>,
        ) -> ArrayRef {
            Arc::new(ListArray::new(
                Arc::new(Field::new("item", DataType::Int32, true)),
                OffsetBuffer::new(offsets.into()),
                Arc::new(Int32Array::from(items)),
                nulls,
            ))
        }

        #[test]
        fn null_inside_present_nullable_record_is_rejected() {
            // The exact case from the issue: `quote` is present, `price` is null.
            let err = serialize_err(
                &format!(r#"{{"name":"quote","type":["null",{QUOTE}]}}"#),
                vec![("quote", quote(vec![None], vec![Some(5)], None))],
            );
            assert!(err.contains("row 0"), "{err}");
            assert!(err.contains("'quote.price'"), "{err}");
        }

        #[test]
        fn null_array_item_is_rejected() {
            // The other case from the issue: tags = [1, None].
            let err = serialize_err(
                r#"{"name":"tags","type":{"type":"array","items":"int"}}"#,
                vec![("tags", int_list(vec![0, 2], vec![Some(1), None], None))],
            );
            assert!(err.contains("'tags[]'"), "{err}");
        }

        #[test]
        fn null_top_level_column_is_rejected() {
            let err = serialize_err(
                r#"{"name":"id","type":"string"}"#,
                vec![(
                    "id",
                    Arc::new(StringArray::from(vec![Some("a"), None])) as ArrayRef,
                )],
            );
            assert!(err.contains("row 1"), "{err}");
            assert!(err.contains("'id'"), "{err}");
        }

        #[test]
        fn null_non_nullable_record_is_rejected() {
            // Previously the struct's null bit was ignored and its leftover
            // child values (9.0, 5) were written as if the record were real.
            let err = serialize_err(
                &format!(r#"{{"name":"quote","type":{QUOTE}}}"#),
                vec![(
                    "quote",
                    quote(
                        vec![Some(9.0)],
                        vec![Some(5)],
                        Some(NullBuffer::from(vec![false])),
                    ),
                )],
            );
            assert!(err.contains("'quote'"), "{err}");
        }

        #[test]
        fn null_non_nullable_array_is_rejected() {
            // Previously written as an empty array.
            let err = serialize_err(
                r#"{"name":"tags","type":{"type":"array","items":"int"}}"#,
                vec![(
                    "tags",
                    int_list(vec![0, 0], vec![], Some(NullBuffer::from(vec![false]))),
                )],
            );
            assert!(err.contains("'tags'"), "{err}");
        }

        #[test]
        fn null_map_value_is_rejected() {
            let entries = StructArray::new(
                Fields::from(vec![
                    Field::new("keys", DataType::Utf8, false),
                    Field::new("values", DataType::Int64, true),
                ]),
                vec![
                    Arc::new(StringArray::from(vec!["k"])) as ArrayRef,
                    Arc::new(Int64Array::from(vec![None])) as ArrayRef,
                ],
                None,
            );
            let map: ArrayRef = Arc::new(MapArray::new(
                Arc::new(Field::new("entries", entries.data_type().clone(), false)),
                OffsetBuffer::new(vec![0, 1].into()),
                entries,
                None,
                false,
            ));
            let err = serialize_err(
                r#"{"name":"attrs","type":{"type":"map","values":"long"}}"#,
                vec![("attrs", map)],
            );
            assert!(err.contains("'attrs{}'"), "{err}");
        }

        #[test]
        fn null_enum_is_rejected_by_name() {
            // Used to fail only by accident ("enum symbol '' not in schema").
            let err = serialize_err(
                r#"{"name":"side","type":{"type":"enum","name":"Side","symbols":["BUY","SELL"]}}"#,
                vec![(
                    "side",
                    Arc::new(StringArray::from(vec![Some("BUY"), None])) as ArrayRef,
                )],
            );
            assert!(err.contains("row 1"), "{err}");
            assert!(err.contains("'side'"), "{err}");
        }

        fn string_int_union(
            type_ids: Vec<i8>,
            strs: Vec<Option<&str>>,
            ints: Vec<Option<i32>>,
        ) -> ArrayRef {
            let fields = UnionFields::try_new(
                vec![0, 1],
                vec![
                    Field::new("string", DataType::Utf8, true),
                    Field::new("int", DataType::Int32, true),
                ],
            )
            .unwrap();
            Arc::new(
                UnionArray::try_new(
                    fields,
                    ScalarBuffer::from(type_ids),
                    None,
                    vec![
                        Arc::new(StringArray::from(strs)) as ArrayRef,
                        Arc::new(Int32Array::from(ints)) as ArrayRef,
                    ],
                )
                .unwrap(),
            )
        }

        #[test]
        fn null_in_selected_union_branch_is_rejected() {
            // Row 0 selects "x" (the int child's null there is unselected and
            // fine); row 1 selects the int branch, whose value is null.
            let err = serialize_err(
                r#"{"name":"u","type":["string","int"]}"#,
                vec![(
                    "u",
                    string_int_union(vec![0, 1], vec![Some("x"), None], vec![None, None]),
                )],
            );
            assert!(err.contains("row 1"), "{err}");
            assert!(err.contains("'u<int>'"), "{err}");
        }

        #[test]
        fn null_in_selected_union_branch_in_later_chunk_is_rejected() {
            // Sparse union children are sliced with the union; the masks must
            // line up with each chunk's rows.
            let err = serialize(
                r#"{"name":"u","type":["string","int"]}"#,
                vec![(
                    "u",
                    string_int_union(
                        vec![0, 1, 1, 0, 1],
                        vec![Some("a"), None, None, Some("d"), None],
                        vec![None, Some(1), Some(2), None, None],
                    ),
                )],
                2,
            )
            .unwrap_err()
            .to_string();
            assert!(err.starts_with("row 4: "), "{err}");
            assert!(err.contains("'u<int>'"), "{err}");
        }

        #[test]
        fn nulls_in_unselected_union_branches_are_accepted() {
            let out = serialize(
                r#"{"name":"u","type":["string","int"]}"#,
                vec![(
                    "u",
                    string_int_union(vec![0, 1], vec![Some("x"), None], vec![None, Some(7)]),
                )],
                1,
            );
            assert!(out.is_ok(), "{:?}", out.err());
        }

        #[test]
        fn nulls_under_a_null_nullable_record_are_accepted() {
            // The children of a null record legitimately hold nulls and are
            // never written; this must keep working (why the check is per row
            // rather than `null_count() > 0`).
            let schema_json = format!(r#"{{"name":"quote","type":["null",{QUOTE}]}}"#);
            let col = quote(
                vec![None, Some(1.5)],
                vec![None, Some(2)],
                Some(NullBuffer::from(vec![false, true])),
            );
            let out = serialize(&schema_json, vec![("quote", col)], 1).unwrap();
            let schema = AvroSchema::parse_str(&format!(
                r#"{{"type":"record","name":"R","fields":[{schema_json}]}}"#
            ))
            .unwrap();
            let rows: Vec<&[u8]> = (0..out[0].len()).map(|i| out[0].value(i)).collect();
            let back = crate::deserialize::per_datum_deserialize(&rows, &schema).unwrap();
            let q = back
                .column(0)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            assert!(q.is_null(0));
            assert!(q.is_valid(1));
        }

        #[test]
        fn error_reports_batch_row_across_chunks() {
            // Null in the 2nd chunk: the row must be the batch-level index (3),
            // not the index within the chunk (1).
            let ids = StringArray::from(vec![Some("a"), Some("b"), Some("c"), None]);
            let err = serialize(
                r#"{"name":"id","type":"string"}"#,
                vec![("id", Arc::new(ids) as ArrayRef)],
                2,
            )
            .unwrap_err()
            .to_string();
            assert!(err.starts_with("row 3: "), "{err}");
        }

        #[test]
        fn null_list_item_in_later_chunk_reports_owning_row() {
            // Rows: [1], [2], [3], [4, None]. With 2 chunks the second chunk's
            // list offsets start at 2, not 0, and its child array is unsliced.
            let err = serialize(
                r#"{"name":"tags","type":{"type":"array","items":"int"}}"#,
                vec![(
                    "tags",
                    int_list(
                        vec![0, 1, 2, 3, 5],
                        vec![Some(1), Some(2), Some(3), Some(4), None],
                        None,
                    ),
                )],
                2,
            )
            .unwrap_err()
            .to_string();
            assert!(err.starts_with("row 3: "), "{err}");
            assert!(err.contains("'tags[]'"), "{err}");
        }

        #[test]
        fn null_items_inside_a_null_nullable_list_are_accepted() {
            // Row 0's list is null but its (legal, unusual) offset range
            // still covers a null item; that item is never written.
            let out = serialize(
                r#"{"name":"tags","type":["null",{"type":"array","items":"int"}]}"#,
                vec![(
                    "tags",
                    int_list(
                        vec![0, 1, 2],
                        vec![None, Some(2)],
                        Some(NullBuffer::from(vec![false, true])),
                    ),
                )],
                1,
            );
            assert!(out.is_ok(), "{:?}", out.err());
        }

        /// `quote: ["null", {legs: array<{qty: long}>}]` with one leg per row.
        fn quote_with_legs(qty: Vec<Option<i64>>, quote_valid: Vec<bool>) -> ArrayRef {
            let n = qty.len() as i32;
            let leg_fields = Fields::from(vec![Field::new("qty", DataType::Int64, true)]);
            let legs_items = StructArray::new(
                leg_fields.clone(),
                vec![Arc::new(Int64Array::from(qty)) as ArrayRef],
                None,
            );
            let legs = ListArray::new(
                Arc::new(Field::new("item", DataType::Struct(leg_fields), true)),
                OffsetBuffer::new((0..=n).collect::<Vec<i32>>().into()),
                Arc::new(legs_items),
                None,
            );
            Arc::new(StructArray::new(
                Fields::from(vec![Field::new("legs", legs.data_type().clone(), true)]),
                vec![Arc::new(legs) as ArrayRef],
                Some(NullBuffer::from(quote_valid)),
            ))
        }

        const LEGS_FIELD: &str = r#"{"name":"quote","type":["null",{"type":"record","name":"Q",
            "fields":[{"name":"legs","type":{"type":"array","items":{"type":"record",
            "name":"Leg","fields":[{"name":"qty","type":"long"}]}}}]}]}"#;

        #[test]
        fn deep_null_under_present_record_is_rejected_with_full_path() {
            // Row 0: quote is null (its null qty is fine). Row 1: quote is
            // present and its leg's qty is null.
            let err = serialize_err(
                LEGS_FIELD,
                vec![(
                    "quote",
                    quote_with_legs(vec![None, None], vec![false, true]),
                )],
            );
            assert!(err.starts_with("row 1: "), "{err}");
            assert!(err.contains("'quote.legs[].qty'"), "{err}");
        }

        #[test]
        fn deep_nulls_under_null_record_are_accepted() {
            let out = serialize(
                LEGS_FIELD,
                vec![(
                    "quote",
                    quote_with_legs(vec![None, Some(3)], vec![false, true]),
                )],
                1,
            );
            assert!(out.is_ok(), "{:?}", out.err());
        }
    }
}
