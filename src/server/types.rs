//! Arrow <-> PostgreSQL wire types: result row encoding and bind parameter
//! decoding, in both the text and binary formats.

use std::fmt::Display;
use std::fmt::Write as _;
use std::ops::Range;

use bytes::{BufMut, Bytes, BytesMut};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Date32Array, Decimal128Array,
    Decimal256Array, FixedSizeListArray, Float32Array, Float64Array, Int16Array, Int32Array,
    Int64Array, LargeListArray, ListArray, RecordBatch, TimestampMicrosecondArray,
};
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Decimal256Type, Float32Type, Float64Type, Int16Type,
    Int32Type, Int64Type, Schema, TimeUnit, TimestampMicrosecondType,
};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::common::{ScalarValue, exec_datafusion_err, not_impl_err};
use datafusion::error::Result;
use pgwire::api::Type;
use pgwire::api::portal::Format;
use pgwire::api::results::{FieldFormat, FieldInfo};
use pgwire::messages::data::DataRow;

use super::copy::Layout;

/// PostgreSQL dates and timestamps count from 2000-01-01, Arrow's from 1970.
const PG_EPOCH_DAYS: i32 = 10_957;
const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;

/// Text rendering for everything without a dedicated text encoding below.
const TEXT_FORMAT: FormatOptions<'static> = FormatOptions::new()
    .with_display_error(false)
    .with_timestamp_format(Some("%Y-%m-%d %H:%M:%S%.f"))
    .with_timestamp_tz_format(Some("%Y-%m-%d %H:%M:%S%.f%:z"));

/// Fail on values the wire type cannot hold instead of nulling them out.
const CAST: CastOptions<'static> = CastOptions {
    safe: false,
    format_options: FormatOptions::new(),
};

/// The PostgreSQL type a column is announced as, and the Arrow type its
/// values are cast to before encoding.
///
/// Types with no PostgreSQL counterpart here (lists, structs, intervals,
/// times, ...) are sent as `text`, rendered by Arrow's formatter.
fn wire_type(data_type: &DataType) -> (Type, DataType) {
    use DataType::*;
    match data_type {
        Boolean => (Type::BOOL, Boolean),
        Int8 | UInt8 | Int16 => (Type::INT2, Int16),
        UInt16 | Int32 => (Type::INT4, Int32),
        UInt32 | Int64 => (Type::INT8, Int64),
        UInt64 => (Type::NUMERIC, Decimal128(20, 0)),
        Float16 | Float32 => (Type::FLOAT4, Float32),
        Float64 => (Type::FLOAT8, Float64),
        Binary | LargeBinary | BinaryView | FixedSizeBinary(_) => (Type::BYTEA, Binary),
        Date32 | Date64 => (Type::DATE, Date32),
        Timestamp(_, None) => (Type::TIMESTAMP, Timestamp(TimeUnit::Microsecond, None)),
        Timestamp(_, tz) => (
            Type::TIMESTAMPTZ,
            Timestamp(TimeUnit::Microsecond, tz.clone()),
        ),
        Decimal32(precision, scale)
        | Decimal64(precision, scale)
        | Decimal128(precision, scale)
            if *scale >= 0 =>
        {
            (Type::NUMERIC, Decimal128(*precision, *scale))
        }
        Decimal256(_, scale) if *scale >= 0 => (Type::NUMERIC, data_type.clone()),
        Dictionary(_, values) => wire_type(values),
        _ => (Type::TEXT, data_type.clone()),
    }
}

/// The PostgreSQL type used for values of an Arrow type.
pub fn pg_type(data_type: &DataType) -> Type {
    wire_type(data_type).0
}

/// The Arrow type a bind parameter of a PostgreSQL type decodes to, for
/// parameters whose type the planner could not infer.
fn arrow_type(pg_type: &Type) -> DataType {
    match *pg_type {
        Type::BOOL => DataType::Boolean,
        Type::INT2 => DataType::Int16,
        Type::INT4 => DataType::Int32,
        Type::INT8 => DataType::Int64,
        Type::FLOAT4 => DataType::Float32,
        Type::FLOAT8 => DataType::Float64,
        Type::BYTEA => DataType::Binary,
        Type::DATE => DataType::Date32,
        Type::TIMESTAMP => DataType::Timestamp(TimeUnit::Microsecond, None),
        Type::TIMESTAMPTZ => DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
        _ => DataType::Utf8,
    }
}

/// Row description for a result with the given schema.
pub fn field_infos(schema: &Schema, format: &Format) -> Vec<FieldInfo> {
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let (pg_type, wire) = wire_type(field.data_type());
            let info = FieldInfo::new(
                field.name().clone(),
                None,
                None,
                pg_type,
                format.format_for(index),
            );
            match wire {
                // numeric's type modifier packs precision and scale; JDBC
                // clients read the display scale from it.
                DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale) => {
                    info.with_type_modifier((((precision as i32) << 16) | scale as i32) + 4)
                }
                _ => info,
            }
        })
        .collect()
}

/// The columns of `batch`, each as the type it is sent as.
fn wire_columns(batch: &RecordBatch) -> Result<Vec<ArrayRef>, ArrowError> {
    batch
        .columns()
        .iter()
        .map(|column| {
            let (_, wire) = wire_type(column.data_type());
            if &wire == column.data_type() {
                Ok(column.clone())
            } else {
                cast_with_options(column, &wire, &CAST)
            }
        })
        .collect()
}

/// Encodes every row of `batch`, each column in the format `fields` requests.
pub fn encode_batch(batch: &RecordBatch, fields: &[FieldInfo]) -> Result<Vec<DataRow>> {
    let columns = wire_columns(batch)?;
    let encoders = columns
        .iter()
        .zip(fields)
        .map(|(column, field)| ColumnEncoder::try_new(column.as_ref(), field.format()))
        .collect::<Result<Vec<_>, ArrowError>>()?;

    let mut buffer = BytesMut::new();
    let mut rows = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        for encoder in &encoders {
            encoder.encode(row, &mut buffer)?;
        }
        rows.push(DataRow::new(buffer.split(), encoders.len() as i16));
    }
    Ok(rows)
}

/// Writes every row of `batch` as a line of `COPY` output.
pub fn copy_lines(batch: &RecordBatch, layout: &Layout) -> Result<Vec<Bytes>> {
    let columns = wire_columns(batch)?;
    let encoders = columns
        .iter()
        .map(|column| ColumnEncoder::try_new(column.as_ref(), FieldFormat::Text))
        .collect::<Result<Vec<_>, ArrowError>>()?;

    let mut line = BytesMut::new();
    let mut value = BytesMut::new();
    let mut lines = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        for (index, encoder) in encoders.iter().enumerate() {
            let (first, last) = (index == 0, index + 1 == encoders.len());
            if encoder.array.is_null(row) {
                layout.write_field(&mut line, first, last, None);
            } else {
                value.clear();
                encoder.write_value(row, &mut value)?;
                layout.write_field(&mut line, first, last, Some(&value));
            }
        }
        lines.push(line.split().freeze());
    }
    Ok(lines)
}

/// Columns that have an encoding of their own. Everything else is written
/// with Arrow's formatter, in either format.
enum Kind<'a> {
    Bool(&'a BooleanArray),
    Int16(&'a Int16Array),
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    Float32(&'a Float32Array),
    Float64(&'a Float64Array),
    Bytes(&'a BinaryArray),
    Date(&'a Date32Array),
    Timestamp(&'a TimestampMicrosecondArray),
    Decimal128(&'a Decimal128Array, usize),
    Decimal256(&'a Decimal256Array, usize),
    /// A list, with the text encoder of its element values.
    List(ListRows<'a>, Box<ColumnEncoder<'a>>),
    Formatted,
}

/// Where each row's elements sit in a list column's child array.
enum ListRows<'a> {
    Small(&'a ListArray),
    Large(&'a LargeListArray),
    Fixed(&'a FixedSizeListArray),
}

impl ListRows<'_> {
    fn range(&self, row: usize) -> Range<usize> {
        match self {
            Self::Small(list) => {
                let offsets = list.value_offsets();
                offsets[row] as usize..offsets[row + 1] as usize
            }
            Self::Large(list) => {
                let offsets = list.value_offsets();
                offsets[row] as usize..offsets[row + 1] as usize
            }
            Self::Fixed(list) => {
                let start = list.value_offset_at(row);
                start..start + list.value_length() as usize
            }
        }
    }
}

struct ColumnEncoder<'a> {
    array: &'a dyn Array,
    binary: bool,
    kind: Kind<'a>,
    formatter: ArrayFormatter<'a>,
}

impl<'a> ColumnEncoder<'a> {
    /// `array` must already be of its `wire_type`.
    fn try_new(array: &'a dyn Array, format: FieldFormat) -> Result<Self, ArrowError> {
        let kind = match array.data_type() {
            DataType::Boolean => Kind::Bool(array.as_boolean()),
            DataType::Int16 => Kind::Int16(array.as_primitive::<Int16Type>()),
            DataType::Int32 => Kind::Int32(array.as_primitive::<Int32Type>()),
            DataType::Int64 => Kind::Int64(array.as_primitive::<Int64Type>()),
            DataType::Float32 => Kind::Float32(array.as_primitive::<Float32Type>()),
            DataType::Float64 => Kind::Float64(array.as_primitive::<Float64Type>()),
            DataType::Binary => Kind::Bytes(array.as_binary::<i32>()),
            DataType::Date32 => Kind::Date(array.as_primitive::<Date32Type>()),
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                Kind::Timestamp(array.as_primitive::<TimestampMicrosecondType>())
            }
            DataType::Decimal128(_, scale) if *scale >= 0 => {
                Kind::Decimal128(array.as_primitive::<Decimal128Type>(), *scale as usize)
            }
            DataType::Decimal256(_, scale) if *scale >= 0 => {
                Kind::Decimal256(array.as_primitive::<Decimal256Type>(), *scale as usize)
            }
            DataType::List(_) => {
                let list = array.as_list::<i32>();
                Kind::List(ListRows::Small(list), Self::element_encoder(list.values())?)
            }
            DataType::LargeList(_) => {
                let list = array.as_list::<i64>();
                Kind::List(ListRows::Large(list), Self::element_encoder(list.values())?)
            }
            DataType::FixedSizeList(..) => {
                let list = array.as_fixed_size_list();
                Kind::List(ListRows::Fixed(list), Self::element_encoder(list.values())?)
            }
            _ => Kind::Formatted,
        };
        Ok(Self {
            array,
            binary: format == FieldFormat::Binary,
            kind,
            formatter: ArrayFormatter::try_new(array, &TEXT_FORMAT)?,
        })
    }

    /// Lists are announced as `text`, so their elements are always text.
    fn element_encoder(values: &'a ArrayRef) -> Result<Box<Self>, ArrowError> {
        Self::try_new(values.as_ref(), FieldFormat::Text).map(Box::new)
    }

    /// Appends one field: a 4-byte length (-1 for NULL) followed by the value.
    fn encode(&self, row: usize, buffer: &mut BytesMut) -> Result<(), ArrowError> {
        if self.array.is_null(row) {
            buffer.put_i32(-1);
            return Ok(());
        }
        let start = buffer.len();
        buffer.put_i32(0);
        self.write_value(row, buffer)?;
        let length = (buffer.len() - start - 4) as i32;
        buffer[start..start + 4].copy_from_slice(&length.to_be_bytes());
        Ok(())
    }

    /// Appends the non-null value at `row`, without a length prefix.
    fn write_value(&self, row: usize, buffer: &mut BytesMut) -> Result<(), ArrowError> {
        match (&self.kind, self.binary) {
            (Kind::Bool(array), true) => buffer.put_u8(array.value(row) as u8),
            (Kind::Bool(array), false) => buffer.put_u8(if array.value(row) { b't' } else { b'f' }),
            (Kind::Int16(array), true) => buffer.put_i16(array.value(row)),
            (Kind::Int32(array), true) => buffer.put_i32(array.value(row)),
            (Kind::Int64(array), true) => buffer.put_i64(array.value(row)),
            (Kind::Float32(array), true) => buffer.put_f32(array.value(row)),
            (Kind::Float32(array), false) => {
                let value = array.value(row);
                put_float_text(buffer, value, value.is_nan(), value.is_infinite());
            }
            (Kind::Float64(array), true) => buffer.put_f64(array.value(row)),
            (Kind::Float64(array), false) => {
                let value = array.value(row);
                put_float_text(buffer, value, value.is_nan(), value.is_infinite());
            }
            (Kind::Bytes(array), true) => buffer.put_slice(array.value(row)),
            (Kind::Bytes(array), false) => put_hex(buffer, array.value(row)),
            (Kind::Date(array), true) => {
                buffer.put_i32(array.value(row).saturating_sub(PG_EPOCH_DAYS))
            }
            (Kind::Timestamp(array), true) => {
                buffer.put_i64(array.value(row).saturating_sub(PG_EPOCH_MICROS))
            }
            (Kind::Decimal128(array, scale), true) => {
                let value = array.value(row);
                put_numeric(buffer, value < 0, &value.unsigned_abs().to_string(), *scale);
            }
            (Kind::Decimal256(array, scale), true) => {
                let text = array.value(row).to_string();
                let digits = text.trim_start_matches('-');
                put_numeric(buffer, digits.len() != text.len(), digits, *scale);
            }
            // PostgreSQL's array literal: `{1,2,NULL}`, nested for lists
            // of lists.
            (Kind::List(rows, elements), _) => {
                buffer.put_u8(b'{');
                let mut element = BytesMut::new();
                for (position, index) in rows.range(row).enumerate() {
                    if position > 0 {
                        buffer.put_u8(b',');
                    }
                    if elements.array.is_null(index) {
                        buffer.put_slice(b"NULL");
                        continue;
                    }
                    elements.write_value(index, &mut element)?;
                    if matches!(elements.kind, Kind::List(..)) {
                        buffer.put_slice(&element);
                    } else {
                        put_array_element(buffer, &element);
                    }
                    element.clear();
                }
                buffer.put_u8(b'}');
            }
            _ => self.formatter.value(row).write(buffer)?,
        }
        Ok(())
    }
}

/// Writes one element of an array literal, quoted when its text could be
/// mistaken for array syntax or for NULL.
fn put_array_element(buffer: &mut BytesMut, element: &[u8]) {
    let special =
        |byte: &u8| matches!(byte, b'{' | b'}' | b',' | b'"' | b'\\') || byte.is_ascii_whitespace();
    let quote =
        element.is_empty() || element.eq_ignore_ascii_case(b"null") || element.iter().any(special);
    if !quote {
        buffer.put_slice(element);
        return;
    }
    buffer.put_u8(b'"');
    for byte in element {
        if matches!(byte, b'"' | b'\\') {
            buffer.put_u8(b'\\');
        }
        buffer.put_u8(*byte);
    }
    buffer.put_u8(b'"');
}

/// PostgreSQL spells the non-finite floats differently from Rust.
fn put_float_text(
    buffer: &mut BytesMut,
    value: impl Display + PartialOrd + Default,
    nan: bool,
    infinite: bool,
) {
    if nan {
        buffer.put_slice(b"NaN");
    } else if infinite {
        let negative = value < Default::default();
        buffer.put_slice(if negative { b"-Infinity" } else { b"Infinity" });
    } else {
        // Writing to a BytesMut cannot fail.
        let _ = write!(buffer, "{value}");
    }
}

/// bytea text format: `\x` followed by hex digits.
fn put_hex(buffer: &mut BytesMut, bytes: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    buffer.reserve(2 + bytes.len() * 2);
    buffer.put_slice(b"\\x");
    for byte in bytes {
        buffer.put_u8(HEX[(byte >> 4) as usize]);
        buffer.put_u8(HEX[(byte & 0x0f) as usize]);
    }
}

/// numeric binary format: a header of four 16-bit fields (digit count,
/// weight of the first digit, sign, display scale) followed by base-10000
/// digits, most significant first, without leading or trailing zero digits.
///
/// `digits` is the unscaled value's decimal digits; the last `scale` of them
/// are the fraction.
fn put_numeric(buffer: &mut BytesMut, negative: bool, digits: &str, scale: usize) {
    const POSITIVE: u16 = 0x0000;
    const NEGATIVE: u16 = 0x4000;

    let digits = digits.as_bytes();
    let integer_len = digits.len().saturating_sub(scale);
    let (integer, fraction) = digits.split_at(integer_len);

    // Lay the decimal digits out so that both the integer and the fraction
    // part fill whole groups of four.
    let mut decimal = Vec::with_capacity(digits.len() + scale + 8);
    decimal.resize((4 - integer_len % 4) % 4, b'0');
    decimal.extend_from_slice(integer);
    let integer_groups = decimal.len() / 4;
    decimal.resize(decimal.len() + scale - fraction.len(), b'0');
    decimal.extend_from_slice(fraction);
    decimal.resize(decimal.len() + (4 - scale % 4) % 4, b'0');

    let mut groups: Vec<i16> = decimal
        .chunks(4)
        .map(|group| {
            group
                .iter()
                .fold(0, |value, digit| value * 10 + i16::from(digit - b'0'))
        })
        .collect();
    let leading_zeros = groups.iter().take_while(|group| **group == 0).count();
    groups.drain(..leading_zeros);
    while groups.last() == Some(&0) {
        groups.pop();
    }

    let zero = groups.is_empty();
    let weight = if zero {
        0
    } else {
        integer_groups as i16 - 1 - leading_zeros as i16
    };
    buffer.put_i16(groups.len() as i16);
    buffer.put_i16(weight);
    buffer.put_u16(if negative && !zero {
        NEGATIVE
    } else {
        POSITIVE
    });
    buffer.put_u16(scale as u16);
    for group in groups {
        buffer.put_i16(group);
    }
}

/// Decodes one bind parameter.
///
/// `pg_type` is the type the client was told (or itself declared) for the
/// parameter; `target` is the Arrow type the planner inferred for the
/// placeholder, when it could.
pub fn decode_parameter(
    raw: Option<&[u8]>,
    binary: bool,
    pg_type: &Type,
    target: Option<&DataType>,
) -> Result<ScalarValue> {
    let fallback = arrow_type(pg_type);
    let target = target.unwrap_or(&fallback);
    let Some(raw) = raw else {
        return ScalarValue::try_from(target);
    };
    let value = if binary {
        decode_binary(raw, pg_type)?
    } else {
        ScalarValue::Utf8(Some(utf8(raw)?))
    };
    if &value.data_type() == target {
        Ok(value)
    } else {
        value.cast_to(target)
    }
}

/// Decodes one field of a binary `COPY` into a column of `column`'s type,
/// in the type [`copy_field_type`] names; the caller casts it the rest of
/// the way.
pub fn decode_copy_field(raw: &[u8], column: &DataType) -> Result<ScalarValue> {
    decode_binary(raw, &pg_type(column))
}

/// The Arrow type [`decode_copy_field`] gives for a column of `column`'s type.
pub fn copy_field_type(column: &DataType) -> DataType {
    match pg_type(column) {
        Type::NUMERIC => DataType::Utf8,
        pg_type => arrow_type(&pg_type),
    }
}

fn decode_binary(raw: &[u8], pg_type: &Type) -> Result<ScalarValue> {
    Ok(match *pg_type {
        Type::BOOL => ScalarValue::Boolean(Some(fixed::<1>(raw)?[0] != 0)),
        Type::INT2 => ScalarValue::Int16(Some(i16::from_be_bytes(fixed(raw)?))),
        Type::INT4 => ScalarValue::Int32(Some(i32::from_be_bytes(fixed(raw)?))),
        Type::INT8 => ScalarValue::Int64(Some(i64::from_be_bytes(fixed(raw)?))),
        Type::FLOAT4 => ScalarValue::Float32(Some(f32::from_be_bytes(fixed(raw)?))),
        Type::FLOAT8 => ScalarValue::Float64(Some(f64::from_be_bytes(fixed(raw)?))),
        Type::BYTEA => ScalarValue::Binary(Some(raw.to_vec())),
        Type::DATE => ScalarValue::Date32(Some(
            i32::from_be_bytes(fixed(raw)?).saturating_add(PG_EPOCH_DAYS),
        )),
        Type::TIMESTAMP => ScalarValue::TimestampMicrosecond(
            Some(i64::from_be_bytes(fixed(raw)?).saturating_add(PG_EPOCH_MICROS)),
            None,
        ),
        Type::TIMESTAMPTZ => ScalarValue::TimestampMicrosecond(
            Some(i64::from_be_bytes(fixed(raw)?).saturating_add(PG_EPOCH_MICROS)),
            Some("+00:00".into()),
        ),
        Type::NUMERIC => ScalarValue::Utf8(Some(numeric_to_string(raw)?)),
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::UNKNOWN => {
            ScalarValue::Utf8(Some(utf8(raw)?))
        }
        _ => return not_impl_err!("binary bind parameters of type {pg_type}"),
    })
}

fn fixed<const N: usize>(raw: &[u8]) -> Result<[u8; N]> {
    raw.try_into().map_err(|_| {
        exec_datafusion_err!(
            "malformed bind parameter: expected {N} bytes, got {}",
            raw.len()
        )
    })
}

fn utf8(raw: &[u8]) -> Result<String> {
    std::str::from_utf8(raw)
        .map(str::to_owned)
        .map_err(|_| exec_datafusion_err!("bind parameter is not valid UTF-8"))
}

/// Renders a binary numeric (see [`put_numeric`]) as a decimal string.
fn numeric_to_string(raw: &[u8]) -> Result<String> {
    const NEGATIVE: u16 = 0x4000;
    let malformed = || exec_datafusion_err!("malformed numeric bind parameter");

    let (header, body) = raw.split_at_checked(8).ok_or_else(malformed)?;
    let field = |index: usize| i16::from_be_bytes([header[index * 2], header[index * 2 + 1]]);
    let (count, weight, sign, scale) = (field(0), field(1), field(2) as u16, field(3) as u16);
    if count < 0 || body.len() != count as usize * 2 || sign & !NEGATIVE != 0 {
        // The remaining sign values are NaN and the infinities.
        return Err(malformed());
    }
    // The base-10000 digit at position `index`, where position `weight` is
    // the units digit; positions the value does not store are zero.
    let digit = |index: i32| -> u16 {
        usize::try_from(index)
            .ok()
            .and_then(|index| body.get(index * 2..index * 2 + 2))
            .map_or(0, |pair| u16::from_be_bytes([pair[0], pair[1]]))
    };

    let mut text = String::new();
    if sign == NEGATIVE {
        text.push('-');
    }
    let weight = i32::from(weight);
    if weight < 0 {
        text.push('0');
    } else {
        let _ = write!(text, "{}", digit(0));
        for index in 1..=weight {
            let _ = write!(text, "{:04}", digit(index));
        }
    }
    if scale > 0 {
        text.push('.');
        let fraction_start = text.len();
        for index in 0..i32::from(scale.div_ceil(4)) {
            let _ = write!(text, "{:04}", digit(weight + 1 + index));
        }
        text.truncate(fraction_start + scale as usize);
    }
    Ok(text)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{
        BooleanBuilder, DictionaryArray, ListBuilder, StringArray, StringBuilder,
        TimestampNanosecondArray, UInt64Array,
    };
    use datafusion::arrow::datatypes::{Int32Type as Keys, Int64Type as Items};

    use super::*;

    /// Splits a row into its fields; `None` is NULL.
    fn fields_of(row: &DataRow) -> Vec<Option<Vec<u8>>> {
        let mut data = &row.data[..];
        let mut fields = Vec::new();
        while !data.is_empty() {
            let length = i32::from_be_bytes(data[..4].try_into().unwrap());
            data = &data[4..];
            if length < 0 {
                fields.push(None);
            } else {
                fields.push(Some(data[..length as usize].to_vec()));
                data = &data[length as usize..];
            }
        }
        fields
    }

    /// Encodes a single-column batch and returns that column's values.
    fn encode_column(array: ArrayRef, format: Format) -> Vec<Option<Vec<u8>>> {
        let batch = RecordBatch::try_from_iter([("c", array)]).unwrap();
        let fields = field_infos(&batch.schema(), &format);
        encode_batch(&batch, &fields)
            .unwrap()
            .iter()
            .map(|row| fields_of(row).remove(0))
            .collect()
    }

    fn text_column(array: ArrayRef) -> Vec<Option<String>> {
        encode_column(array, Format::UnifiedText)
            .into_iter()
            .map(|field| field.map(|bytes| String::from_utf8(bytes).unwrap()))
            .collect()
    }

    fn numeric(negative: bool, digits: &str, scale: usize) -> Vec<u8> {
        let mut buffer = BytesMut::new();
        put_numeric(&mut buffer, negative, digits, scale);
        buffer.to_vec()
    }

    fn be16(values: &[u16]) -> Vec<u8> {
        values
            .iter()
            .flat_map(|value| value.to_be_bytes())
            .collect()
    }

    #[test]
    fn text_encoding_follows_postgres_conventions() {
        assert_eq!(
            text_column(Arc::new(BooleanArray::from(vec![
                Some(true),
                Some(false),
                None
            ]))),
            [Some("t".to_string()), Some("f".to_string()), None]
        );
        assert_eq!(
            text_column(Arc::new(Float64Array::from(vec![
                1.5,
                f64::NAN,
                f64::INFINITY,
                f64::NEG_INFINITY
            ]))),
            ["1.5", "NaN", "Infinity", "-Infinity"].map(|s| Some(s.to_string()))
        );
        assert_eq!(
            text_column(Arc::new(BinaryArray::from(vec![
                &[0xde_u8, 0xad, 0x01][..]
            ]))),
            [Some("\\xdead01".to_string())]
        );
        // 2024-02-29 12:34:56.789 UTC, stored in nanoseconds.
        assert_eq!(
            text_column(Arc::new(TimestampNanosecondArray::from(vec![
                1_709_210_096_789_000_000
            ]))),
            [Some("2024-02-29 12:34:56.789".to_string())]
        );
        assert_eq!(
            text_column(Arc::new(
                Decimal128Array::from(vec![-12_345])
                    .with_precision_and_scale(10, 2)
                    .unwrap()
            )),
            [Some("-123.45".to_string())]
        );
    }

    #[test]
    fn binary_encoding_of_fixed_width_types() {
        let binary = |array: ArrayRef| {
            encode_column(array, Format::UnifiedBinary)
                .remove(0)
                .unwrap()
        };

        assert_eq!(binary(Arc::new(BooleanArray::from(vec![true]))), [1]);
        assert_eq!(
            binary(Arc::new(Int32Array::from(vec![-2]))),
            (-2_i32).to_be_bytes()
        );
        assert_eq!(
            binary(Arc::new(Float64Array::from(vec![1.5]))),
            1.5_f64.to_be_bytes()
        );
        // 2000-01-02 is day 1 of the PostgreSQL calendar.
        assert_eq!(
            binary(Arc::new(Date32Array::from(vec![10_958]))),
            1_i32.to_be_bytes()
        );
        // One second past the PostgreSQL epoch, stored in nanoseconds.
        assert_eq!(
            binary(Arc::new(TimestampNanosecondArray::from(vec![
                946_684_801_000_000_000
            ]))),
            1_000_000_i64.to_be_bytes()
        );
    }

    #[test]
    fn widens_and_unpacks_types_postgres_lacks() {
        // u64::MAX does not fit int8, so unsigned 64-bit travels as numeric.
        let unsigned: ArrayRef = Arc::new(UInt64Array::from(vec![u64::MAX]));
        assert_eq!(pg_type(unsigned.data_type()), Type::NUMERIC);
        assert_eq!(text_column(unsigned), [Some(u64::MAX.to_string())]);

        let dictionary: ArrayRef = Arc::new(
            ["a", "b", "a"]
                .into_iter()
                .collect::<DictionaryArray<Keys>>(),
        );
        assert_eq!(pg_type(dictionary.data_type()), Type::TEXT);
        assert_eq!(
            text_column(dictionary),
            ["a", "b", "a"].map(|s| Some(s.to_string()))
        );

        let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Items, _, _>([Some([
            Some(1),
            Some(2),
        ])]));
        assert_eq!(pg_type(list.data_type()), Type::TEXT);
        assert_eq!(text_column(list.clone()), [Some("{1,2}".to_string())]);
        // text has the same bytes in both formats.
        assert_eq!(
            encode_column(list, Format::UnifiedBinary),
            [Some(b"{1,2}".to_vec())]
        );
    }

    #[test]
    fn lists_are_postgres_array_literals() {
        let numbers: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Items, _, _>([
            Some(vec![Some(1), None, Some(3)]),
            None,
            Some(vec![]),
        ]));
        assert_eq!(
            text_column(numbers),
            [Some("{1,NULL,3}".to_string()), None, Some("{}".to_string())]
        );

        // Elements that would read as syntax, or as NULL, are quoted.
        let mut words = ListBuilder::new(StringBuilder::new());
        for word in [
            "plain",
            "two words",
            "a,b",
            "say \"hi\"",
            "back\\slash",
            "",
            "null",
            "{x}",
        ] {
            words.values().append_value(word);
        }
        words.append(true);
        assert_eq!(
            text_column(Arc::new(words.finish())),
            [Some(
                r#"{plain,"two words","a,b","say \"hi\"","back\\slash","","null","{x}"}"#
                    .to_string()
            )]
        );

        let mut nested = ListBuilder::new(ListBuilder::new(BooleanBuilder::new()));
        nested.values().values().append_value(true);
        nested.values().values().append_value(false);
        nested.values().append(true);
        nested.values().values().append_null();
        nested.values().append(true);
        nested.append(true);
        assert_eq!(
            text_column(Arc::new(nested.finish())),
            [Some("{{t,f},{NULL}}".to_string())]
        );
    }

    #[test]
    fn numeric_binary_encoding() {
        // 12345.678 = 1 * 10000^1 + 2345 + 6780 * 10000^-1
        assert_eq!(
            numeric(false, "12345678", 3),
            be16(&[3, 1, 0, 3, 1, 2345, 6780])
        );
        // -0.0001: a single digit at weight -1.
        assert_eq!(numeric(true, "1", 4), be16(&[1, 0xffff, 0x4000, 4, 1]));
        // 0.05: fewer digits than the scale.
        assert_eq!(numeric(false, "5", 2), be16(&[1, 0xffff, 0, 2, 500]));
        // 1000000: the trailing zero digit is dropped.
        assert_eq!(numeric(false, "1000000", 0), be16(&[1, 1, 0, 0, 100]));
        // Zero has no digits and is never negative.
        assert_eq!(numeric(true, "0", 2), be16(&[0, 0, 0, 2]));
    }

    #[test]
    fn numeric_binary_round_trips() {
        for (negative, digits, scale, text) in [
            (false, "12345678", 3, "12345.678"),
            (true, "1", 4, "-0.0001"),
            (false, "5", 2, "0.05"),
            (false, "1000000", 0, "1000000"),
            (false, "0", 2, "0.00"),
            (
                true,
                "100000000000000000000000000000000000001",
                10,
                "-10000000000000000000000000000.0000000001",
            ),
            (false, "120", 1, "12.0"),
        ] {
            let encoded = numeric(negative, digits, scale);
            assert_eq!(
                numeric_to_string(&encoded).unwrap(),
                text,
                "{digits} scale {scale}"
            );
        }
    }

    #[test]
    fn rejects_malformed_numeric_parameters() {
        assert!(numeric_to_string(&[0, 1]).is_err());
        // Header announces one digit but none follows.
        assert!(numeric_to_string(&be16(&[1, 0, 0, 0])).is_err());
        // NaN.
        assert!(numeric_to_string(&be16(&[0, 0, 0xc000, 0])).is_err());
    }

    #[test]
    fn decodes_text_parameters_into_the_inferred_type() {
        let decode = |raw: &str, pg_type: &Type, target: Option<&DataType>| {
            decode_parameter(Some(raw.as_bytes()), false, pg_type, target).unwrap()
        };

        assert_eq!(
            decode("42", &Type::INT8, Some(&DataType::Int64)),
            ScalarValue::Int64(Some(42))
        );
        // No inferred type: the declared PostgreSQL type decides.
        assert_eq!(
            decode("42", &Type::INT4, None),
            ScalarValue::Int32(Some(42))
        );
        assert_eq!(
            decode("t", &Type::BOOL, None),
            ScalarValue::Boolean(Some(true))
        );
        assert_eq!(
            decode("2024-02-29", &Type::DATE, None),
            ScalarValue::Date32(Some(19_782))
        );
        assert_eq!(
            decode("abc", &Type::TEXT, None),
            ScalarValue::Utf8(Some("abc".to_string()))
        );
        assert!(decode_parameter(Some(b"abc"), false, &Type::INT4, None).is_err());
    }

    #[test]
    fn decodes_binary_parameters() {
        let decode = |raw: &[u8], pg_type: &Type, target: Option<&DataType>| {
            decode_parameter(Some(raw), true, pg_type, target).unwrap()
        };

        assert_eq!(
            decode(&7_i32.to_be_bytes(), &Type::INT4, None),
            ScalarValue::Int32(Some(7))
        );
        // The client sent int4 for a column the planner typed as Int64.
        assert_eq!(
            decode(&7_i32.to_be_bytes(), &Type::INT4, Some(&DataType::Int64)),
            ScalarValue::Int64(Some(7))
        );
        assert_eq!(
            decode(&1_i32.to_be_bytes(), &Type::DATE, None),
            ScalarValue::Date32(Some(10_958))
        );
        assert_eq!(
            decode(
                &numeric(false, "12345", 2),
                &Type::NUMERIC,
                Some(&DataType::Decimal128(10, 2))
            ),
            ScalarValue::Decimal128(Some(12_345), 10, 2)
        );
        assert_eq!(
            decode_parameter(None, true, &Type::INT8, None).unwrap(),
            ScalarValue::Int64(None)
        );
        assert!(decode_parameter(Some(&[1, 2, 3]), true, &Type::INT4, None).is_err());
    }

    #[test]
    fn strings_in_every_arrow_layout_are_text() {
        let strings: ArrayRef = Arc::new(StringArray::from(vec![Some("héllo"), None]));
        for target in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
            let array = cast_with_options(&strings, &target, &CAST).unwrap();
            assert_eq!(pg_type(array.data_type()), Type::TEXT);
            assert_eq!(text_column(array), [Some("héllo".to_string()), None]);
        }
    }
}
