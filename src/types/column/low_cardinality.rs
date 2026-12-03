use chrono_tz::Tz;
use std::{borrow::Cow, collections::HashMap, mem, ptr, sync::Arc};

use crate::{
    binary::{Encoder, ReadEx},
    errors::{DriverError, Error, FromSqlError, Result},
    types::{
        column::{
            column_data::{ArcColumnData, BoxColumnData, LowCardinalityAccessor},
            factory::parse_nullable_type,
            nullable::NullableColumnData,
            ArcColumnWrapper, ColumnData, VectorColumnData,
        },
        SqlType, Value, ValueRef,
    },
};

const NEED_GLOBAL_DICTIONARY_BIT: u64 = 1u64 << 8;
const HAS_ADDITIONAL_KEYS_BIT: u64 = 1u64 << 9;
const NEED_UPDATE_DICTIONARY_BIT: u64 = 1u64 << 10;

const TUINT8: u64 = 0;
const TUINT16: u64 = 1;
const TUINT32: u64 = 2;
const TUINT64: u64 = 3;

const LOW_CARDINALITY_VERSION: u64 = 1;
const INDEX_TYPE_MASK: u64 = 0xff;

#[derive(Copy, Clone, Eq, PartialEq, Debug)]
enum IndexType {
    UInt8,
    UInt16,
    UInt32,
    UInt64,
}

impl IndexType {
    fn from_flags(flags: u64) -> Result<Self> {
        match flags & INDEX_TYPE_MASK {
            TUINT8 => Ok(IndexType::UInt8),
            TUINT16 => Ok(IndexType::UInt16),
            TUINT32 => Ok(IndexType::UInt32),
            TUINT64 => Ok(IndexType::UInt64),
            _ => Err(Error::Driver(DriverError::Deserialize(Cow::from(
                "Invalid index serialization version value",
            )))),
        }
    }
}

#[derive(Clone)]
pub(crate) enum LowCardinalityIndex {
    UInt8(VectorColumnData<u8>),
    UInt16(VectorColumnData<u16>),
    UInt32(VectorColumnData<u32>),
    UInt64(VectorColumnData<u64>),
}

impl LowCardinalityIndex {
    fn get_flags(&self) -> u64 {
        // TODO NEED_UPDATE_DICTIONARY_BIT?
        match self {
            LowCardinalityIndex::UInt8(_) => {
                TUINT8 | HAS_ADDITIONAL_KEYS_BIT | NEED_UPDATE_DICTIONARY_BIT
            }
            LowCardinalityIndex::UInt16(_) => {
                TUINT16 | HAS_ADDITIONAL_KEYS_BIT | NEED_UPDATE_DICTIONARY_BIT
            }
            LowCardinalityIndex::UInt32(_) => {
                TUINT32 | HAS_ADDITIONAL_KEYS_BIT | NEED_UPDATE_DICTIONARY_BIT
            }
            LowCardinalityIndex::UInt64(_) => {
                TUINT64 | HAS_ADDITIONAL_KEYS_BIT | NEED_UPDATE_DICTIONARY_BIT
            }
        }
    }

    fn load<R: ReadEx>(
        reader: &mut R,
        size: usize,
        type_: IndexType,
    ) -> Result<LowCardinalityIndex> {
        Ok(match type_ {
            IndexType::UInt8 => {
                LowCardinalityIndex::UInt8(VectorColumnData::<u8>::load(reader, size)?)
            }
            IndexType::UInt16 => {
                LowCardinalityIndex::UInt16(VectorColumnData::<u16>::load(reader, size)?)
            }
            IndexType::UInt32 => {
                LowCardinalityIndex::UInt32(VectorColumnData::<u32>::load(reader, size)?)
            }
            IndexType::UInt64 => {
                LowCardinalityIndex::UInt64(VectorColumnData::<u64>::load(reader, size)?)
            }
        })
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            LowCardinalityIndex::UInt8(ix) => ix.len(),
            LowCardinalityIndex::UInt16(ix) => ix.len(),
            LowCardinalityIndex::UInt32(ix) => ix.len(),
            LowCardinalityIndex::UInt64(ix) => ix.len(),
        }
    }

    pub(crate) fn get_by_index(&self, index: usize) -> usize {
        match self {
            LowCardinalityIndex::UInt8(ix) => ix.get_by_index(index) as usize,
            LowCardinalityIndex::UInt16(ix) => ix.get_by_index(index) as usize,
            LowCardinalityIndex::UInt32(ix) => ix.get_by_index(index) as usize,
            LowCardinalityIndex::UInt64(ix) => ix.get_by_index(index) as usize,
        }
    }

    fn max_len(&self) -> usize {
        match self {
            LowCardinalityIndex::UInt8(_) => u8::MAX as usize,
            LowCardinalityIndex::UInt16(_) => u16::MAX as usize,
            LowCardinalityIndex::UInt32(_) => u32::MAX as usize,
            LowCardinalityIndex::UInt64(_) => u64::MAX as usize,
        }
    }

    fn inc_max_len(&self) -> Self {
        match self {
            LowCardinalityIndex::UInt8(u) => {
                let data = u.data.map(|v| v as u16);
                LowCardinalityIndex::UInt16(VectorColumnData { data })
            }
            LowCardinalityIndex::UInt16(u) => {
                let data = u.data.map(|v| v as u32);
                LowCardinalityIndex::UInt32(VectorColumnData { data })
            }
            LowCardinalityIndex::UInt32(u) => {
                let data = u.data.map(|v| v as u64);
                LowCardinalityIndex::UInt64(VectorColumnData { data })
            }
            LowCardinalityIndex::UInt64(_) => {
                unreachable!()
            }
        }
    }

    fn push(&mut self, value: usize) {
        if self.len() + 1 > self.max_len() {
            *self = self.inc_max_len();
        }
        match self {
            LowCardinalityIndex::UInt8(u) => u.data.push(value as u8),
            LowCardinalityIndex::UInt16(u) => u.data.push(value as u16),
            LowCardinalityIndex::UInt32(u) => u.data.push(value as u32),
            LowCardinalityIndex::UInt64(u) => u.data.push(value as u64),
        }
    }

    fn save(&self, encoder: &mut Encoder, start: usize, end: usize) {
        match self {
            LowCardinalityIndex::UInt8(s) => s.save(encoder, start, end),
            LowCardinalityIndex::UInt16(s) => s.save(encoder, start, end),
            LowCardinalityIndex::UInt32(s) => s.save(encoder, start, end),
            LowCardinalityIndex::UInt64(s) => s.save(encoder, start, end),
        }
    }
}

#[derive(Debug)]
pub(crate) struct LowCardinalityInternals {
    pub(crate) index: *const LowCardinalityIndex,
    pub(crate) accessor: *const dyn LowCardinalityAccessor,
}

impl Default for LowCardinalityInternals {
    fn default() -> Self {
        LowCardinalityInternals {
            index: ptr::null_mut(),
            accessor: unsafe { mem::transmute([ptr::null_mut::<()>(), ptr::null_mut()]) },
        }
    }
}

pub(crate) struct LowCardinalityColumnData {
    pub(crate) inner: ArcColumnData,
    pub(crate) index: LowCardinalityIndex,
    pub(crate) value_map: Option<HashMap<Value, usize>>,
}

impl LowCardinalityColumnData {
    pub(crate) fn load<R: ReadEx>(
        reader: &mut R,
        inner_type: &str,
        size: usize,
        tz: Tz,
    ) -> Result<Self> {
        let (inner, index) = read_inner(reader, inner_type, size, tz)?;
        Ok(LowCardinalityColumnData {
            inner,
            index,
            value_map: None,
        })
    }

    pub(crate) fn empty(
        inner: &SqlType,
        timezone: Tz,
        capacity: usize,
    ) -> Result<LowCardinalityColumnData> {
        Ok(LowCardinalityColumnData {
            inner: <dyn ColumnData>::from_type::<ArcColumnWrapper>(
                inner.clone(),
                timezone,
                capacity,
            )?,
            index: LowCardinalityIndex::UInt8(VectorColumnData::<u8>::with_capacity(capacity)),
            value_map: None,
        })
    }
}

/// Reads the column's data. Its state prefix comes earlier, before the data of every column of
/// the block (`ColumnData::read_state_prefixes`), and a column with no rows has no data.
fn read_inner<R: ReadEx>(
    reader: &mut R,
    inner_type: &str,
    size: usize,
    tz: Tz,
) -> Result<(ArcColumnData, LowCardinalityIndex)> {
    if size == 0 {
        let inner = load_dictionary(reader, inner_type, size, tz)?;
        let keys = LowCardinalityIndex::load(reader, size, IndexType::UInt8)?;
        return Ok((inner, keys));
    }

    let flags: u64 = reader.read_scalar()?;
    let index_type = IndexType::from_flags(flags)?;

    if flags & NEED_GLOBAL_DICTIONARY_BIT != 0 {
        return Err(Error::Driver(DriverError::Deserialize(Cow::from(
            "Global dictionary is not supported.",
        ))));
    }

    if flags & HAS_ADDITIONAL_KEYS_BIT == 0 {
        return Err(Error::Driver(DriverError::Deserialize(Cow::from(
            "HasAdditionalKeysBit is missing.",
        ))));
    }

    let new_index_column: u64 = reader.read_scalar()?;
    let inner = load_dictionary(reader, inner_type, new_index_column as usize, tz)?;

    let keys_rows: u64 = reader.read_scalar()?;
    let keys = LowCardinalityIndex::load(reader, keys_rows as usize, index_type)?;
    if flags != keys.get_flags() {
        return Err(Error::Driver(DriverError::Deserialize(Cow::from(
            "Unexpected low cardinality serialization flags.",
        ))));
    }
    if (0..keys.len()).any(|row| keys.get_by_index(row) >= inner.len()) {
        return Err(Error::Driver(DriverError::Deserialize(Cow::from(
            "Low cardinality key is out of the dictionary.",
        ))));
    }

    Ok((inner, keys))
}

/// Reads the dictionary of a `LowCardinality(T)` column. The dictionary of a
/// `LowCardinality(Nullable(T))` column is written as plain `T` with no null map, and its key 0
/// stands for NULL (ClickHouse's `SerializationLowCardinality`), so it is read as `T` and key 0
/// is marked null.
fn load_dictionary<R: ReadEx>(
    reader: &mut R,
    inner_type: &str,
    size: usize,
    tz: Tz,
) -> Result<ArcColumnData> {
    let Some(nested_type) = parse_nullable_type(inner_type) else {
        return <dyn ColumnData>::load_data::<ArcColumnWrapper, _>(reader, inner_type, size, tz);
    };
    let inner = <dyn ColumnData>::load_data::<ArcColumnWrapper, _>(reader, nested_type, size, tz)?;
    let mut nulls = vec![0; size];
    if let Some(null_key) = nulls.first_mut() {
        *null_key = 1;
    }
    Ok(Arc::new(NullableColumnData { inner, nulls }))
}

pub(crate) fn read_prefix<R: ReadEx>(reader: &mut R) -> Result<()> {
    let version: u64 = reader.read_scalar()?;
    if version != LOW_CARDINALITY_VERSION {
        return Err(Error::Driver(DriverError::Deserialize(Cow::from(
            "Invalid low cardinality version",
        ))));
    }
    Ok(())
}

impl LowCardinalityColumnData {
    fn get_value_map(&self) -> HashMap<Value, usize> {
        (0..self.index.len())
            .map(|index| {
                let value_index = self.index.get_by_index(index);
                let value: Value = self.inner.at(value_index).into();
                (value, value_index)
            })
            .collect()
    }
}

impl ColumnData for LowCardinalityColumnData {
    fn sql_type(&self) -> SqlType {
        SqlType::LowCardinality(self.inner.sql_type().into())
    }

    fn save(&self, encoder: &mut Encoder, start: usize, end: usize) {
        if start == end {
            return;
        }

        encoder.write(LOW_CARDINALITY_VERSION);
        encoder.write(self.index.get_flags());

        encoder.write(self.inner.len() as u64);
        self.inner.save(encoder, 0, self.inner.len());

        encoder.write((end - start) as u64);
        self.index.save(encoder, start, end)
    }

    fn len(&self) -> usize {
        self.index.len()
    }

    fn push(&mut self, value: Value) {
        let value_map = loop {
            match self.value_map {
                None => self.value_map = Some(self.get_value_map()),
                Some(ref mut value_map) => break value_map,
            };
        };

        match value_map.get_mut(&value) {
            None => {
                let new_index = self.inner.len();
                Arc::get_mut(&mut self.inner)
                    .expect("Column shouldn't be shared")
                    .push(value.clone());
                value_map.insert(value, new_index);
                self.index.push(new_index);
            }
            Some(index) => self.index.push(*index),
        }
    }

    fn at(&self, index: usize) -> ValueRef {
        let ix = self.index.get_by_index(index);
        self.inner.at(ix)
    }

    fn clone_instance(&self) -> BoxColumnData {
        Box::new(Self {
            inner: self.inner.clone(),
            index: self.index.clone(),
            value_map: None,
        })
    }

    fn get_timezone(&self) -> Option<Tz> {
        self.inner.get_timezone()
    }

    unsafe fn get_internals(&self, data_ptr: *mut (), level: u8, props: u32) -> Result<()> {
        if level != 1 {
            return self.inner.get_internals(data_ptr, level, props);
        }
        let Some(accessor) = self.inner.get_low_cardinality_accessor() else {
            return Err(Error::FromSql(FromSqlError::UnsupportedOperation));
        };
        unsafe {
            let data_ref = &mut *(data_ptr as *mut LowCardinalityInternals);
            data_ref.index = &self.index as *const LowCardinalityIndex;
            data_ref.accessor = mem::transmute(accessor);
            Ok(())
        }
    }
}

#[cfg(test)]
mod test {
    use std::io::Cursor;

    use chrono_tz::Tz;

    use super::{
        HAS_ADDITIONAL_KEYS_BIT, LOW_CARDINALITY_VERSION, NEED_UPDATE_DICTIONARY_BIT, TUINT8,
    };
    use crate::{
        binary::Encoder,
        types::{column::Column, Simple, SqlType, ValueRef},
    };

    /// One column of a Native block, from its name on, as ClickHouse 26.3 writes it.
    fn read_column(bytes: &[u8], rows: usize) -> Column<Simple> {
        let mut cursor = Cursor::new(bytes);
        let column = Column::<Simple>::read(&mut cursor, rows, Tz::UTC).unwrap();
        assert_eq!(cursor.position() as usize, bytes.len(), "reads the whole column");
        column
    }

    fn write_lc_string_data(enc: &mut Encoder, dict: &[&str], keys: &[u8]) {
        enc.write(TUINT8 | HAS_ADDITIONAL_KEYS_BIT | NEED_UPDATE_DICTIONARY_BIT);
        enc.write(dict.len() as u64);
        for entry in dict {
            enc.string(entry);
        }
        enc.write(keys.len() as u64);
        enc.write_bytes(keys);
    }

    fn text(value: ValueRef) -> String {
        match value {
            ValueRef::String(bytes) => String::from_utf8(bytes.to_vec()).unwrap(),
            ValueRef::Nullable(either) => match either {
                either::Either::Left(_) => "NULL".to_string(),
                either::Either::Right(inner) => text(*inner),
            },
            ValueRef::Array(_, values) => {
                let items: Vec<String> = values.iter().cloned().map(text).collect();
                format!("[{}]", items.join(","))
            }
            ValueRef::Tuple(values) => {
                let items: Vec<String> = values.iter().cloned().map(text).collect();
                format!("({})", items.join(","))
            }
            ValueRef::Map(_, _, entries) => {
                let mut pairs: Vec<String> = entries
                    .iter()
                    .map(|(k, v)| format!("{}:{}", text(k.clone()), text(v.clone())))
                    .collect();
                pairs.sort();
                format!("{{{}}}", pairs.join(","))
            }
            other => panic!("unexpected value {other:?}"),
        }
    }

    // SELECT toLowCardinality(if(number = 1, NULL, toNullable(toString(number)))) AS c
    // FROM numbers(3): the dictionary is plain String, and key 0 is NULL.
    const NULLABLE: &[u8] = &[
        0x01, 0x63, 0x20, 0x4c, 0x6f, 0x77, 0x43, 0x61, 0x72, 0x64, 0x69, 0x6e, 0x61, 0x6c, 0x69,
        0x74, 0x79, 0x28, 0x4e, 0x75, 0x6c, 0x6c, 0x61, 0x62, 0x6c, 0x65, 0x28, 0x53, 0x74, 0x72,
        0x69, 0x6e, 0x67, 0x29, 0x29, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x06,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x01, 0x30, 0x01, 0x32, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00,
        0x03,
    ];

    // SELECT CAST(if(number = 1, [], ['a', toString(number)]), 'Array(LowCardinality(String))')
    // AS c FROM numbers(3): the state prefix comes before the array offsets.
    const ARRAY: &[u8] = &[
        0x01, 0x63, 0x1d, 0x41, 0x72, 0x72, 0x61, 0x79, 0x28, 0x4c, 0x6f, 0x77, 0x43, 0x61, 0x72,
        0x64, 0x69, 0x6e, 0x61, 0x6c, 0x69, 0x74, 0x79, 0x28, 0x53, 0x74, 0x72, 0x69, 0x6e, 0x67,
        0x29, 0x29, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x06, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x61, 0x01, 0x30, 0x01, 0x32, 0x04, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x02, 0x01, 0x03,
    ];

    // SELECT CAST([], 'Array(LowCardinality(String))') AS c FROM numbers(2): a state prefix, the
    // offsets, and no dictionary.
    const EMPTY_ARRAYS: &[u8] = &[
        0x01, 0x63, 0x1d, 0x41, 0x72, 0x72, 0x61, 0x79, 0x28, 0x4c, 0x6f, 0x77, 0x43, 0x61, 0x72,
        0x64, 0x69, 0x6e, 0x61, 0x6c, 0x69, 0x74, 0x79, 0x28, 0x53, 0x74, 0x72, 0x69, 0x6e, 0x67,
        0x29, 0x29, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];

    #[test]
    fn test_low_cardinality_nullable_key_zero_is_null() {
        let column = read_column(NULLABLE, 3);
        assert_eq!(
            column.data.sql_type(),
            SqlType::LowCardinality(SqlType::Nullable(SqlType::String.into()).into())
        );
        let values: Vec<String> = (0..3).map(|row| text(column.data.at(row))).collect();
        assert_eq!(values, vec!["0", "NULL", "2"]);
    }

    #[test]
    fn test_array_of_low_cardinality_reads_the_prefix_before_the_offsets() {
        let column = read_column(ARRAY, 3);
        let values: Vec<String> = (0..3).map(|row| text(column.data.at(row))).collect();
        assert_eq!(values, vec!["[a,0]", "[]", "[a,2]"]);
    }

    #[test]
    fn test_empty_arrays_of_low_cardinality() {
        let column = read_column(EMPTY_ARRAYS, 2);
        let values: Vec<String> = (0..2).map(|row| text(column.data.at(row))).collect();
        assert_eq!(values, vec!["[]", "[]"]);
    }

    // SELECT toLowCardinality(toString(number)) AS c FROM numbers(3), with its last key changed
    // from 3 to 4, past the four keys of its dictionary.
    const KEY_OUTSIDE: &[u8] = &[
        0x01, 0x63, 0x16, 0x4c, 0x6f, 0x77, 0x43, 0x61, 0x72, 0x64, 0x69, 0x6e, 0x61, 0x6c, 0x69,
        0x74, 0x79, 0x28, 0x53, 0x74, 0x72, 0x69, 0x6e, 0x67, 0x29, 0x01, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x06, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x30, 0x01, 0x31, 0x01, 0x32, 0x03, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x01, 0x02, 0x04,
    ];

    #[test]
    fn test_a_key_outside_the_dictionary_is_an_error() {
        let mut cursor = Cursor::new(KEY_OUTSIDE);
        assert!(Column::<Simple>::read(&mut cursor, 3, Tz::UTC).is_err());
    }

    // Native wire layout per SerializationMap (Array(Tuple(K, V))): key state prefix, then value
    // state prefix, before the map offsets and key/value dictionaries.
    #[test]
    fn test_map_of_low_cardinality_reads_both_prefixes_before_offsets() {
        let mut enc = Encoder::new();
        enc.string("c");
        enc.string("Map(LowCardinality(String), LowCardinality(String))");
        enc.write(LOW_CARDINALITY_VERSION);
        enc.write(LOW_CARDINALITY_VERSION);
        // 3 rows: {k:0}, {}, {k:2}
        enc.write(1_u64);
        enc.write(1_u64);
        enc.write(2_u64);
        write_lc_string_data(&mut enc, &["", "k"], &[1, 1]);
        write_lc_string_data(&mut enc, &["", "0", "2"], &[1, 2]);

        let column = read_column(&enc.get_buffer(), 3);
        let values: Vec<String> = (0..3).map(|row| text(column.data.at(row))).collect();
        assert_eq!(values, vec!["{k:0}", "{}", "{k:2}"]);

        // All-empty maps still carry both state prefixes before the zero offsets.
        let mut empty = Encoder::new();
        empty.string("c");
        empty.string("Map(LowCardinality(String), LowCardinality(String))");
        empty.write(LOW_CARDINALITY_VERSION);
        empty.write(LOW_CARDINALITY_VERSION);
        empty.write(0_u64);
        empty.write(0_u64);

        let column = read_column(&empty.get_buffer(), 2);
        let values: Vec<String> = (0..2).map(|row| text(column.data.at(row))).collect();
        assert_eq!(values, vec!["{}", "{}"]);
    }

    // Native wire layout per SerializationTuple: all element state prefixes precede all element
    // data.
    #[test]
    fn test_tuple_of_low_cardinality_reads_all_prefixes_before_data() {
        let mut enc = Encoder::new();
        enc.string("c");
        enc.string("Tuple(LowCardinality(String), LowCardinality(String))");
        enc.write(LOW_CARDINALITY_VERSION);
        enc.write(LOW_CARDINALITY_VERSION);
        write_lc_string_data(&mut enc, &["", "a", "b"], &[1, 2]);
        write_lc_string_data(&mut enc, &["", "x", "y"], &[1, 2]);

        let column = read_column(&enc.get_buffer(), 2);
        let values: Vec<String> = (0..2).map(|row| text(column.data.at(row))).collect();
        assert_eq!(values, vec!["(a,x)", "(b,y)"]);
    }

    // Native wire layout for Array(LowCardinality(Nullable(String))): state prefix before array
    // offsets, plain String dictionary with no null map, and key 0 marked NULL.
    #[test]
    fn test_array_of_low_cardinality_nullable() {
        let mut enc = Encoder::new();
        enc.string("c");
        enc.string("Array(LowCardinality(Nullable(String)))");
        enc.write(LOW_CARDINALITY_VERSION);
        // 3 rows: [NULL, "0"], [], ["", "2"]
        enc.write(2_u64);
        enc.write(2_u64);
        enc.write(4_u64);
        write_lc_string_data(&mut enc, &["", "", "0", "2"], &[0, 2, 1, 3]);

        let column = read_column(&enc.get_buffer(), 3);
        assert_eq!(
            column.data.sql_type(),
            SqlType::Array(
                SqlType::LowCardinality(SqlType::Nullable(SqlType::String.into()).into()).into()
            )
        );
        let values: Vec<String> = (0..3).map(|row| text(column.data.at(row))).collect();
        assert_eq!(values, vec!["[NULL,0]", "[]", "[,2]"]);
        // Verify key 1 ("") decoded as non-null empty string rather than NULL.
        match column.data.at(2) {
            ValueRef::Array(_, items) => assert_eq!(
                items[0],
                ValueRef::Nullable(either::Either::Right(Box::new(ValueRef::String(b""))))
            ),
            other => panic!("expected Array, got {other:?}"),
        }

        // All-empty arrays: state prefix + zero offsets, no dictionary.
        let mut empty = Encoder::new();
        empty.string("c");
        empty.string("Array(LowCardinality(Nullable(String)))");
        empty.write(LOW_CARDINALITY_VERSION);
        empty.write(0_u64);
        empty.write(0_u64);

        let column = read_column(&empty.get_buffer(), 2);
        let values: Vec<String> = (0..2).map(|row| text(column.data.at(row))).collect();
        assert_eq!(values, vec!["[]", "[]"]);
    }
}
