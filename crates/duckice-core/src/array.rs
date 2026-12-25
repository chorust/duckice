//! Validate native forecasts and explicitly selected statistical forecast layers.

use std::fmt;
use std::sync::Arc;

use serde_json::Value;
use zarrs::array::data_type::{Float32DataType, Float64DataType, Int64DataType, StringDataType};
use zarrs::array::{Array, DataType, FillValue};
use zarrs::metadata::v3::MetadataV3;
use zarrs::storage::AsyncReadableStorageTraits;

use crate::reader::ReaderError;
use crate::session::{redact, SessionError};

/// Axis names in the order the reader expects them.
pub const AXES: [&str; 4] = ["init_time", "lead_time", "latitude", "longitude"];
pub(crate) const STAT_AXES: [&str; 5] = ["init_time", "statistic", "lead_time", "y", "x"];

/// Errors raised while validating an array. All map to FFI code 6 (layout).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LayoutError {
    pub array: String,
    pub reason: String,
}

impl LayoutError {
    pub fn new(array: &str, reason: impl Into<String>) -> Self {
        Self {
            array: array.to_owned(),
            reason: redact(&reason.into()),
        }
    }
}

impl fmt::Display for LayoutError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "array {}: {}", self.array, self.reason)
    }
}

impl std::error::Error for LayoutError {}

impl From<LayoutError> for SessionError {
    fn from(error: LayoutError) -> Self {
        SessionError::Layout(error.to_string())
    }
}

/// The validated shape of an array.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArrayShape {
    pub shape: Vec<u64>,
    pub dimension_names: Vec<String>,
}

/// A codec in the chain described by its v3 metadata name and configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct CodecDesc {
    pub name: String,
    pub configuration: serde_json::Map<String, Value>,
}

impl CodecDesc {
    fn from_metadata(metadata: &MetadataV3) -> Self {
        Self {
            name: metadata.name().to_owned(),
            configuration: metadata
                .configuration()
                .and_then(|config| serde_json::to_value(config).ok())
                .and_then(|value| value.as_object().cloned())
                .unwrap_or_default(),
        }
    }
}

/// A validated numeric or UTF-8 coordinate array.
pub struct CoordinateArray<S>
where
    S: AsyncReadableStorageTraits + 'static,
{
    pub name: String,
    pub array: Array<S>,
    pub shape: ArrayShape,
    pub kind: CoordinateKind,
}

/// Which coordinate an array provides.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CoordinateKind {
    InitTime,
    Statistic,
    LeadTime,
    Latitude,
    Longitude,
}

impl CoordinateKind {
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "init_time" => Some(Self::InitTime),
            "lead_time" => Some(Self::LeadTime),
            "latitude" | "y" => Some(Self::Latitude),
            "longitude" | "x" => Some(Self::Longitude),
            "statistic" => Some(Self::Statistic),
            _ => None,
        }
    }

    pub fn expected_units(self) -> Option<&'static str> {
        match self {
            Self::InitTime => Some("seconds since 1970-01-01"),
            Self::LeadTime => Some("seconds"),
            Self::Statistic => Some("1"),
            Self::Latitude => Some("degree_north"),
            Self::Longitude => Some("degree_east"),
        }
    }

    /// Numeric coordinates use eight-byte elements.
    fn expected_data_type(self) -> DataType {
        match self {
            Self::InitTime => DataType::new(Int64DataType),
            Self::Statistic => DataType::new(StringDataType),
            Self::LeadTime | Self::Latitude | Self::Longitude => DataType::new(Float64DataType),
        }
    }
}

/// The data variable validated for reading.
pub struct DataArray<S>
where
    S: AsyncReadableStorageTraits + 'static,
{
    pub name: String,
    pub array: Array<S>,
    pub shape: ArrayShape,
    pub units: Option<String>,
    /// Finite or NaN missing value explicitly declared via `_FillValue` or
    /// `missing_value` attributes. `None` when only a Zarr storage default
    /// `fill_value` is present.
    pub missing_values: Vec<f32>,
    pub(crate) layer: Option<crate::statistic::Layer>,
}

fn dimension_names(array: &Array<impl AsyncReadableStorageTraits>) -> Vec<String> {
    array
        .dimension_names()
        .clone()
        .unwrap_or_default()
        .into_iter()
        .map(|name| name.map(|n| n.to_string()).unwrap_or_default())
        .collect()
}

fn codecs(array: &Array<impl AsyncReadableStorageTraits>) -> Vec<CodecDesc> {
    array
        .codecs()
        .create_metadatas(&zarrs::array::CodecMetadataOptions::default())
        .iter()
        .map(CodecDesc::from_metadata)
        .collect()
}

/// B8 coordinate layout: `bytes(little)` then `blosc(zstd, 3, shuffle, typesize 8)`.
fn validate_coordinate_codecs(name: &str, codecs: &[CodecDesc]) -> Result<(), LayoutError> {
    if name == "statistic" {
        return match codecs {
            [strings, compression] if strings.name == "vlen-utf8" && compression.name == "zstd" => {
                Ok(())
            }
            _ => Err(LayoutError::new(name, "expected vlen-utf8 + zstd")),
        };
    }
    let ok = codecs.len() == 2
        && codecs[0].name == "bytes"
        && codecs[0]
            .configuration
            .get("endian")
            .and_then(Value::as_str)
            == Some("little")
        && codecs[1].name == "blosc"
        && codecs[1].configuration.get("cname").and_then(Value::as_str) == Some("zstd")
        && codecs[1]
            .configuration
            .get("clevel")
            .and_then(Value::as_i64)
            == Some(3)
        && codecs[1]
            .configuration
            .get("shuffle")
            .and_then(Value::as_str)
            == Some("shuffle")
        && codecs[1]
            .configuration
            .get("typesize")
            .and_then(Value::as_i64)
            == Some(8);
    if ok {
        Ok(())
    } else {
        Err(LayoutError::new(
            name,
            format!("unsupported codec chain for coordinate array: {codecs:?}"),
        ))
    }
}

fn validate_units(
    name: &str,
    attributes: &serde_json::Map<String, Value>,
    expected: &str,
) -> Result<(), LayoutError> {
    match attributes.get("units").and_then(Value::as_str) {
        Some(units) if units == expected => Ok(()),
        Some(units) => Err(LayoutError::new(
            name,
            format!("unsupported units {units:?}, expected {expected:?}"),
        )),
        None => Err(LayoutError::new(name, "missing units attribute")),
    }
}

/// Open and validate a 1-D coordinate array.
pub async fn open_coordinate<S>(
    store: Arc<S>,
    name: &str,
) -> Result<CoordinateArray<S>, LayoutError>
where
    S: AsyncReadableStorageTraits + 'static,
{
    let kind = CoordinateKind::from_name(name)
        .ok_or_else(|| LayoutError::new(name, "not a coordinate array"))?;
    let path = format!("/{name}");
    let array: Array<S> = Array::async_open(store, &path).await.map_err(|error| {
        let hint = if matches!(name, "latitude" | "longitude")
            && matches!(error, zarrs::array::ArrayCreateError::MissingMetadata)
        {
            "; forecasts with statistic/y/x axes require statistic := 'mean' or another statistic"
        } else {
            ""
        };
        LayoutError::new(name, format!("cannot open array: {error}{hint}"))
    })?;
    if array.shape().len() != 1 {
        return Err(LayoutError::new(
            name,
            format!(
                "coordinate must be one-dimensional, got shape {:?}",
                array.shape()
            ),
        ));
    }
    let names = dimension_names(&array);
    if names.first().map(String::as_str) != Some(name) {
        return Err(LayoutError::new(
            name,
            format!("dimension name must be {name:?}, got {names:?}"),
        ));
    }
    if array.data_type() != &kind.expected_data_type() {
        return Err(LayoutError::new(
            name,
            format!("unsupported data type {}", array.data_type()),
        ));
    }
    validate_coordinate_codecs(name, &codecs(&array))?;
    if let Some(expected) = kind.expected_units() {
        validate_units(name, array.attributes(), expected)?;
    }
    if name == "init_time" {
        validate_units(name, array.attributes(), "seconds since 1970-01-01")?;
        let calendar = array.attributes().get("calendar").and_then(Value::as_str);
        if calendar != Some("proleptic_gregorian") {
            return Err(LayoutError::new(
                name,
                "calendar must be proleptic_gregorian",
            ));
        }
    }
    let shape = ArrayShape {
        shape: array.shape().to_vec(),
        dimension_names: names,
    };
    Ok(CoordinateArray {
        name: name.to_owned(),
        array,
        shape,
        kind,
    })
}

/// B4 variable layout: `sharding_indexed` with inner `bytes(little)` +
/// `blosc(zstd, 3, shuffle, typesize 4)`, index codecs `bytes(little)` + `crc32c`.
/// Plain (unsharded) B4 is also accepted per research.md.
fn validate_data_codecs(name: &str, codecs: &[CodecDesc]) -> Result<(), LayoutError> {
    let blosc_b4 = |codec: &CodecDesc| {
        codec.name == "blosc"
            && codec.configuration.get("cname").and_then(Value::as_str) == Some("zstd")
            && codec.configuration.get("clevel").and_then(Value::as_i64) == Some(3)
            && codec.configuration.get("shuffle").and_then(Value::as_str) == Some("shuffle")
            && codec.configuration.get("typesize").and_then(Value::as_i64) == Some(4)
    };
    let bytes_le = |codec: &CodecDesc| {
        codec.name == "bytes"
            && codec.configuration.get("endian").and_then(Value::as_str) == Some("little")
    };
    match codecs {
        [sharding] if sharding.name == "sharding_indexed" => {
            let inner = sharding
                .configuration
                .get("codecs")
                .and_then(Value::as_array)
                .ok_or_else(|| LayoutError::new(name, "sharding codec without inner codecs"))?;
            let inner: Vec<CodecDesc> = inner
                .iter()
                .filter_map(|value| serde_json::from_value::<MetadataV3>(value.clone()).ok())
                .map(|metadata| CodecDesc::from_metadata(&metadata))
                .collect();
            if !(inner.len() == 2 && bytes_le(&inner[0]) && blosc_b4(&inner[1])) {
                return Err(LayoutError::new(
                    name,
                    format!("unsupported inner codec chain {inner:?}"),
                ));
            }
            let index = sharding
                .configuration
                .get("index_codecs")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let index_names: Vec<&str> = index
                .iter()
                .filter_map(|value| value.get("name").and_then(Value::as_str))
                .collect();
            if index_names != ["bytes", "crc32c"] {
                return Err(LayoutError::new(
                    name,
                    format!("unsupported shard index codecs {index_names:?}"),
                ));
            }
            let location = sharding
                .configuration
                .get("index_location")
                .and_then(Value::as_str);
            if !matches!(location, Some("end") | Some("start")) {
                return Err(LayoutError::new(name, "unsupported shard index location"));
            }
            Ok(())
        }
        [bytes, blosc] if bytes_le(bytes) && blosc_b4(blosc) => Ok(()),
        other => Err(LayoutError::new(
            name,
            format!("unsupported codec chain for data array: {other:?}"),
        )),
    }
}

/// Open and validate the data variable.
pub async fn open_data<S>(
    store: Arc<S>,
    name: &str,
    coordinates: &[ArrayShape],
) -> Result<DataArray<S>, ReaderError>
where
    S: AsyncReadableStorageTraits + 'static,
{
    if name.is_empty()
        || name.starts_with('/')
        || name.split('/').any(|part| part == ".." || part.is_empty())
    {
        return Err(LayoutError::new(name, "variable must be a root-group array name").into());
    }
    let (array, layer, axes): (_, _, &[&str]) = if coordinates.len() == STAT_AXES.len() {
        let (array, layer) = crate::statistic::open_layer(store, name).await?;
        (array, Some(layer), &STAT_AXES)
    } else {
        let array = Array::async_open(store, &format!("/{name}"))
            .await
            .map_err(|error| LayoutError::new(name, format!("cannot open array: {error}")))?;
        (array, None, &AXES)
    };
    let names = dimension_names(&array);
    if names != axes || array.shape().len() != axes.len() || coordinates.len() != axes.len() {
        return Err(LayoutError::new(
            name,
            format!("dimension names must be {axes:?}, got {names:?}"),
        )
        .into());
    }
    for ((axis, coordinate), &actual) in axes.iter().zip(coordinates).zip(array.shape()) {
        let expected = coordinate.shape[0];
        if expected != actual {
            return Err(LayoutError::new(
                name,
                format!("axis {axis} length {actual} does not match coordinate length {expected}"),
            )
            .into());
        }
    }
    if array.data_type() != &DataType::new(Float32DataType) {
        return Err(
            LayoutError::new(name, format!("unsupported data type {}", array.data_type())).into(),
        );
    }
    if layer.is_none() {
        validate_data_codecs(name, &codecs(&array))?;
    }
    for (attribute, identity) in [("scale_factor", 1.0), ("add_offset", 0.0)] {
        if let Some(value) = array.attributes().get(attribute) {
            if value.as_f64() != Some(identity) {
                return Err(LayoutError::new(
                    name,
                    format!("non-identity {attribute} is unsupported"),
                )
                .into());
            }
        }
    }
    let units = array
        .attributes()
        .get("units")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let missing_values = declared_missing_value(array.attributes()).map_err(|attribute| {
        LayoutError::new(
            name,
            format!("unsupported {attribute} missing-value encoding"),
        )
    })?;
    let shape = ArrayShape {
        shape: array.shape().to_vec(),
        dimension_names: names,
    };
    Ok(DataArray {
        name: name.to_owned(),
        array,
        shape,
        units,
        missing_values,
        layer,
    })
}

/// Read explicit `_FillValue` and `missing_value` attributes, including the
/// float encoding used by xarray's Zarr backend. The Zarr storage fill default
/// does not establish that matching values are missing.
pub fn declared_missing_value(
    attributes: &serde_json::Map<String, Value>,
) -> Result<Vec<f32>, &'static str> {
    let mut missing = Vec::new();
    for key in ["_FillValue", "missing_value"] {
        let Some(value) = attributes.get(key).filter(|value| !value.is_null()) else {
            continue;
        };
        let values = value
            .as_array()
            .map_or_else(|| std::slice::from_ref(value), Vec::as_slice);
        for value in values {
            let number = value
                .as_f64()
                .map(|number| number as f32)
                .or_else(|| {
                    let text = value.as_str()?;
                    if let Ok(number) = text.parse::<f32>() {
                        return Some(number);
                    }
                    // xarray pairs `_FillValue` with standard Base64 of an
                    // eight-byte little-endian float, even for float32 arrays.
                    if key != "_FillValue" || text.len() != 12 {
                        return None;
                    }
                    use base64::prelude::{Engine as _, BASE64_STANDARD};
                    let bytes: [u8; 8] = BASE64_STANDARD.decode(text).ok()?.try_into().ok()?;
                    Some(f64::from_le_bytes(bytes) as f32)
                })
                .ok_or(key)?;
            missing.push(number);
        }
    }
    Ok(missing)
}

/// Decode the `_FillValue`/`fill_value` as an f32 following the metadata
/// convention (the raw bytes of the encoded value). `None` means "no declared
/// missing value"; storage defaults are never treated as missing.
pub fn decode_fill_value(fill: &FillValue) -> Option<f32> {
    let bytes = fill.as_ne_bytes();
    if bytes.len() == 4 {
        Some(f32::from_ne_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    } else {
        None
    }
}

/// Missing-value rule: NaN always means missing; a declared finite fill value
/// means missing only when the metadata declares it (`_FillValue` or
/// `missing_value`); otherwise a finite value is data.
pub fn is_missing(value: f32, declared_missing: &[f32]) -> bool {
    value.is_nan() || declared_missing.contains(&value)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn desc(name: &str, configuration: serde_json::Value) -> CodecDesc {
        CodecDesc {
            name: name.to_owned(),
            configuration: configuration.as_object().cloned().unwrap_or_default(),
        }
    }

    fn b8() -> Vec<CodecDesc> {
        vec![
            desc("bytes", serde_json::json!({"endian": "little"})),
            desc(
                "blosc",
                serde_json::json!({"cname": "zstd", "clevel": 3, "shuffle": "shuffle", "typesize": 8}),
            ),
        ]
    }

    #[tokio::test]
    async fn missing_spatial_axis_suggests_statistic() {
        let store = Arc::new(zarrs::storage::store::AsyncMemoryStore::new());
        for name in ["latitude", "longitude"] {
            let error = open_coordinate(Arc::clone(&store), name)
                .await
                .err()
                .expect("coordinate metadata is absent");
            assert!(
                error.to_string().contains("require statistic :="),
                "{error}"
            );
        }
    }

    #[test]
    fn coordinate_chain_accepts_b8_only() {
        assert!(validate_coordinate_codecs("latitude", &b8()).is_ok());
        let mut wrong = b8();
        wrong[1]
            .configuration
            .insert("typesize".into(), Value::from(4));
        assert!(validate_coordinate_codecs("latitude", &wrong).is_err());
        assert!(validate_coordinate_codecs("latitude", &b8()[..1]).is_err());
    }

    #[test]
    fn data_chain_accepts_plain_b4_and_sharded_b4() {
        let plain = vec![
            desc("bytes", serde_json::json!({"endian": "little"})),
            desc(
                "blosc",
                serde_json::json!({"cname": "zstd", "clevel": 3, "shuffle": "shuffle", "typesize": 4}),
            ),
        ];
        assert!(validate_data_codecs("t", &plain).is_ok());
        let sharded = vec![desc(
            "sharding_indexed",
            serde_json::json!({
                "chunk_shape": [1, 105, 121, 121],
                "codecs": [
                    {"name": "bytes", "configuration": {"endian": "little"}},
                    {"name": "blosc", "configuration": {"cname": "zstd", "clevel": 3, "shuffle": "shuffle", "typesize": 4}}
                ],
                "index_codecs": [{"name": "bytes", "configuration": {"endian": "little"}}, {"name": "crc32c"}],
                "index_location": "end"
            }),
        )];
        assert!(validate_data_codecs("t", &sharded).is_ok());
        let unknown_outer = vec![desc("gzip", serde_json::json!({}))];
        assert!(validate_data_codecs("t", &unknown_outer).is_err());
        let scaled = vec![desc(
            "sharding_indexed",
            serde_json::json!({"codecs": [{"name": "bytes"}, {"name": "blosc", "configuration": {"cname": "zstd", "clevel": 3, "shuffle": "shuffle", "typesize": 4}}, {"name": "scale_offset"}], "index_codecs": [], "index_location": "end"}),
        )];
        assert!(validate_data_codecs("t", &scaled).is_err());
    }

    #[test]
    fn fill_value_and_missing_rule() {
        let nan_fill = FillValue::new(f32::NAN.to_ne_bytes().to_vec());
        // NaN != NaN under PartialEq, so compare bit patterns instead.
        assert_eq!(
            decode_fill_value(&nan_fill).map(f32::to_bits),
            Some(f32::NAN.to_bits())
        );
        assert!(is_missing(f32::NAN, &[]));
        assert!(!is_missing(0.0, &[]));
        assert!(is_missing(9999.0, &[9999.0]));
        assert!(!is_missing(9999.0, &[]));

        let empty_attrs = serde_json::Map::new();
        assert!(declared_missing_value(&empty_attrs).unwrap().is_empty());

        let fill_attrs = serde_json::json!({"_FillValue": -9999.0})
            .as_object()
            .unwrap()
            .clone();
        assert_eq!(declared_missing_value(&fill_attrs).unwrap(), [-9999.0]);

        let missing_attrs = serde_json::json!({"missing_value": 1e20})
            .as_object()
            .unwrap()
            .clone();
        assert_eq!(declared_missing_value(&missing_attrs).unwrap(), [1e20f32]);

        let nan_attrs = serde_json::json!({"_FillValue": "NaN"})
            .as_object()
            .unwrap()
            .clone();
        assert!(declared_missing_value(&nan_attrs).unwrap()[0].is_nan());
        let encoded = serde_json::json!({"_FillValue": "-9999", "missing_value": [-8888, "-7777"]});
        assert_eq!(
            declared_missing_value(encoded.as_object().unwrap()).unwrap(),
            [-9999.0, -8888.0, -7777.0]
        );
        let xarray_finite = serde_json::json!({"_FillValue": "AAAAAICHw8A="});
        let fill = declared_missing_value(xarray_finite.as_object().unwrap()).unwrap();
        assert!(is_missing(-9999.0, &fill));
        assert!(!is_missing(0.0, &fill));
        let gfs_fill = serde_json::json!({"_FillValue": "AAAAAAAA+H8="});
        assert!(declared_missing_value(gfs_fill.as_object().unwrap()).unwrap()[0].is_nan());
    }

    #[test]
    fn layout_errors_are_redacted() {
        let error = LayoutError::new("t", "failed https://user:pw@h.example/a?x=1");
        assert_eq!(
            error.to_string(),
            "array t: failed https://h.example<redacted>"
        );
    }
}
