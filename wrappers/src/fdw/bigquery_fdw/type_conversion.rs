use pgrx::pg_sys;
use pgrx::datum::{AnyNumeric, Date, Timestamp};
use pgrx::JsonB;
use gcp_bigquery_client::model::query_response::ResultSet;
use supabase_wrappers::interface::Cell;
use super::BigQueryFdwResult;
use std::str::FromStr;

/// Constants for BigQuery timestamp conversion
const MICROSECONDS_THRESHOLD: f64 = 1e12;
const MICROSECONDS_PER_SECOND: f64 = 1_000_000.0;

/// Convert Unix timestamp (seconds since 1970-01-01) to PostgreSQL Timestamp
/// PostgreSQL epoch is 2000-01-01, so we need to subtract 30 years worth of seconds
const POSTGRES_EPOCH_OFFSET_SECONDS: f64 = 946684800.0; // Seconds from 1970-01-01 to 2000-01-01

fn unix_timestamp_to_pg_timestamp(unix_seconds: f64) -> Timestamp {
    let pg_seconds = unix_seconds - POSTGRES_EPOCH_OFFSET_SECONDS;
    let pg_microseconds = (pg_seconds * 1_000_000.0) as i64;
    Timestamp::saturating_from_raw(pg_microseconds)
}

/// Generic trait for BigQuery value access
/// 
/// This trait abstracts the difference between column access by name vs by index,
/// eliminating code duplication in type conversion logic.
trait BigQueryValueAccessor {
    fn get_bool(&self) -> BigQueryFdwResult<Option<bool>>;
    fn get_i64(&self) -> BigQueryFdwResult<Option<i64>>;
    fn get_f64(&self) -> BigQueryFdwResult<Option<f64>>;
    fn get_string(&self) -> BigQueryFdwResult<Option<String>>;
    fn get_json_value(&self) -> BigQueryFdwResult<Option<serde_json::Value>>;
}

/// Accessor for BigQuery columns by name
struct ByNameAccessor<'a> {
    rs: &'a ResultSet,
    col_name: &'a str,
}

impl<'a> BigQueryValueAccessor for ByNameAccessor<'a> {
    fn get_bool(&self) -> BigQueryFdwResult<Option<bool>> {
        Ok(self.rs.get_bool_by_name(self.col_name)?)
    }
    
    fn get_i64(&self) -> BigQueryFdwResult<Option<i64>> {
        Ok(self.rs.get_i64_by_name(self.col_name)?)
    }
    
    fn get_f64(&self) -> BigQueryFdwResult<Option<f64>> {
        Ok(self.rs.get_f64_by_name(self.col_name)?)
    }
    
    fn get_string(&self) -> BigQueryFdwResult<Option<String>> {
        Ok(self.rs.get_string_by_name(self.col_name)?)
    }
    
    fn get_json_value(&self) -> BigQueryFdwResult<Option<serde_json::Value>> {
        Ok(self.rs.get_json_value_by_name(self.col_name)?)
    }
}

/// Accessor for BigQuery columns by index
struct ByIndexAccessor<'a> {
    rs: &'a ResultSet,
    col_index: usize,
}

impl<'a> BigQueryValueAccessor for ByIndexAccessor<'a> {
    fn get_bool(&self) -> BigQueryFdwResult<Option<bool>> {
        Ok(self.rs.get_bool(self.col_index)?)
    }
    
    fn get_i64(&self) -> BigQueryFdwResult<Option<i64>> {
        Ok(self.rs.get_i64(self.col_index)?)
    }
    
    fn get_f64(&self) -> BigQueryFdwResult<Option<f64>> {
        Ok(self.rs.get_f64(self.col_index)?)
    }
    
    fn get_string(&self) -> BigQueryFdwResult<Option<String>> {
        Ok(self.rs.get_string(self.col_index)?)
    }
    
    fn get_json_value(&self) -> BigQueryFdwResult<Option<serde_json::Value>> {
        Ok(self.rs.get_json_value(self.col_index)?)
    }
}

/// Generic conversion function that works with any BigQueryValueAccessor
/// 
/// This eliminates duplication between convert_by_name and convert_by_index
fn convert_generic<A: BigQueryValueAccessor>(
    accessor: A,
    type_oid: pg_sys::Oid,
    column_identifier: &str, // For error messages
) -> BigQueryFdwResult<Option<Cell>> {
    
    match type_oid {
        pg_sys::BOOLOID => Ok(accessor.get_bool()?.map(Cell::Bool)),
        
        pg_sys::CHAROID => Ok(accessor.get_i64()?.map(|v| Cell::I8(v as i8))),
        
        pg_sys::INT2OID => {
            // Try as i64 first, then fallback to f64 for computed expressions
            match accessor.get_i64() {
                Ok(Some(v)) => Ok(Some(Cell::I16(v as i16))),
                Ok(None) => Ok(None),
                Err(_) => {
                    // Fallback to f64 for computed expressions
                    match accessor.get_f64()? {
                        Some(v) => Ok(Some(Cell::I16(v as i16))),
                        None => Ok(None),
                    }
                }
            }
        }
        
        pg_sys::INT4OID => {
            // Try as i64 first, then fallback to f64 for computed expressions
            match accessor.get_i64() {
                Ok(Some(v)) => Ok(Some(Cell::I32(v as i32))),
                Ok(None) => Ok(None),
                Err(_) => {
                    // Fallback to f64 for computed expressions
                    match accessor.get_f64()? {
                        Some(v) => Ok(Some(Cell::I32(v as i32))),
                        None => Ok(None),
                    }
                }
            }
        }
        
        pg_sys::INT8OID => {
            // Try as i64 first, then fallback to f64 for computed expressions
            match accessor.get_i64() {
                Ok(v) => Ok(v.map(Cell::I64)),
                Err(_) => {
                    // BigQuery may return computed expressions as float/numeric
                    match accessor.get_f64()? {
                        Some(v) => Ok(Some(Cell::I64(v as i64))),
                        None => Ok(None),
                    }
                }
            }
        }
        
        pg_sys::FLOAT4OID => Ok(accessor.get_f64()?.map(|v| Cell::F32(v as f32))),
        
        pg_sys::FLOAT8OID => Ok(accessor.get_f64()?.map(Cell::F64)),
        
        pg_sys::NUMERICOID => {
            // Try to get as string first for full precision, fallback to f64
            match accessor.get_string()? {
                Some(s) => {
                    // Parse directly to AnyNumeric to avoid f64 precision loss
                    match AnyNumeric::try_from(s.as_str()) {
                        Ok(numeric) => Ok(Some(Cell::Numeric(numeric))),
                        Err(_) => {
                            // Fallback to f64 conversion if direct string parse fails
                            match s.parse::<f64>() {
                                Ok(v) => Ok(Some(Cell::Numeric(AnyNumeric::try_from(v).map_err(|e| 
                                    super::BigQueryFdwError::TypeConversionError {
                                        column: column_identifier.to_string(),
                                        type_name: "NUMERIC".to_string(),
                                        message: format!("Failed to convert f64 to numeric: {}", e),
                                    }
                                )?))),
                                Err(_) => Ok(Some(Cell::String(s))), // Last resort
                            }
                        }
                    }
                },
                None => {
                    // Fallback to f64 if string is not available
                    match accessor.get_f64()? {
                        Some(v) => Ok(Some(Cell::Numeric(AnyNumeric::try_from(v).map_err(|e| 
                            super::BigQueryFdwError::TypeConversionError {
                                column: column_identifier.to_string(),
                                type_name: "NUMERIC".to_string(),
                                message: format!("Failed to convert f64 to numeric: {}", e),
                            }
                        )?))),
                        None => Ok(None),
                    }
                }
            }
        }
        
        pg_sys::TEXTOID => {
            // First try as string for compatibility
            match accessor.get_string() {
                Ok(v) => Ok(v.map(Cell::String)),
                Err(_) => {
                    // If that fails, try other types and convert to string
                    if let Ok(Some(b)) = accessor.get_bool() {
                        Ok(Some(Cell::String(b.to_string())))
                    } else if let Ok(Some(n)) = accessor.get_i64() {
                        Ok(Some(Cell::String(n.to_string())))
                    } else if let Ok(Some(n)) = accessor.get_f64() {
                        Ok(Some(Cell::String(n.to_string())))
                    } else {
                        Ok(None)
                    }
                }
            }
        }
        
        pg_sys::DATEOID => {
            // BigQuery dates are returned as strings in YYYY-MM-DD format
            match accessor.get_string()? {
                Some(v) => Ok(Some(Cell::Date(Date::from_str(&v).map_err(|e| 
                    super::BigQueryFdwError::TypeConversionError {
                        column: column_identifier.to_string(),
                        type_name: "DATE".to_string(),
                        message: format!("Failed to parse date string '{}': {}", v, e),
                    }
                )?))),
                None => Ok(None),
            }
        }
        
        pg_sys::TIMESTAMPOID => {
            convert_timestamp_with_accessor(accessor)
        }
        
        pg_sys::TIMESTAMPTZOID => {
            convert_timestamp_with_accessor(accessor).map(|opt_cell| {
                opt_cell.map(|cell| match cell {
                    Cell::Timestamp(ts) => Cell::Timestamptz(ts.into()),
                    _ => cell,
                })
            })
        }
        
        pg_sys::JSONBOID => {
            // BigQuery returns JSON as STRING type, so we need to try string first
            match accessor.get_string()? {
                Some(json_str) => {
                    // Parse the JSON string into a serde_json::Value
                    match serde_json::from_str::<serde_json::Value>(&json_str) {
                        Ok(json_val) => Ok(Some(Cell::Json(JsonB(json_val)))),
                        Err(_) => {
                            // If parsing fails, fallback to trying as JSON value directly
                            Ok(accessor.get_json_value()?.map(|v| Cell::Json(JsonB(v))))
                        }
                    }
                }
                None => {
                    // Fallback to trying as JSON value directly
                    Ok(accessor.get_json_value()?.map(|v| Cell::Json(JsonB(v))))
                }
            }
        }
        
        // PostgreSQL JSON type (OID 114) - using raw OID value since no constant is defined  
        type_oid if type_oid == pg_sys::Oid::from(114) => {
            // For regular JSON type, return as string since PostgreSQL expects raw JSON text
            match accessor.get_string()? {
                Some(json_str) => Ok(Some(Cell::String(json_str))),
                None => {
                    // Fallback to trying as JSON value directly  
                    Ok(accessor.get_json_value()?.map(|v| Cell::Json(JsonB(v))))
                }
            }
        }
        
        // For complex array types, we'll keep the existing specialized functions
        // These require more complex JSON parsing logic
        _ => Ok(None), // Return None for unsupported/complex types
    }
}

/// Convert timestamp value using generic accessor
fn convert_timestamp_with_accessor<A: BigQueryValueAccessor>(accessor: A) -> BigQueryFdwResult<Option<Cell>> {
    // First try to get as f64 (could be seconds or microseconds)
    match accessor.get_f64() {
        Ok(Some(val)) => {
            // Check if this looks like microseconds or seconds
            if val > MICROSECONDS_THRESHOLD {
                // Treat as microseconds
                let seconds = val / MICROSECONDS_PER_SECOND;
                let ts = unix_timestamp_to_pg_timestamp(seconds);
                Ok(Some(Cell::Timestamp(ts)))
            } else {
                // Treat as seconds (standard BigQuery timestamp)
                let ts = unix_timestamp_to_pg_timestamp(val);
                Ok(Some(Cell::Timestamp(ts)))
            }
        },
        _ => {
            // Try as i64 (microseconds)
            match accessor.get_i64() {
                Ok(Some(microseconds)) => {
                    let seconds = microseconds as f64 / 1_000_000.0;
                    let ts = unix_timestamp_to_pg_timestamp(seconds);
                    Ok(Some(Cell::Timestamp(ts)))
                },
                _ => {
                    // Fallback to string parsing
                    match accessor.get_string()? {
                        Some(v) => {
                            // Try parsing as microsecond timestamp (either integer or float)
                            if let Ok(microseconds) = v.parse::<i64>() {
                                let seconds = microseconds as f64 / 1_000_000.0;
                                let ts = unix_timestamp_to_pg_timestamp(seconds);
                                Ok(Some(Cell::Timestamp(ts)))
                            } else if let Ok(microseconds_f64) = v.parse::<f64>() {
                                // Handle scientific notation like "1.75135e+15"
                                if microseconds_f64 > MICROSECONDS_THRESHOLD {
                                    let seconds = microseconds_f64 / MICROSECONDS_PER_SECOND;
                                    let ts = unix_timestamp_to_pg_timestamp(seconds);
                                    Ok(Some(Cell::Timestamp(ts)))
                                } else {
                                    let ts = unix_timestamp_to_pg_timestamp(microseconds_f64);
                                    Ok(Some(Cell::Timestamp(ts)))
                                }
                            } else {
                                // Try parsing as ISO timestamp string
                                match Timestamp::from_str(&v) {
                                    Ok(ts) => Ok(Some(Cell::Timestamp(ts))),
                                    Err(_) => Ok(None), // Skip invalid timestamps
                                }
                            }
                        },
                        None => Ok(None),
                    }
                }
            }
        }
    }
}

/// Convert BigQuery value to PostgreSQL Cell by column index (for aggregates)
pub fn convert_by_index(
    rs: &ResultSet,
    col_index: usize,
    type_oid: pg_sys::Oid,
) -> BigQueryFdwResult<Option<Cell>> {
    let accessor = ByIndexAccessor { rs, col_index };
    convert_generic(accessor, type_oid, &format!("index_{}", col_index))
}

/// Convert BigQuery value to PostgreSQL Cell by column name
pub fn convert_by_name(
    rs: &ResultSet,
    col_name: &str,
    type_oid: pg_sys::Oid,
) -> BigQueryFdwResult<Option<Cell>> {
    let accessor = ByNameAccessor { rs, col_name };
    match convert_generic(accessor, type_oid, col_name) {
        Ok(result) => Ok(result),
        Err(_) => {
            // For complex array types, use existing specialized functions
            match type_oid {
                pg_sys::TEXTARRAYOID => convert_text_array_by_name(rs, col_name),
                pg_sys::INT8ARRAYOID => convert_int8_array_by_name(rs, col_name),
                pg_sys::FLOAT8ARRAYOID => convert_float8_array_by_name(rs, col_name),
                pg_sys::BOOLARRAYOID => convert_bool_array_by_name(rs, col_name),
                _ => Ok(None),
            }
        }
    }
}






/// Convert text array from BigQuery
fn convert_text_array_by_name(
    rs: &ResultSet,
    col_name: &str,
) -> BigQueryFdwResult<Option<Cell>> {
    // BigQuery returns REPEATED fields as [{"v": "value1"}, {"v": "value2"}]
    match rs.get_json_value_by_name(col_name)? {
        Some(json_val) => {
            if let Some(arr) = json_val.as_array() {
                let string_vec: Vec<Option<String>> = arr
                    .iter()
                    .map(|v| {
                        if v.is_null() {
                            None
                        } else {
                            // Extract value from BigQuery's {"v": "actual_value"} format
                            if let Some(obj) = v.as_object() {
                                if let Some(val) = obj.get("v") {
                                    val.as_str().map(|s| s.to_string())
                                } else {
                                    None
                                }
                            } else {
                                // Fallback: try direct string conversion
                                v.as_str().map(|s| s.to_string())
                            }
                        }
                    })
                    .collect();
                Ok(Some(Cell::StringArray(string_vec)))
            } else {
                // Fallback: try to get as a single string
                if let Some(s) = json_val.as_str() {
                    Ok(Some(Cell::StringArray(vec![Some(s.to_string())])))
                } else {
                    Ok(None)
                }
            }
        }
        None => {
            // Fallback: try to get as string directly
            match rs.get_string_by_name(col_name)? {
                Some(s) => Ok(Some(Cell::StringArray(vec![Some(s)]))),
                None => Ok(None),
            }
        }
    }
}

/// Convert int8 array from BigQuery
fn convert_int8_array_by_name(
    rs: &ResultSet,
    col_name: &str,
) -> BigQueryFdwResult<Option<Cell>> {
    // BigQuery returns REPEATED fields as [{"v": "value1"}, {"v": "value2"}]
    match rs.get_json_value_by_name(col_name)? {
        Some(json_val) => {
            if let Some(arr) = json_val.as_array() {
                let int_vec: Vec<Option<i64>> = arr
                    .iter()
                    .map(|v| {
                        if v.is_null() {
                            None
                        } else {
                            // Extract value from BigQuery's {"v": "actual_value"} format
                            if let Some(obj) = v.as_object() {
                                if let Some(val) = obj.get("v") {
                                    val.as_i64()
                                } else {
                                    None
                                }
                            } else {
                                // Fallback: try direct number conversion
                                v.as_i64()
                            }
                        }
                    })
                    .collect();
                Ok(Some(Cell::I64Array(int_vec)))
            } else {
                // Fallback: try to get as a single number
                if let Some(i) = json_val.as_i64() {
                    Ok(Some(Cell::I64Array(vec![Some(i)])))
                } else {
                    Ok(None)
                }
            }
        }
        None => {
            // Fallback: try to get as i64 directly
            match rs.get_i64_by_name(col_name)? {
                Some(i) => Ok(Some(Cell::I64Array(vec![Some(i)]))),
                None => Ok(None),
            }
        }
    }
}

/// Convert float8 array from BigQuery
fn convert_float8_array_by_name(
    rs: &ResultSet,
    col_name: &str,
) -> BigQueryFdwResult<Option<Cell>> {
    // BigQuery returns REPEATED fields as [{"v": "value1"}, {"v": "value2"}]
    match rs.get_json_value_by_name(col_name)? {
        Some(json_val) => {
            if let Some(arr) = json_val.as_array() {
                let float_vec: Vec<Option<f64>> = arr
                    .iter()
                    .map(|v| {
                        if v.is_null() {
                            None
                        } else {
                            // Extract value from BigQuery's {"v": "actual_value"} format
                            if let Some(obj) = v.as_object() {
                                if let Some(val) = obj.get("v") {
                                    val.as_f64()
                                } else {
                                    None
                                }
                            } else {
                                // Fallback: try direct number conversion
                                v.as_f64()
                            }
                        }
                    })
                    .collect();
                Ok(Some(Cell::F64Array(float_vec)))
            } else {
                Ok(None)
            }
        }
        None => Ok(None),
    }
}

/// Convert bool array from BigQuery
fn convert_bool_array_by_name(
    rs: &ResultSet,
    col_name: &str,
) -> BigQueryFdwResult<Option<Cell>> {
    // BigQuery returns REPEATED fields as [{"v": "value1"}, {"v": "value2"}]
    match rs.get_json_value_by_name(col_name)? {
        Some(json_val) => {
            if let Some(arr) = json_val.as_array() {
                let bool_vec: Vec<Option<bool>> = arr
                    .iter()
                    .map(|v| {
                        if v.is_null() {
                            None
                        } else {
                            // Extract value from BigQuery's {"v": "actual_value"} format
                            if let Some(obj) = v.as_object() {
                                if let Some(val) = obj.get("v") {
                                    val.as_bool()
                                } else {
                                    None
                                }
                            } else {
                                // Fallback: try direct bool conversion
                                v.as_bool()
                            }
                        }
                    })
                    .collect();
                Ok(Some(Cell::BoolArray(bool_vec)))
            } else {
                Ok(None)
            }
        }
        None => Ok(None),
    }
}

