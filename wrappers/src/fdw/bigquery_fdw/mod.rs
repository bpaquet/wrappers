#![allow(clippy::module_inception)]

use gcp_bigquery_client::error::BQError;
use pgrx::pg_sys::panic::ErrorReport;
use pgrx::{prelude::DateTimeConversionError, PgSqlErrorCode};
use supabase_wrappers::prelude::{CreateRuntimeError, OptionsError};
use thiserror::Error;

mod bigquery_fdw;
mod type_conversion;
mod sql_builder;
mod tests;

#[derive(Error, Debug)]
enum BigQueryFdwError {
    #[error("{0}")]
    CreateRuntimeError(#[from] CreateRuntimeError),

    #[error("{0}")]
    OptionsError(#[from] OptionsError),

    #[error("big query error: {0}")]
    BigQueryError(#[from] BQError),

    #[error("field {0} type not supported")]
    UnsupportedFieldType(String),

    #[error("{0}")]
    NumericConversionError(#[from] pgrx::numeric::Error),

    #[error("{0}")]
    DateTimeConversionError(#[from] DateTimeConversionError),

    /// SQL builder and parsing errors
    #[error("SQL builder error: {message}")]
    SqlBuilderError { message: String },

    /// Column specification parsing errors
    #[error("Column specification error: {spec} - {message}")]
    ColumnSpecificationError { spec: String, message: String },

    /// Type conversion errors with context
    #[error("Type conversion error for column '{column}' (type {type_name}): {message}")]
    TypeConversionError {
        column: String,
        type_name: String,
        message: String,
    },

    /// Authentication and connection errors
    #[error("Authentication error: {message}")]
    AuthenticationError { message: String },

    /// Query execution errors with context
    #[error("Query execution failed: {sql} - {message}")]
    QueryExecutionError { sql: String, message: String },

    /// Configuration validation errors
    #[error("Configuration error: {field} - {message}")]
    ConfigurationError { field: String, message: String },
}

impl From<BigQueryFdwError> for ErrorReport {
    fn from(value: BigQueryFdwError) -> Self {
        match value {
            BigQueryFdwError::CreateRuntimeError(e) => e.into(),
            BigQueryFdwError::OptionsError(e) => e.into(),
            BigQueryFdwError::BigQueryError(e) => ErrorReport::new(
                PgSqlErrorCode::ERRCODE_FDW_INVALID_DATA_TYPE,
                format!("{e}"),
                "",
            ),
            BigQueryFdwError::SqlBuilderError { .. } => ErrorReport::new(
                PgSqlErrorCode::ERRCODE_FDW_ERROR,
                format!("{value}"),
                "",
            ),
            BigQueryFdwError::ColumnSpecificationError { .. } => ErrorReport::new(
                PgSqlErrorCode::ERRCODE_FDW_INVALID_COLUMN_NAME,
                format!("{value}"),
                "",
            ),
            BigQueryFdwError::TypeConversionError { .. } => ErrorReport::new(
                PgSqlErrorCode::ERRCODE_FDW_INVALID_DATA_TYPE,
                format!("{value}"),
                "",
            ),
            BigQueryFdwError::AuthenticationError { .. } => ErrorReport::new(
                PgSqlErrorCode::ERRCODE_FDW_UNABLE_TO_ESTABLISH_CONNECTION,
                format!("{value}"),
                "",
            ),
            BigQueryFdwError::QueryExecutionError { .. } => ErrorReport::new(
                PgSqlErrorCode::ERRCODE_FDW_ERROR,
                format!("{value}"),
                "",
            ),
            BigQueryFdwError::ConfigurationError { .. } => ErrorReport::new(
                PgSqlErrorCode::ERRCODE_FDW_INVALID_OPTION_NAME,
                format!("{value}"),
                "",
            ),
            _ => ErrorReport::new(PgSqlErrorCode::ERRCODE_FDW_ERROR, format!("{value}"), ""),
        }
    }
}

type BigQueryFdwResult<T> = Result<T, BigQueryFdwError>;
