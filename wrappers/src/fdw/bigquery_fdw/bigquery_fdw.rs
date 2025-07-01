use crate::stats;
use gcp_bigquery_client::{
    client_builder::ClientBuilder,
    model::{
        get_query_results_parameters::GetQueryResultsParameters, job_reference::JobReference,
        query_request::QueryRequest, query_response::ResultSet,
        table_data_insert_all_request::TableDataInsertAllRequest,
    },
    Client,
};
use pgrx::prelude::PgSqlErrorCode;
use serde_json::json;
use std::collections::HashMap;
use std::sync::{OnceLock, Mutex};

use crate::setup_rustls_default_crypto_provider;
use supabase_wrappers::prelude::*;
use super::type_conversion;
use super::sql_builder::{BigQuerySqlBuilder, ColumnSpecParser};
use gcp_bigquery_client::auth::create_shell_script_authenticator;

// Shared runtime to avoid creating multiple runtime instances
// which can lead to "Too many open files" errors
static SHARED_RUNTIME: OnceLock<Runtime> = OnceLock::new();
static INIT_LOCK: Mutex<()> = Mutex::new(());

fn get_shared_runtime() -> BigQueryFdwResult<&'static Runtime> {
    if let Some(rt) = SHARED_RUNTIME.get() {
        return Ok(rt);
    }
    
    let _guard = INIT_LOCK.lock().unwrap();
    // Check again after acquiring lock
    if let Some(rt) = SHARED_RUNTIME.get() {
        return Ok(rt);
    }
    
    let rt = create_async_runtime()?;
    SHARED_RUNTIME.set(rt).map_err(|_| BigQueryFdwError::OptionsError(
        OptionsError::OptionNameNotFound("Failed to initialize shared runtime".to_string())
    ))?;
    
    Ok(SHARED_RUNTIME.get().unwrap())
}


#[wrappers_fdw(
    version = "0.1.6",
    author = "Supabase",
    website = "https://github.com/supabase/wrappers/tree/main/wrappers/src/fdw/bigquery_fdw",
    error_type = "BigQueryFdwError"
)]
pub(crate) struct BigQueryFdw {
    client: Option<Client>,
    project_id: String,
    dataset_id: String,
    table: String,
    rowid_col: String,
    tgt_cols: Vec<Column>,
    job_ref: Option<JobReference>,
    page_token: Option<String>,
    scan_result: Option<ResultSet>,
    is_aggregate: bool,
    is_distinct: bool,
}

impl BigQueryFdw {
    const FDW_NAME: &'static str = "BigQueryFdw";
    
    // Option keys for internal state communication
    const ORIGINAL_COLUMN_ORDER_KEY: &'static str = "__original_column_order";
    const GROUP_BY_COLUMNS_KEY: &'static str = "__group_by_columns";
    const AGGREGATE_MARKER_KEY: &'static str = "__aggregate_marker";
    const DISTINCT_MARKER_KEY: &'static str = "__distinct_marker";
    
    // Default location for BigQuery queries
    const DEFAULT_LOCATION: &'static str = "US";
    
    // Default timeout for BigQuery queries (2 minutes in milliseconds)
    const DEFAULT_TIMEOUT_MS: i32 = 120_000;
    
    // Default row and width estimates for cost calculation
    const DEFAULT_ROW_ESTIMATE: i64 = 1_000_000;
    const DEFAULT_WIDTH_ESTIMATE: i32 = 100;
    
    // Column type prefixes used in original column order encoding - now handled by sql_builder
    // Keeping constants for backward compatibility but parsing is now in ColumnSpecParser

    /// Validate BigQuery project_id format
    fn validate_project_id(project_id: &str) -> Result<(), String> {
        if project_id.is_empty() {
            return Err("project_id cannot be empty".to_string());
        }
        
        // BigQuery project IDs must be 6-30 characters long and contain only lowercase letters, digits, and hyphens
        // They must start with a letter or digit and cannot end with a hyphen
        if project_id.len() < 6 || project_id.len() > 30 {
            return Err(format!("project_id '{}' must be 6-30 characters long", project_id));
        }
        
        let first_char = project_id.chars().next().unwrap();
        if !first_char.is_ascii_alphanumeric() {
            return Err(format!("project_id '{}' must start with a letter or digit", project_id));
        }
        
        if project_id.ends_with('-') {
            return Err(format!("project_id '{}' cannot end with a hyphen", project_id));
        }
        
        if !project_id.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-') {
            return Err(format!("project_id '{}' can only contain lowercase letters, digits, and hyphens", project_id));
        }
        
        Ok(())
    }

    /// Validate BigQuery dataset_id format
    fn validate_dataset_id(dataset_id: &str) -> Result<(), String> {
        if dataset_id.is_empty() {
            return Err("dataset_id cannot be empty".to_string());
        }
        
        // BigQuery dataset IDs must be 1-1024 characters long and contain only letters, digits, and underscores
        // They must start with a letter or underscore
        if dataset_id.len() > 1024 {
            return Err(format!("dataset_id '{}' must be 1024 characters or less", dataset_id));
        }
        
        let first_char = dataset_id.chars().next().unwrap();
        if !first_char.is_ascii_alphabetic() && first_char != '_' {
            return Err(format!("dataset_id '{}' must start with a letter or underscore", dataset_id));
        }
        
        if !dataset_id.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err(format!("dataset_id '{}' can only contain letters, digits, and underscores", dataset_id));
        }
        
        Ok(())
    }


    fn map_postgres_column_to_bigquery(&self, postgres_column: &str) -> String {
        // Column names are mapped 1:1 between PostgreSQL and BigQuery
        postgres_column.to_string()
    }

    /// Build aggregate SQL using the builder pattern
    /// 
    /// This replaces the complex string manipulation with a clean, testable builder approach
    fn build_aggregate_sql_with_column_order(
        &self,
        table: &str,
        where_clause: &str,
        group_by_clause: &str,
        options: &HashMap<String, String>,
    ) -> BigQueryFdwResult<String> {
        // Get the original column order specification
        let original_order_str = options.get(Self::ORIGINAL_COLUMN_ORDER_KEY)
            .ok_or_else(|| BigQueryFdwError::SqlBuilderError {
                message: format!(
                    "Original column order not available for aggregate query. \
                    This indicates an issue with query planning. Target columns: {:?}",
                    self.tgt_cols.iter().map(|c| &c.name).collect::<Vec<_>>()
                )
            })?;
        
        // Parse column specifications using the dedicated parser
        let column_mapper = |col: &str| self.map_postgres_column_to_bigquery(col);
        let select_expressions = ColumnSpecParser::parse_column_specs(original_order_str, column_mapper)?;
        
        // Build the SQL using the builder pattern
        let mut builder = BigQuerySqlBuilder::new()
            .select_many(select_expressions)
            .from(table);
        
        // Add WHERE conditions if present
        if !where_clause.is_empty() {
            // Remove the " WHERE " prefix if present and add the condition
            let condition = where_clause.strip_prefix(" WHERE ").unwrap_or(where_clause);
            if !condition.is_empty() {
                builder = builder.where_condition(condition);
            }
        }
        
        // Add GROUP BY clauses if present
        if !group_by_clause.is_empty() {
            // Remove the " GROUP BY " prefix if present
            let group_by = group_by_clause.strip_prefix(" GROUP BY ").unwrap_or(group_by_clause);
            if !group_by.is_empty() {
                let group_columns: Vec<&str> = group_by.split(',').map(|s| s.trim()).collect();
                builder = builder.group_by_many(group_columns);
            }
        }
        
        // Build and return the final SQL
        builder.build()
    }

    fn correct_column_names_in_where_clause(&self, where_clause: &str) -> String {
        // Since the relid fix in scan.rs ensures correct column resolution,
        // we can pass through the WHERE clause as-is
        where_clause.to_string()
    }

    /// Build WHERE clause from quals if they exist
    fn build_where_clause(&self, quals: &[Qual]) -> String {
        if quals.is_empty() {
            String::new()
        } else {
            let cond = quals
                .iter()
                .map(|q| q.deparse())
                .collect::<Vec<String>>()
                .join(" and ");
            let corrected_cond = self.correct_column_names_in_where_clause(&cond);
            format!(" WHERE {}", corrected_cond)
        }
    }

    /// Build ORDER BY clause from sorts if they exist
    fn build_order_by_clause(&self, sorts: &[Sort]) -> String {
        if sorts.is_empty() {
            String::new()
        } else {
            let order_by = sorts
                .iter()
                .map(|sort| sort.deparse())
                .collect::<Vec<String>>()
                .join(", ");
            format!(" ORDER BY {}", order_by)
        }
    }

    /// Build LIMIT clause if limit exists
    fn build_limit_clause(&self, limit: &Option<Limit>) -> String {
        if let Some(limit) = limit {
            let real_limit = limit.offset + limit.count;
            format!(" LIMIT {}", real_limit)
        } else {
            String::new()
        }
    }

    fn deparse_target_list(&self, columns: &[Column]) -> String {
        if columns.is_empty() {
            "*".to_string()
        } else {
            columns
                .iter()
                .map(|c| c.name.clone())
                .collect::<Vec<String>>()
                .join(", ")
        }
    }

    fn deparse_from_clause(&self, table: &str) -> String {
        if table.starts_with('(') {
            table.to_string()
        } else {
            format!("`{}.{}.{}`", self.project_id, self.dataset_id, table)
        }
    }

    /// Build a standard SELECT query using the builder pattern
    fn deparse(
        &self,
        quals: &[Qual],
        columns: &[Column],
        sorts: &[Sort],
        limit: &Option<Limit>,
    ) -> BigQueryFdwResult<String> {
        let table = self.deparse_from_clause(&self.table);
        
        // Start building the query
        let mut builder = BigQuerySqlBuilder::new()
            .from(table);
        
        // Add SELECT columns
        if columns.is_empty() {
            builder = builder.select("*");
        } else {
            let column_names: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();
            builder = builder.select_many(column_names);
        }
        
        // Add WHERE conditions
        if !quals.is_empty() {
            let conditions: Vec<String> = quals
                .iter()
                .map(|q| self.correct_column_names_in_where_clause(&q.deparse()))
                .collect();
            builder = builder.where_conditions(conditions);
        }
        
        // Add ORDER BY clauses
        if !sorts.is_empty() {
            let order_clauses: Vec<String> = sorts.iter().map(|sort| sort.deparse()).collect();
            builder = builder.order_by_many(order_clauses);
        }
        
        // Add LIMIT clause
        if let Some(limit) = limit {
            let total_limit = limit.offset + limit.count;
            builder = builder.limit(total_limit as u64);
        }
        
        // Build and return the SQL
        builder.build()
    }

    // read one source row from result set and convert it to Postgres row
    fn extract_row(
        tgt_cols: &[Column],
        row: &mut Row,
        rs: &mut ResultSet,
        is_aggregate: bool,
        is_distinct: bool,
    ) -> BigQueryFdwResult<bool> {
        if !rs.next_row() {
            return Ok(false);
        }


        // convert BigQuery field to Cell
        for (col_index, tgt_col) in tgt_cols.iter().enumerate() {
            
            // For DISTINCT queries, check if the column exists in the result set
            // If not, push a NULL value
            if is_distinct {
                // Check if this column exists in the result set
                let column_exists = rs.column_index(&tgt_col.name).is_some();
                if !column_exists {
                    row.push(&tgt_col.name, None as Option<Cell>);
                    continue;
                }
            }
            
            // For aggregate queries, BigQuery returns results with column names like "f0_", "max", etc.
            // We need to access by column index rather than by the original column name
            let cell = if is_aggregate {
                // Try to access the column by index, but handle the case where we don't have enough columns
                match type_conversion::convert_by_index(rs, col_index, tgt_col.type_oid) {
                    Ok(cell) => {
                        cell
                    },
                    Err(err) => {
                        // If we can't access by index, it likely means we have a column count mismatch
                        pgrx::warning!("Failed to access column at index {} for target column '{}': {}. This indicates a mismatch between PostgreSQL target columns and BigQuery result columns.", col_index, tgt_col.name, err);
                        None
                    }
                }
            } else {
                type_conversion::convert_by_name(rs, &tgt_col.name, tgt_col.type_oid)?
            };
            
            row.push(&tgt_col.name, cell);
        }

        Ok(true)
    }
}

impl ForeignDataWrapper<BigQueryFdwError> for BigQueryFdw {
    fn new(server: ForeignServer) -> Result<Self, BigQueryFdwError> {
        setup_rustls_default_crypto_provider();

        let project_id = server.options.get("project_id")
            .map(|s| s.to_string())
            .or_else(|| std::env::var("PROJECT_ID").ok())
            .ok_or_else(|| BigQueryFdwError::OptionsError(OptionsError::OptionNameNotFound("project_id option or PROJECT_ID environment variable not set".to_string())))?;

        // Validate project_id format
        if let Err(validation_error) = Self::validate_project_id(&project_id) {
            return Err(BigQueryFdwError::ConfigurationError {
                field: "project_id".to_string(),
                message: validation_error,
            });
        }

        let dataset_id = server.options.get("dataset_id")
            .map(|s| s.to_string())
            .or_else(|| std::env::var("DATASET_ID").ok())
            .ok_or_else(|| BigQueryFdwError::OptionsError(OptionsError::OptionNameNotFound("dataset_id option or DATASET_ID environment variable not set".to_string())))?;

        // Validate dataset_id format  
        if let Err(validation_error) = Self::validate_dataset_id(&dataset_id) {
            return Err(BigQueryFdwError::ConfigurationError {
                field: "dataset_id".to_string(),
                message: validation_error,
            });
        }

        let mut ret = BigQueryFdw {
            client: None,
            project_id,
            dataset_id,
            table: "".to_string(),
            rowid_col: "".to_string(),
            tgt_cols: Vec::new(),
            job_ref: None,
            page_token: None,
            scan_result: None,
            is_aggregate: false,
            is_distinct: false,
        };

        let api_endpoint = server
            .options
            .get("api_endpoint")
            .map(|t| t.to_owned())
            .unwrap_or_else(|| "https://bigquery.googleapis.com/bigquery/v2".to_string());

        ret.client = None;
        // Authentication using shell script authenticator
        let script_path = server
            .options
            .get("auth_script_path")
            .map(|s| s.to_string())
            .or_else(|| std::env::var("SHELL_SCRIPT_AUTHENTICATOR_PATH").ok())
            .ok_or_else(|| BigQueryFdwError::AuthenticationError {
                message: "Authentication script path not configured. Set 'auth_script_path' server option or SHELL_SCRIPT_AUTHENTICATOR_PATH environment variable.".to_string()
            })?;

        let rt = get_shared_runtime()?;
        match rt.block_on(create_shell_script_authenticator(&script_path)) {
            Ok(authenticator) => {
                ret.client = match rt.block_on(
                    ClientBuilder::new()
                        .with_v2_base_url(api_endpoint)
                        .build_from_authenticator(authenticator),
                ) {
                    Ok(client) => {
                        Some(client)
                    }
                    Err(err) => {
                        return Err(BigQueryFdwError::AuthenticationError {
                            message: format!("Failed to create BigQuery client: {}", err),
                        });
                    }
                };
            }
            Err(err) => {
                return Err(BigQueryFdwError::AuthenticationError {
                    message: format!("Failed to create authenticator: {}", err),
                });
            }
        }

        if ret.client.is_none() {
            return Err(BigQueryFdwError::AuthenticationError {
                message: "Client creation failed: authentication error".to_string(),
            });
        }

        stats::inc_stats(Self::FDW_NAME, stats::Metric::CreateTimes, 1);

        Ok(ret)
    }

    fn get_rel_size(
        &mut self,
        _quals: &[Qual],
        _columns: &[Column],
        _sorts: &[Sort],
        _limit: &Option<Limit>,
        _options: &HashMap<String, String>,
    ) -> Result<(i64, i32), BigQueryFdwError> {
        // Return reasonable estimates
        Ok((Self::DEFAULT_ROW_ESTIMATE, Self::DEFAULT_WIDTH_ESTIMATE))
    }

    fn begin_scan(
        &mut self,
        quals: &[Qual],
        columns: &[Column],
        sorts: &[Sort],
        limit: &Option<Limit>,
        options: &HashMap<String, String>,
    ) -> Result<(), BigQueryFdwError> {
        self.table = require_option("table", options)?.to_string();
        self.tgt_cols = columns.to_vec();
        
        
        // Column detection will be done in the WHERE clause correction function

        let location = options.get("location")
            .map(|s| s.to_string())
            .or_else(|| std::env::var("LOCATION").ok())
            .unwrap_or_else(|| Self::DEFAULT_LOCATION.to_string());

        // Use default timeout constant
        let timeout: i32 = if let Some(timeout_str) = options.get("timeout") {
            match timeout_str.parse::<i32>() {
                Ok(t) if t > 0 => t,
                Ok(invalid_value) => {
                    report_error(
                        PgSqlErrorCode::ERRCODE_FDW_ERROR,
                        &format!("BigQuery FDW: timeout value must be positive, got: {}", invalid_value),
                    );
                    Self::DEFAULT_TIMEOUT_MS // This won't be reached due to report_error
                }
                Err(_) => {
                    report_error(
                        PgSqlErrorCode::ERRCODE_FDW_ERROR,
                        &format!("BigQuery FDW: invalid timeout value '{}', must be a positive integer (milliseconds)", timeout_str),
                    );
                    Self::DEFAULT_TIMEOUT_MS // This won't be reached due to report_error
                }
            }
        } else {
            Self::DEFAULT_TIMEOUT_MS
        };

        if let Some(client) = &self.client {
            // Check if this is an aggregate operation from the state marker
            self.is_aggregate = options.get(Self::AGGREGATE_MARKER_KEY).is_some();
            self.is_distinct = options.get(Self::DISTINCT_MARKER_KEY).is_some();
            
            
            let sql = if self.is_distinct {
                // Handle DISTINCT operation
                
                // Check if we have specific distinct columns from the planner
                let distinct_columns = if let Some(distinct_cols_str) = options.get("__distinct_columns") {
                    // Parse the comma-separated column names
                    let col_names: Vec<&str> = distinct_cols_str.split(',').collect();
                    // Filter columns to only include the ones in the distinct list
                    columns.iter()
                        .filter(|col| col_names.contains(&col.name.as_str()))
                        .cloned()
                        .collect::<Vec<Column>>()
                } else {
                    columns.to_vec()
                };
                
                
                let distinct_sql = format!("SELECT DISTINCT {} FROM {}", 
                    self.deparse_target_list(&distinct_columns),
                    self.deparse_from_clause(&self.table)
                );
                
                // Add WHERE clause if quals exist
                let where_clause = self.build_where_clause(quals);
                
                // Add ORDER BY if sorts exist
                let order_by_clause = self.build_order_by_clause(sorts);
                
                // Add LIMIT if it exists
                let limit_clause = self.build_limit_clause(limit);
                
                let final_sql = format!("{}{}{}{}", distinct_sql, where_clause, order_by_clause, limit_clause);
                final_sql
            } else if self.is_aggregate {
                let table = if self.table.starts_with('(') {
                    self.table.clone()
                } else {
                    format!("`{}.{}.{}`", self.project_id, self.dataset_id, self.table)
                };
                
                // Build WHERE clause from quals if they exist
                let where_clause = self.build_where_clause(quals);
                
                // Check if we have GROUP BY columns
                let group_by_clause = if let Some(group_by_str) = options.get(Self::GROUP_BY_COLUMNS_KEY) {
                    let group_by_positions: Vec<&str> = group_by_str.split(',').collect();
                    
                    // Convert positional references to actual column names from original order
                    if let Some(original_order_str) = options.get(Self::ORIGINAL_COLUMN_ORDER_KEY) {
                        let original_columns: Vec<&str> = original_order_str.split(',').collect();
                        let mut group_by_columns = Vec::new();
                        
                        for pos_str in group_by_positions {
                            if let Ok(pos) = pos_str.parse::<usize>() {
                                if pos > 0 && pos <= original_columns.len() {
                                    let orig_col = original_columns[pos - 1]; // Convert 1-based to 0-based
                                    
                                    // Use the ColumnSpecParser to parse this column specification
                                    let column_mapper = |col: &str| self.map_postgres_column_to_bigquery(col);
                                    if let Ok(expressions) = ColumnSpecParser::parse_column_specs(orig_col, column_mapper) {
                                        // Should only be one expression for a single column spec
                                        if let Some(expr) = expressions.first() {
                                            group_by_columns.push(expr.clone());
                                        }
                                    }
                                }
                            }
                        }
                        
                        if !group_by_columns.is_empty() {
                            format!(" GROUP BY {}", group_by_columns.join(", "))
                        } else {
                            String::new()
                        }
                    } else {
                        // Fallback: use positions directly
                        format!(" GROUP BY {}", group_by_positions.join(", "))
                    }
                } else {
                    String::new()
                };
                
                // Build aggregate SQL respecting PostgreSQL column order
                let aggregate_sql = match self.build_aggregate_sql_with_column_order(
                    &table, &where_clause, &group_by_clause, options
                ) {
                    Ok(sql) => sql,
                    Err(err) => {
                        return Err(err);
                    }
                };
                
                // Add ORDER BY clause if sorts exist or if we have the ORDER BY marker
                let order_by_clause = if !sorts.is_empty() {
                    self.build_order_by_clause(sorts)
                } else if options.get("__has_order_by").is_some() {
                    // Only add automatic ORDER BY if we have no explicit sorts 
                    // but the query has an ORDER BY clause that PostgreSQL can't push down.
                    // This should be rare - usually explicit ORDER BY should have corresponding sorts.
                    String::new()
                } else {
                    String::new()
                };
                
                // Add LIMIT clause if limit exists
                let limit_clause = self.build_limit_clause(limit);
                
                format!("{}{}{}", aggregate_sql, order_by_clause, limit_clause)
            } else {
                match self.deparse(quals, columns, sorts, limit) {
                    Ok(sql) => sql,
                    Err(err) => {
                        return Err(err);
                    }
                }
            };
            
            // Execute the SQL as generated without modifications
            pgrx::log!("BigQuery FDW - Executing SQL: {}", sql);
            
            let mut req = QueryRequest::new(sql.clone());
            req.location = Some(location.clone());
            req.timeout_ms = Some(timeout);
            
            // execute query on BigQuery
            let rt = get_shared_runtime()?;
            match rt.block_on(client.job().query(&self.project_id, req)) {
                Ok(resp) => {
                    if resp.job_complete == Some(false) {
                        report_error(
                            PgSqlErrorCode::ERRCODE_FDW_ERROR,
                            &format!("query timeout {}ms expired", timeout),
                        );
                    } else {
                        stats::inc_stats(
                            Self::FDW_NAME,
                            stats::Metric::RowsIn,
                            resp.total_rows
                                .as_ref()
                                .and_then(|v| v.parse::<i64>().ok())
                                .unwrap_or(0i64),
                        );
                        stats::inc_stats(
                            Self::FDW_NAME,
                            stats::Metric::RowsOut,
                            resp.total_rows
                                .as_ref()
                                .and_then(|v| v.parse::<i64>().ok())
                                .unwrap_or(0i64),
                        );
                        stats::inc_stats(
                            Self::FDW_NAME,
                            stats::Metric::BytesIn,
                            resp.total_bytes_processed
                                .as_ref()
                                .and_then(|v| v.parse::<i64>().ok())
                                .unwrap_or(0i64),
                        );
                        self.job_ref = resp.job_reference.clone();
                        self.page_token = resp.page_token.clone();
                        let rs = ResultSet::new_from_query_response(resp);
                        
                        
                        self.scan_result = Some(rs);
                    }
                }
                Err(err) => {
                    self.scan_result = None;
                    return Err(BigQueryFdwError::QueryExecutionError {
                        sql: sql.clone(),
                        message: format!("Query failed: {} (Project: {}, Dataset: {}, Table: {}, Location: {})", 
                                err, self.project_id, self.dataset_id, self.table, location),
                    });
                }
            }
        } else {
            return Err(BigQueryFdwError::AuthenticationError {
                message: "Authentication failed - no client available".to_string(),
            });
        }

        Ok(())
    }

    fn iter_scan(&mut self, row: &mut Row) -> Result<Option<()>, BigQueryFdwError> {
        if let Some(client) = &self.client {
            if let Some(ref mut rs) = self.scan_result {
                if Self::extract_row(&self.tgt_cols, row, rs, self.is_aggregate, self.is_distinct)? {
                    return Ok(Some(()));
                }

                // no more source data to read
                if self.page_token.is_none() {
                    return Ok(None);
                }

                // otherwise, dealing with pagination
                if let Some(job_ref) = &self.job_ref {
                    if let Some(job_id) = &job_ref.job_id {
                        let rt = get_shared_runtime()?;
                        match rt.block_on(client.job().get_query_results(
                            &self.project_id,
                            job_id,
                            GetQueryResultsParameters {
                                location: job_ref.location.clone(),
                                page_token: self.page_token.clone(),
                                ..Default::default()
                            },
                        )) {
                            Ok(resp) => {
                                // replace result set with data from the new page
                                self.job_ref = resp.job_reference.clone();
                                self.page_token = resp.page_token.clone();
                                *rs = ResultSet::new_from_get_query_results_response(resp);
                                if Self::extract_row(&self.tgt_cols, row, rs, self.is_aggregate, self.is_distinct)? {
                                    return Ok(Some(()));
                                }
                            }
                            Err(err) => {
                                self.scan_result = None;
                                return Err(BigQueryFdwError::QueryExecutionError {
                                    sql: "pagination query".to_string(),
                                    message: format!("Fetch query result failed: {}", err),
                                });
                            }
                        }
                    }
                }
            }
        }
        Ok(None)
    }

    fn end_scan(&mut self) -> Result<(), BigQueryFdwError> {
        self.scan_result.take();
        Ok(())
    }

    fn begin_modify(&mut self, options: &HashMap<String, String>) -> Result<(), BigQueryFdwError> {
        self.table = require_option("table", options)?.to_string();
        self.rowid_col = require_option("rowid_column", options)?.to_string();

        Ok(())
    }

    fn insert(&mut self, src: &Row) -> Result<(), BigQueryFdwError> {
        if let Some(ref mut client) = self.client {
            let mut insert_request = TableDataInsertAllRequest::new();
            let mut row_json = json!({});

            for (col_name, cell) in src.iter() {
                if let Some(cell) = cell {
                    match cell {
                        Cell::Bool(v) => row_json[col_name] = json!(v),
                        Cell::I8(v) => row_json[col_name] = json!(v),
                        Cell::I16(v) => row_json[col_name] = json!(v),
                        Cell::I32(v) => row_json[col_name] = json!(v),
                        Cell::I64(v) => row_json[col_name] = json!(v),
                        Cell::F32(v) => row_json[col_name] = json!(v),
                        Cell::F64(v) => row_json[col_name] = json!(v),
                        Cell::Numeric(v) => row_json[col_name] = json!(v),
                        Cell::String(v) => row_json[col_name] = json!(v),
                        Cell::Date(v) => row_json[col_name] = json!(v),
                        Cell::Timestamp(v) => row_json[col_name] = json!(v),
                        Cell::Timestamptz(v) => row_json[col_name] = json!(v),
                        Cell::Json(v) => row_json[col_name] = json!(v.0.to_string()),
                        _ => {
                            return Err(BigQueryFdwError::UnsupportedFieldType(
                                col_name.to_owned(),
                            ));
                        }
                    }
                }
            }

            insert_request.add_row(None, row_json)?;

            // execute insert job on BigQuery
            let rt = get_shared_runtime()?;
            let resp = rt.block_on(client.tabledata().insert_all(
                &self.project_id,
                &self.dataset_id,
                &self.table,
                insert_request,
            ))?;
            if let Some(errors) = resp.insert_errors {
                report_error(
                    PgSqlErrorCode::ERRCODE_FDW_ERROR,
                    &format!("insert failed: {:?}", errors),
                );
            }
        }

        Ok(())
    }

    fn update(&mut self, rowid: &Cell, new_row: &Row) -> Result<(), BigQueryFdwError> {
        if let Some(ref mut client) = self.client {
            let mut sets = Vec::new();
            for (col, cell) in new_row.iter() {
                if col == &self.rowid_col {
                    continue;
                }
                if let Some(cell) = cell {
                    match cell {
                        Cell::Json(v) => sets.push(format!("{} = parse_json('{}')", col, v.0)),
                        _ => sets.push(format!("{} = {}", col, cell)),
                    }
                } else {
                    sets.push(format!("{} = null", col));
                }
            }
            let sql = format!(
                "update `{}.{}.{}` set {} where {} = {}",
                self.project_id,
                self.dataset_id,
                self.table,
                sets.join(", "),
                self.rowid_col,
                rowid
            );

            let query_job = client.job().query(&self.project_id, QueryRequest::new(sql));

            // execute update on BigQuery
            let rt = get_shared_runtime()?;
            if let Err(err) = rt.block_on(query_job) {
                report_error(
                    PgSqlErrorCode::ERRCODE_FDW_ERROR,
                    &format!("update failed: {}", err),
                );
            }
        }
        Ok(())
    }

    fn delete(&mut self, rowid: &Cell) -> Result<(), BigQueryFdwError> {
        if let Some(ref mut client) = self.client {
            let sql = format!(
                "delete from `{}.{}.{}` where {} = {}",
                self.project_id, self.dataset_id, self.table, self.rowid_col, rowid
            );

            let query_job = client.job().query(&self.project_id, QueryRequest::new(sql));

            // execute delete on BigQuery
            let rt = get_shared_runtime()?;
            if let Err(err) = rt.block_on(query_job) {
                report_error(
                    PgSqlErrorCode::ERRCODE_FDW_ERROR,
                    &format!("update failed: {}", err),
                );
            }
        }
        Ok(())
    }
}


use crate::fdw::bigquery_fdw::{BigQueryFdwError, BigQueryFdwResult};
