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
use pgrx::prelude::{AnyNumeric, Date, PgSqlErrorCode, Timestamp};
use pgrx::{pg_sys, JsonB};
use serde_json::json;
use std::collections::HashMap;
use std::str::FromStr;

use crate::setup_rustls_default_crypto_provider;
use supabase_wrappers::prelude::*;
use gcp_bigquery_client::auth::create_file_token_authenticator;

#[wrappers_fdw(
    version = "0.1.6",
    author = "Supabase",
    website = "https://github.com/supabase/wrappers/tree/main/wrappers/src/fdw/bigquery_fdw",
    error_type = "BigQueryFdwError"
)]
pub(crate) struct BigQueryFdw {
    rt: Runtime,
    client: Option<Client>,
    project_id: String,
    dataset_id: String,
    table: String,
    rowid_col: String,
    tgt_cols: Vec<Column>,
    job_ref: Option<JobReference>,
    page_token: Option<String>,
    scan_result: Option<ResultSet>,
}

impl BigQueryFdw {
    const FDW_NAME: &'static str = "BigQueryFdw";

    fn deparse(
        &self,
        quals: &[Qual],
        columns: &[Column],
        sorts: &[Sort],
        limit: &Option<Limit>,
    ) -> String {
        let tgts = if columns.is_empty() {
            "*".to_string()
        } else {
            columns
                .iter()
                .map(|c| c.name.clone())
                .collect::<Vec<String>>()
                .join(", ")
        };
        let table = if self.table.starts_with('(') {
            self.table.clone()
        } else {
            format!("`{}.{}.{}`", self.project_id, self.dataset_id, self.table,)
        };

        let mut sql = if quals.is_empty() {
            format!("select {} from {}", tgts, table)
        } else {
            let cond = quals
                .iter()
                .map(|q| q.deparse())
                .collect::<Vec<String>>()
                .join(" and ");
            format!("select {} from {} where {}", tgts, table, cond)
        };

        // push down sorts
        if !sorts.is_empty() {
            let order_by = sorts
                .iter()
                .map(|sort| sort.deparse())
                .collect::<Vec<String>>()
                .join(", ");
            sql.push_str(&format!(" order by {}", order_by));
        }

        // push down limits
        // Note: Postgres will take limit and offset locally after reading rows
        // from remote, so we calculate the real limit and only use it without
        // pushing down offset.
        if let Some(limit) = limit {
            let real_limit = limit.offset + limit.count;
            sql.push_str(&format!(" limit {}", real_limit));
        }

        sql
    }

    // read one source row from result set and convert it to Postgres row
    fn extract_row(
        tgt_cols: &[Column],
        row: &mut Row,
        rs: &mut ResultSet,
    ) -> BigQueryFdwResult<bool> {
        if !rs.next_row() {
            return Ok(false);
        }

        // convert BigQuery field to Cell
        for tgt_col in tgt_cols {
            let cell = match tgt_col.type_oid {
                pg_sys::BOOLOID => rs.get_bool_by_name(&tgt_col.name)?.map(Cell::Bool),
                pg_sys::CHAROID => rs.get_i64_by_name(&tgt_col.name)?.map(|v| Cell::I8(v as _)),
                pg_sys::INT2OID => rs
                    .get_i64_by_name(&tgt_col.name)?
                    .map(|v| Cell::I16(v as _)),
                pg_sys::INT4OID => rs
                    .get_i64_by_name(&tgt_col.name)?
                    .map(|v| Cell::I32(v as _)),
                pg_sys::INT8OID => rs.get_i64_by_name(&tgt_col.name)?.map(Cell::I64),
                pg_sys::FLOAT4OID => rs
                    .get_f64_by_name(&tgt_col.name)?
                    .map(|v| Cell::F32(v as _)),
                pg_sys::FLOAT8OID => rs.get_f64_by_name(&tgt_col.name)?.map(Cell::F64),
                pg_sys::NUMERICOID => match rs.get_f64_by_name(&tgt_col.name)? {
                    Some(v) => Some(Cell::Numeric(AnyNumeric::try_from(v)?)),
                    None => None,
                },
                pg_sys::TEXTOID => rs.get_string_by_name(&tgt_col.name)?.map(Cell::String),
                pg_sys::DATEOID => match rs.get_string_by_name(&tgt_col.name)? {
                    Some(v) => Some(Cell::Date(Date::from_str(&v)?)),
                    None => None,
                },
                pg_sys::TIMESTAMPOID | pg_sys::TIMESTAMPTZOID => {
                    // try convert BigQuery source field FieldType::Timestamp first,
                    // then try convert from FieldType::Datetime
                    match rs.get_f64_by_name(&tgt_col.name) {
                        Ok(val) => val.map(|v| {
                            let ts = pgrx::prelude::to_timestamp(v);
                            Cell::Timestamp(ts.to_utc())
                        }),
                        Err(_) => match rs.get_string_by_name(&tgt_col.name)? {
                            Some(v) => Some(Cell::Timestamp(Timestamp::from_str(&v)?)),
                            None => None,
                        },
                    }
                }
                pg_sys::JSONBOID => rs
                    .get_json_value_by_name(&tgt_col.name)?
                    .map(|v| Cell::Json(JsonB(v))),
                _ => {
                    return Err(BigQueryFdwError::UnsupportedFieldType(tgt_col.name.clone()));
                }
            };
            row.push(&tgt_col.name, cell);
        }

        Ok(true)
    }
}

impl ForeignDataWrapper<BigQueryFdwError> for BigQueryFdw {
    fn new(server: ForeignServer) -> Result<Self, BigQueryFdwError> {
        setup_rustls_default_crypto_provider();

        let mut ret = BigQueryFdw {
            rt: create_async_runtime()?,
            client: None,
            project_id: require_option("project_id", &server.options)?.to_string(),
            dataset_id: require_option("dataset_id", &server.options)?.to_string(),
            table: "".to_string(),
            rowid_col: "".to_string(),
            tgt_cols: Vec::new(),
            job_ref: None,
            page_token: None,
            scan_result: None,
        };

        let api_endpoint = server
            .options
            .get("api_endpoint")
            .map(|t| t.to_owned())
            .unwrap_or_else(|| "https://bigquery.googleapis.com/bigquery/v2".to_string());

        ret.client = None;
        // Authentication using built-in file token authenticator
        if let Ok(token_file_path) = std::env::var("GCP_ACCESS_TOKEN_PATH") {
            match ret.rt.block_on(create_file_token_authenticator(&token_file_path)) {
                Ok(authenticator) => {
                    ret.client = match ret.rt.block_on(
                        ClientBuilder::new()
                            .with_v2_base_url(api_endpoint)
                            .build_from_authenticator(authenticator),
                    ) {
                        Ok(client) => {
                            Some(client)
                        }
                        Err(err) => {
                            report_error(
                                PgSqlErrorCode::ERRCODE_FDW_ERROR,
                                &format!("create client failed: {}", err),
                            );
                            None
                        }
                    };
                }
                Err(err) => {
                    report_error(
                        PgSqlErrorCode::ERRCODE_FDW_ERROR,
                        &format!("Failed to create authenticator: {}", err),
                    );
                }
            }
        } else {
            report_error(
                PgSqlErrorCode::ERRCODE_FDW_ERROR,
                &format!(" No GCP_ACCESS_TOKEN_PATH set, authentication require"),
            );
        };

        if !ret.client.is_some() {
            report_error(
                PgSqlErrorCode::ERRCODE_FDW_ERROR,
                "create client failed: authentication error",
            );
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
        Ok((0, 0))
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

        let location = options
            .get("location")
            .map(|t| t.to_owned())
            .unwrap_or_else(|| "US".to_string());
        
        pgrx::log!("BigQuery FDW - Using location: {}", location);
        pgrx::log!("BigQuery FDW - Project: {}, Dataset: {}, Table: {}", self.project_id, self.dataset_id, self.table);

        let mut timeout: i32 = 30_000;
        if let Some(timeout_str) = options.get("timeout") {
            match timeout_str.parse::<i32>() {
                Ok(t) => timeout = t,
                Err(_) => report_error(
                    PgSqlErrorCode::ERRCODE_FDW_ERROR,
                    &format!("invalid timeout value: {}", timeout_str),
                ),
            }
        }

        if let Some(client) = &self.client {
            pgrx::log!("BigQuery FDW - Client is available, starting query");
            let sql = self.deparse(quals, columns, sorts, limit);
            pgrx::log!("BigQuery FDW - Executing SQL: {}", sql);
            
            let mut req = QueryRequest::new(sql);
            req.location = Some(location.clone());
            req.timeout_ms = Some(timeout);
            
            pgrx::log!("BigQuery FDW - Query request - Location: {:?}, Timeout: {:?}ms", req.location, req.timeout_ms);

            pgrx::log!("BigQuery FDW - Starting query execution with timeout: {}ms", timeout);
            pgrx::log!("BigQuery FDW - About to call block_on for query execution");
            
            // execute query on BigQuery
            match self.rt.block_on(client.job().query(&self.project_id, req)) {
                Ok(resp) => {
                    pgrx::log!("BigQuery FDW - Query response received, job_complete: {:?}", resp.job_complete);
                    if resp.job_complete == Some(false) {
                        pgrx::log!("BigQuery FDW - Query timeout expired");
                        report_error(
                            PgSqlErrorCode::ERRCODE_FDW_ERROR,
                            &format!("query timeout {}ms expired", timeout),
                        );
                    } else {
                        pgrx::log!("BigQuery FDW - Query completed successfully");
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
                    pgrx::log!("BigQuery FDW - Query failed with error: {}", err);
                    
                    // Enhanced error logging for debugging
                    let err_str = format!("{}", err);
                    if err_str.contains("Not found") || err_str.contains("404") {
                        pgrx::log!("BigQuery FDW - Dataset/Table not found. Verify:");
                        pgrx::log!("BigQuery FDW - 1. Project ID: {}", self.project_id);
                        pgrx::log!("BigQuery FDW - 2. Dataset ID: {}", self.dataset_id);
                        pgrx::log!("BigQuery FDW - 3. Table name: {}", self.table);
                        pgrx::log!("BigQuery FDW - 4. Location: {}", location);
                        pgrx::log!("BigQuery FDW - 5. Service account has access to this dataset?");
                        pgrx::log!("BigQuery FDW - 6. Dataset exists in this location/region?");
                    }
                    
                    self.scan_result = None;
                    report_error(
                        PgSqlErrorCode::ERRCODE_FDW_ERROR,
                        &format!("query failed: {} (Project: {}, Dataset: {}, Table: {}, Location: {})", 
                                err, self.project_id, self.dataset_id, self.table, location),
                    );
                }
            }
        } else {
            pgrx::log!("BigQuery FDW - No client available, authentication may have failed");
            report_error(
                PgSqlErrorCode::ERRCODE_FDW_ERROR,
                &format!("Authentication failed"),
            );
        }

        Ok(())
    }

    fn iter_scan(&mut self, row: &mut Row) -> Result<Option<()>, BigQueryFdwError> {
        if let Some(client) = &self.client {
            if let Some(ref mut rs) = self.scan_result {
                if Self::extract_row(&self.tgt_cols, row, rs)? {
                    return Ok(Some(()));
                }

                // no more source data to read
                if self.page_token.is_none() {
                    return Ok(None);
                }

                // otherwise, dealing with pagination
                if let Some(job_ref) = &self.job_ref {
                    if let Some(job_id) = &job_ref.job_id {
                        match self.rt.block_on(client.job().get_query_results(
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
                                if Self::extract_row(&self.tgt_cols, row, rs)? {
                                    return Ok(Some(()));
                                }
                            }
                            Err(err) => {
                                self.scan_result = None;
                                report_error(
                                    PgSqlErrorCode::ERRCODE_FDW_ERROR,
                                    &format!("fetch query result failed: {}", err),
                                );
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
            let resp = self.rt.block_on(client.tabledata().insert_all(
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
            if let Err(err) = self.rt.block_on(query_job) {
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
            if let Err(err) = self.rt.block_on(query_job) {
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
