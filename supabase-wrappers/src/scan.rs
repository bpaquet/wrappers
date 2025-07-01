use pgrx::FromDatum;
use pgrx::{
    debug2,
    memcxt::PgMemoryContexts,
    pg_sys::{Datum, MemoryContext, MemoryContextData, Oid},
    prelude::*,
    IntoDatum, PgSqlErrorCode, AnyNumeric,
};
use std::collections::HashMap;
use std::marker::PhantomData;

use pgrx::pg_sys::panic::ErrorReport;
use std::os::raw::c_int;
use std::ptr;

use crate::instance;
use crate::interface::{Cell, Column, Limit, Qual, Row, Sort, Value};
use crate::limit::*;
use crate::memctx;
use crate::options::options_to_hashmap;
use crate::polyfill;
use crate::prelude::ForeignDataWrapper;
use crate::qual::*;
use crate::sort::*;
use crate::utils::{self, report_error, ReportableError, SerdeList};

// Constants for internal state communication markers
const AGGREGATE_MARKER_KEY: &str = "__aggregate_marker";
const AGGREGATE_FUNCTIONS_KEY: &str = "__aggregate_functions";
const AGGREGATE_COLUMNS_KEY: &str = "__aggregate_columns";
const AGGREGATE_FUNCTION_KEY: &str = "__aggregate_function";
const AGGREGATE_COLUMN_KEY: &str = "__aggregate_column";
const ORIGINAL_COLUMN_ORDER_KEY: &str = "__original_column_order";
const GROUP_BY_COLUMNS_KEY: &str = "__group_by_columns";
const DISTINCT_MARKER_KEY: &str = "__distinct_marker";
const DISTINCT_COLUMNS_KEY: &str = "__distinct_columns";

// Default type OIDs for fallback cases
const DEFAULT_FALLBACK_TYPE: pg_sys::Oid = pg_sys::INT8OID;
const DEFAULT_TEXT_TYPE: pg_sys::Oid = pg_sys::TEXTOID;

// Column name patterns and prefixes
const COLUMN_POSITION_PREFIX: &str = "col_";
const COLUMN_POSITION_PREFIX_LEN: usize = 4; // Length of "col_"
const UNRESOLVED_COLUMN_PREFIX: &str = "UNRESOLVED_COLUMN_";
const UNMAPPED_ORDER_BY_PREFIX: &str = "UNMAPPED_ORDER_BY_";
const UNKNOWN_COLUMN_NAME: &str = "unknown";

/// Determine the result type for complex expressions
/// 
/// # Safety
/// 
/// This function is unsafe because it dereferences raw pointers from PostgreSQL.
/// The caller must ensure that `expr` points to a valid Expr node and that the
/// memory remains valid for the duration of this function call.
unsafe fn determine_expression_type(expr: *mut pg_sys::Expr) -> pg_sys::Oid {
    // Validate input pointer
    if expr.is_null() {
        return DEFAULT_FALLBACK_TYPE;
    }
    
    // Additional safety check: ensure we can read the node type
    let node_tag = match std::ptr::read_volatile(&(*expr).type_ as *const pg_sys::NodeTag) {
        tag => tag as u32,
    };
    
    // Handle OpExpr (binary operations like *, +, -, etc.)
    if node_tag == pg_sys::NodeTag::T_OpExpr as u32 {
        return determine_opexpr_type(expr as *mut pg_sys::OpExpr);
    }
    
    // Handle direct Aggref
    if node_tag == pg_sys::NodeTag::T_Aggref as u32 {
        let aggref = expr as *mut pg_sys::Aggref;
        if !aggref.is_null() {
            return (*aggref).aggtype;
        }
    }
    
    // Default fallback
    DEFAULT_FALLBACK_TYPE
}

/// Recursively determine type for OpExpr (binary operations)
/// 
/// # Safety
/// 
/// This function is unsafe because it dereferences raw pointers from PostgreSQL.
/// The caller must ensure that `op_expr` points to a valid OpExpr node.
unsafe fn determine_opexpr_type(op_expr: *mut pg_sys::OpExpr) -> pg_sys::Oid {
    // Validate input pointers
    if op_expr.is_null() {
        return DEFAULT_FALLBACK_TYPE;
    }
    
    // Use volatile read to safely access the args field
    let args = std::ptr::read_volatile(&(*op_expr).args as *const *mut pg_sys::List);
    if args.is_null() {
        return DEFAULT_FALLBACK_TYPE;
    }
    
    let list_length = pg_sys::list_length(args);
    let mut has_numeric = false;
    let mut has_bigint = false;
    
    // Recursively check all arguments to determine result type
    for i in 0..list_length {
        let arg_ptr = pg_sys::list_nth(args, i as i32);
        if !arg_ptr.is_null() {
            let arg_expr = arg_ptr as *mut pg_sys::Expr;
            if !arg_expr.is_null() {
                let arg_type = determine_expression_type(arg_expr);
                if arg_type == pg_sys::NUMERICOID {
                    has_numeric = true;
                } else if arg_type == pg_sys::INT8OID || arg_type == pg_sys::INT4OID || arg_type == pg_sys::INT2OID {
                    has_bigint = true;
                }
            }
        }
    }
    
    // Type promotion rules: 
    // - If any operand is numeric (like avg), result is numeric
    // - For operations between integers (count, sum, min, max), result stays integer
    if has_numeric {
        pg_sys::NUMERICOID
    } else if has_bigint {
        pg_sys::INT8OID
    } else {
        DEFAULT_FALLBACK_TYPE
    }
}

// Fdw private state for scan
struct FdwState<E: Into<ErrorReport>, W: ForeignDataWrapper<E>> {
    // foreign data wrapper instance
    instance: W,

    // query conditions
    quals: Vec<Qual>,

    // query target column list
    tgts: Vec<Column>,

    // sort list
    sorts: Vec<Sort>,

    // limit
    limit: Option<Limit>,

    // foreign table options
    opts: HashMap<String, String>,

    // temporary memory context per foreign table, created under Wrappers root
    // memory context
    tmp_ctx: MemoryContext,

    // query result list
    values: Vec<Datum>,
    nulls: Vec<bool>,
    row: Row,
    _phantom: PhantomData<E>,
}

impl<E: Into<ErrorReport>, W: ForeignDataWrapper<E>> FdwState<E, W> {
    unsafe fn new(foreigntableid: Oid, tmp_ctx: MemoryContext) -> Self {
        Self {
            instance: instance::create_fdw_instance_from_table_id(foreigntableid),
            quals: Vec::new(),
            tgts: Vec::new(),
            sorts: Vec::new(),
            limit: None,
            opts: HashMap::new(),
            tmp_ctx,
            values: Vec::new(),
            nulls: Vec::new(),
            row: Row::new(),
            _phantom: PhantomData,
        }
    }

    #[inline]
    fn get_rel_size(&mut self) -> Result<(i64, i32), E> {
        self.instance.get_rel_size(
            &self.quals,
            &self.tgts,
            &self.sorts,
            &self.limit,
            &self.opts,
        )
    }

    #[inline]
    fn begin_scan(&mut self) -> Result<(), E> {
        self.instance.begin_scan(
            &self.quals,
            &self.tgts,
            &self.sorts,
            &self.limit,
            &self.opts,
        )
    }

    #[inline]
    fn iter_scan(&mut self) -> Result<Option<()>, E> {
        self.instance.iter_scan(&mut self.row)
    }

    #[inline]
    fn re_scan(&mut self) -> Result<(), E> {
        self.instance.re_scan()
    }

    #[inline]
    fn end_scan(&mut self) -> Result<(), E> {
        self.instance.end_scan()
    }
}

impl<E: Into<ErrorReport>, W: ForeignDataWrapper<E>> utils::SerdeList for FdwState<E, W> {}

#[pg_guard]
pub(super) extern "C-unwind" fn get_foreign_rel_size<
    E: Into<ErrorReport>,
    W: ForeignDataWrapper<E>,
>(
    root: *mut pg_sys::PlannerInfo,
    baserel: *mut pg_sys::RelOptInfo,
    foreigntableid: pg_sys::Oid,
) {
    debug2!("---> get_foreign_rel_size");
    unsafe {
        // create memory context for scan
        let ctx_name = format!("Wrappers_scan_{}", foreigntableid.to_u32());
        let ctx = memctx::create_wrappers_memctx(&ctx_name);

        // create scan state
        let mut state = FdwState::<E, W>::new(foreigntableid, ctx);

        // Use memory context guard for safer context switching
        memctx::MemoryContextGuard::with_context(state.tmp_ctx, || {
            // extract qual list
            state.quals = extract_quals(root, baserel, foreigntableid);

            // extract target column list from target and restriction expression
            state.tgts = utils::extract_target_columns(root, baserel);

            // extract sort list
            state.sorts = extract_sorts(root, baserel, foreigntableid);

            // extract limit
            state.limit = extract_limit(root, baserel, foreigntableid);

            // get foreign table options
            let ftable = pg_sys::GetForeignTable(foreigntableid);
            state.opts = options_to_hashmap((*ftable).options).report_unwrap();
        });

        // get estimate row count and mean row width
        let (rows, width) = state.get_rel_size().report_unwrap();
        (*baserel).rows = rows as f64;
        (*(*baserel).reltarget).width = width;

        // save the state for following callbacks
        (*baserel).fdw_private = Box::leak(Box::new(state)) as *mut FdwState<E, W> as _;
    }
}

#[pg_guard]
pub(super) extern "C-unwind" fn get_foreign_paths<
    E: Into<ErrorReport>,
    W: ForeignDataWrapper<E>,
>(
    root: *mut pg_sys::PlannerInfo,
    baserel: *mut pg_sys::RelOptInfo,
    _foreigntableid: pg_sys::Oid,
) {
    debug2!("---> get_foreign_paths");
    unsafe {
        let state = PgBox::<FdwState<E, W>>::from_pg((*baserel).fdw_private as _);

        // get startup cost from foreign table options
        let startup_cost = state
            .opts
            .get("startup_cost")
            .map(|c| match c.parse::<f64>() {
                Ok(v) => v,
                Err(_) => {
                    pgrx::error!("invalid option startup_cost: {}", c);
                }
            })
            .unwrap_or(0.0);
        let total_cost = startup_cost + (*baserel).rows;

        // create a ForeignPath node and add it as the only possible path
        let path = pg_sys::create_foreignscan_path(
            root,
            baserel,
            ptr::null_mut(), // default pathtarget
            (*baserel).rows,
            startup_cost,
            total_cost,
            ptr::null_mut(), // no pathkeys
            ptr::null_mut(), // no outer rel either
            ptr::null_mut(), // no extra plan
            #[cfg(feature = "pg17")]
            ptr::null_mut(), // no restrict info
            ptr::null_mut(), // no fdw_private data
        );
        pg_sys::add_path(baserel, &mut ((*path).path));
    }
}

#[pg_guard]
pub(super) extern "C-unwind" fn get_foreign_plan<E: Into<ErrorReport>, W: ForeignDataWrapper<E>>(
    _root: *mut pg_sys::PlannerInfo,
    baserel: *mut pg_sys::RelOptInfo,
    _foreigntableid: pg_sys::Oid,
    best_path: *mut pg_sys::ForeignPath,
    tlist: *mut pg_sys::List,
    scan_clauses: *mut pg_sys::List,
    outer_plan: *mut pg_sys::Plan,
) -> *mut pg_sys::ForeignScan {
    debug2!("---> get_foreign_plan");
    unsafe {
        // Check if this is a foreign upper path (from GetForeignUpperPaths)
        if !best_path.is_null() && !(*best_path).fdw_private.is_null() {
            // This is a foreign upper path for aggregate pushdown
            
            // First, get the foreign table ID before processing the target list
            let foreigntableid = {
                // Use pgrx to execute a safe query to find foreign tables
                let query_result = pgrx::Spi::connect(|client| {
                    let result = client.select("SELECT ftrelid FROM pg_foreign_table LIMIT 1", None, &[]);
                    match result {
                        Ok(table) => {
                            for row in table {
                                if let Ok(Some(oid_val)) = row.get::<pg_sys::Oid>(1) {
                                    return Some(u32::from(oid_val));
                                }
                            }
                            None
                        }
                        Err(_e) => {
                            None
                        }
                    }
                });
                
                match query_result {
                    Some(oid) => oid,
                    None => (*baserel).relid,
                }
            };
            
            
            // Check if this is a distinct operation before processing target list
            let fdw_private_list = (*best_path).fdw_private;
            let is_distinct_check = if !fdw_private_list.is_null() && pg_sys::list_length(fdw_private_list) >= 2 {
                let second_item = pg_sys::list_nth(fdw_private_list, 1);
                let marker_node = second_item as *mut pg_sys::Const;
                if !marker_node.is_null() && (*marker_node).consttype == pg_sys::INT4OID {
                    let marker_val = i32::from_datum((*marker_node).constvalue, false).unwrap_or(0);
                    marker_val == 2
                } else {
                    false
                }
            } else {
                false
            };
            
            // Clean implementation: Replace Aggref nodes with Var nodes in sequential order
            let modified_tlist = if !tlist.is_null() {
                // For DISTINCT operations, keep original target list
                if is_distinct_check {
                    tlist 
                } else {
                    let list_length = pg_sys::list_length(tlist);
                    let mut new_tlist = std::ptr::null_mut();
                    let mut column_counter = 1i16; // Sequential column numbering
                    
                    
                    // Process each target entry in order
                    for i in 0..list_length {
                        let target_entry_ptr = pg_sys::list_nth(tlist, i as i32);
                        let target_entry = target_entry_ptr as *mut pg_sys::TargetEntry;
                        
                        if !target_entry.is_null() && !(*target_entry).resjunk {
                            let expr = (*target_entry).expr;
                            let node_tag = if !expr.is_null() { (*expr).type_ as u32 } else { 0 };
                            
                            let (new_expr, _result_type) = if node_tag == pg_sys::NodeTag::T_Aggref as u32 {
                                // Replace Aggref with Var pointing to our column
                                let aggref = expr as *mut pg_sys::Aggref;
                                let aggtype = (*aggref).aggtype;
                                
                                
                                let var_expr = pg_sys::makeVar(
                                    1,                    // varno: relation 1
                                    column_counter,       // varattno: sequential column
                                    aggtype,              // vartype: aggregate result type
                                    -1,                   // vartypmod
                                    pg_sys::InvalidOid,   // varcollid
                                    0                     // varlevelsup
                                ) as *mut pg_sys::Expr;
                                
                                (var_expr, aggtype)
                            } else {
                                // For non-aggregate expressions (like GROUP BY columns), 
                                // also convert to Var if needed, or keep as-is
                                let expr_type = if node_tag == pg_sys::NodeTag::T_Var as u32 {
                                    let var = expr as *mut pg_sys::Var;
                                    (*var).vartype
                                } else {
                                    // For other expression types, try to determine type from expression
                                    determine_expression_type(expr)
                                };
                                
                                
                                let var_expr = pg_sys::makeVar(
                                    1,                    // varno: relation 1
                                    column_counter,       // varattno: sequential column
                                    expr_type,            // vartype
                                    -1,                   // vartypmod
                                    pg_sys::InvalidOid,   // varcollid
                                    0                     // varlevelsup
                                ) as *mut pg_sys::Expr;
                                
                                (var_expr, expr_type)
                            };
                            
                            // Create new TargetEntry with the Var expression
                            let new_target_entry = pg_sys::makeTargetEntry(
                                new_expr,
                                column_counter,           // resno: sequential result number
                                (*target_entry).resname, // Keep original name
                                (*target_entry).resjunk,
                            );
                            
                            new_tlist = pg_sys::lappend(new_tlist, new_target_entry as *mut std::ffi::c_void);
                            column_counter += 1;
                        }
                    }
                    
                    new_tlist
                }
            } else {
                tlist
            };
            
            let scan_clauses = pg_sys::extract_actual_clauses(scan_clauses, false);
            
            // For aggregate pushdown, we need to get the real foreign table ID
            // The value in fdw_private is just a marker, the real foreign table ID should come from baserel
            // when it was set up during get_foreign_rel_size
            
            let fdw_private_list = (*best_path).fdw_private;
            
            // Check if this is a distinct operation
            // For aggregate, the second item is the quals list
            // For distinct, the second item is an INT4 marker
            let is_distinct = if pg_sys::list_length(fdw_private_list) >= 2 {
                let second_item = pg_sys::list_nth(fdw_private_list, 1);
                if !second_item.is_null() {
                    // Check if it's a node first
                    let node = second_item as *mut pg_sys::Node;
                    if !node.is_null() {
                        let node_type = (*node).type_ as u32;
                        if node_type == pg_sys::NodeTag::T_Const as u32 {
                            // It's a const node, check if it's our distinct marker
                            let marker_node = second_item as *mut pg_sys::Const;
                            if (*marker_node).consttype == pg_sys::INT4OID {
                                let marker_val = i32::from_datum((*marker_node).constvalue, false).unwrap_or(0);
                                marker_val == 2
                            } else {
                                false
                            }
                        } else {
                            // Not a const node, so not a distinct operation
                            false
                        }
                    } else {
                        false
                    }
                } else {
                    false
                }
            } else {
                false
            };
            
            // Foreign table ID already determined above
            
            // Try to verify this is a valid foreign table before proceeding
            // Use a safer approach to check if this is a foreign table
            let ftable = pg_sys::GetForeignTable(foreigntableid.into());
            if !ftable.is_null() {
                
                // For upper relation pushdown, store both the foreign table ID and the original target list
                let foreigntable_const = pg_sys::makeConst(
                    pg_sys::INT4OID,
                    -1,
                    pg_sys::InvalidOid,
                    4,
                    pg_sys::Datum::from(foreigntableid),
                    false,
                    true,
                );
                
                // Store operation metadata for proper FDW communication
                let mut fdw_private = pg_sys::lappend(ptr::null_mut(), foreigntable_const as *mut std::ffi::c_void);
                
                // Add a marker indicating the operation type
                if is_distinct {
                    // For distinct, use the same INT4 marker value
                    let distinct_marker = pg_sys::makeConst(
                        pg_sys::INT4OID,
                        -1,
                        pg_sys::InvalidOid,
                        std::mem::size_of::<i32>() as i32,
                        match 2i32.into_datum() {
                            Some(datum) => datum,
                            None => {
                                pgrx::error!("Failed to convert distinct marker to datum");
                            }
                        },
                        false,
                        true,
                    );
                    fdw_private = pg_sys::lappend(fdw_private, distinct_marker as *mut std::ffi::c_void);
                } else {
                    // For aggregate, use the text marker
                    let aggregate_marker = pg_sys::makeConst(
                        pg_sys::TEXTOID,
                        -1,
                        pg_sys::InvalidOid,
                        -1,
                        match "AGGREGATE_PUSHDOWN".into_datum() {
                            Some(datum) => datum,
                            None => {
                                pgrx::error!("Failed to convert aggregate marker to datum");
                            }
                        },
                        false,
                        false,
                    );
                    fdw_private = pg_sys::lappend(fdw_private, aggregate_marker as *mut std::ffi::c_void);
                }
                
                // Store the original target list for aggregate extraction during execution
                fdw_private = pg_sys::lappend(fdw_private, tlist as *mut std::ffi::c_void);
                
                // Check if upper path planning provided quals through fdw_private
                let input_fdw_private = (*best_path).fdw_private;
                if !input_fdw_private.is_null() && pg_sys::list_length(input_fdw_private) > 1 {
                    let second_item = pg_sys::list_nth(input_fdw_private, 1);
                    // If second item is not a string constant, it might be quals
                    if !second_item.is_null() {
                        let potential_quals = second_item as *mut pg_sys::List;
                        // Add quals to fdw_private for later extraction
                        fdw_private = pg_sys::lappend(fdw_private, potential_quals as *mut std::ffi::c_void);
                    }
                }
                
                // Extract ORDER BY information from pathkeys if present
                let pathkeys = (*best_path).path.pathkeys;
                if !pathkeys.is_null() && pg_sys::list_length(pathkeys) > 0 {
                    // Add ORDER BY markers to fdw_private
                    // We'll store them as string constants that can be parsed later
                    for i in 0..pg_sys::list_length(pathkeys) {
                        let pathkey_ptr = pg_sys::list_nth(pathkeys, i);
                        if !pathkey_ptr.is_null() {
                            let pathkey = pathkey_ptr as *mut pg_sys::PathKey;
                            if !pathkey.is_null() {
                                // Extract sort direction from PathKey
                                let strategy = (*pathkey).pk_strategy;
                                let reversed = strategy as u32 == pg_sys::BTGreaterStrategyNumber;
                                
                                // Extract column information from PathKey
                                // PathKey->pk_eclass->ec_members contains the column info
                                let mut column_name = String::new();
                                
                                let eclass = (*pathkey).pk_eclass;
                                if !eclass.is_null() {
                                    let members = (*eclass).ec_members;
                                    if !members.is_null() && pg_sys::list_length(members) > 0 {
                                        // Get the first member to extract column info
                                        let member_ptr = pg_sys::list_nth(members, 0);
                                        if !member_ptr.is_null() {
                                            let member = member_ptr as *mut pg_sys::EquivalenceMember;
                                            if !member.is_null() {
                                                let expr = (*member).em_expr;
                                                if !expr.is_null() {
                                                    let node_tag = (*expr).type_ as u32;
                                                    pgrx::log!("BigQuery FDW: ORDER BY processing expression node type: {}", node_tag);
                                                    
                                                    if node_tag == pg_sys::NodeTag::T_Var as u32 {
                                                        let var = expr as *mut pg_sys::Var;
                                                        let attno = (*var).varattno;
                                                        let varno = (*var).varno;
                                                        if attno > 0 {
                                                            pgrx::log!("BigQuery FDW: ORDER BY resolving attno {} varno {} against target list", attno, varno);
                                                            
                                                            // Resolve the column reference against the target list
                                                            // Find the target entry that matches this Var
                                                            let tlist_len = pg_sys::list_length(tlist);
                                                            let mut found_column = false;
                                                            
                                                            for i in 0..tlist_len {
                                                                let tlist_item = pg_sys::list_nth(tlist, i);
                                                                if !tlist_item.is_null() {
                                                                    let target_entry = tlist_item as *mut pg_sys::TargetEntry;
                                                                    if !target_entry.is_null() {
                                                                        let expr = (*target_entry).expr;
                                                                        if !expr.is_null() {
                                                                            let expr_node_tag = (*expr).type_ as u32;
                                                                            if expr_node_tag == pg_sys::NodeTag::T_Var as u32 {
                                                                                let expr_var = expr as *mut pg_sys::Var;
                                                                                // Check if this target entry's Var matches our ORDER BY Var
                                                                                if (*expr_var).varattno == attno && (*expr_var).varno == varno {
                                                                                    // Found matching target entry
                                                                                    // Use the target entry's resname if available, otherwise use position
                                                                                    if !(*target_entry).resname.is_null() {
                                                                                        let resname_cstr = std::ffi::CStr::from_ptr((*target_entry).resname);
                                                                                        if let Ok(resname_str) = resname_cstr.to_str() {
                                                                                            column_name = resname_str.to_string();
                                                                                            found_column = true;
                                                                                            pgrx::log!("BigQuery FDW: ORDER BY resolved attno {} to target column '{}' (using resname)", attno, column_name);
                                                                                            break;
                                                                                        }
                                                                                    }
                                                                                    // If no resname, use 1-based position in SELECT list
                                                                                    column_name = format!("{}", i + 1);
                                                                                    found_column = true;
                                                                                    pgrx::log!("BigQuery FDW: ORDER BY resolved attno {} to target position {} (no resname)", attno, i + 1);
                                                                                    break;
                                                                                }
                                                                            }
                                                                        }
                                                                    }
                                                                }
                                                            }
                                                            
                                                            if !found_column {
                                                                pgrx::warning!("BigQuery FDW: Could not resolve ORDER BY attno {} varno {} in target list", attno, varno);
                                                                column_name = format!("UNRESOLVED_ATTNO_{}", attno);
                                                            }
                                                        }
                                                    } else {
                                                        // Handle non-Var expressions (e.g., aggregate functions)
                                                        pgrx::log!("BigQuery FDW: ORDER BY expression is not a Var node, node type: {}", node_tag);
                                                        
                                                        // For aggregate expressions, we need to match the expression against the target list
                                                        // to find which SELECT list position it corresponds to
                                                        let tlist_len = pg_sys::list_length(tlist);
                                                        let mut found_target = false;
                                                        
                                                        for i in 0..tlist_len {
                                                            let tlist_item = pg_sys::list_nth(tlist, i);
                                                            if !tlist_item.is_null() {
                                                                let target_entry = tlist_item as *mut pg_sys::TargetEntry;
                                                                if !target_entry.is_null() {
                                                                    let target_expr = (*target_entry).expr;
                                                                    if !target_expr.is_null() {
                                                                        let target_node_tag = (*target_expr).type_ as u32;
                                                                        
                                                                        // Check if this target entry has the same expression type
                                                                        // For aggregate functions, we match on node type and potentially other attributes
                                                                        if target_node_tag == node_tag {
                                                                            // Found a matching expression type in the target list
                                                                            // Try to use resname if available, otherwise use position
                                                                            if !(*target_entry).resname.is_null() {
                                                                                let resname_cstr = std::ffi::CStr::from_ptr((*target_entry).resname);
                                                                                if let Ok(resname_str) = resname_cstr.to_str() {
                                                                                    column_name = resname_str.to_string();
                                                                                    found_target = true;
                                                                                    pgrx::log!("BigQuery FDW: ORDER BY resolved aggregate expression (node type {}) to target column '{}' (using resname)", node_tag, column_name);
                                                                                    break;
                                                                                }
                                                                            }
                                                                            // Fallback to positional reference
                                                                            column_name = format!("{}", i + 1);
                                                                            found_target = true;
                                                                            pgrx::log!("BigQuery FDW: ORDER BY resolved aggregate expression (node type {}) to target position {} (no resname)", node_tag, i + 1);
                                                                            break;
                                                                        }
                                                                    }
                                                                }
                                                            }
                                                        }
                                                        
                                                        if !found_target {
                                                            pgrx::warning!("BigQuery FDW: Could not resolve ORDER BY expression (node type {}) in target list", node_tag);
                                                            column_name = format!("UNRESOLVED_EXPR_TYPE_{}", node_tag);
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                                
                                // Final fallback for empty column names  
                                if column_name.is_empty() {
                                    pgrx::warning!("BigQuery FDW: ORDER BY could not determine column name, using fallback");
                                    column_name = "UNRESOLVED_ORDER_BY".to_string();
                                }
                                
                                // Create ORDER BY marker with column and direction info
                                let order_marker = if reversed {
                                    format!("ORDER_BY_DESC:{}", column_name)
                                } else {
                                    format!("ORDER_BY_ASC:{}", column_name)
                                };
                                let order_cstring = std::ffi::CString::new(order_marker).unwrap();
                                let pg_string = pg_sys::pstrdup(order_cstring.as_ptr());
                                let order_str = pg_sys::makeString(pg_string);
                                fdw_private = pg_sys::lappend(fdw_private, order_str as *mut std::ffi::c_void);
                            }
                        }
                    }
                }
                
                // Extract and process scan clauses for WHERE clause pushdown
                let processed_scan_clauses = pg_sys::extract_actual_clauses(scan_clauses, false);
                
                // For upper relations (aggregates), use the foreign table relid to match Var nodes
                return pg_sys::make_foreignscan(
                    modified_tlist, // Use the modified target list with Var nodes
                    processed_scan_clauses,  // Include WHERE clauses for pushdown
                    1, // scan_relid: use 1 to match varno in Var nodes
                    ptr::null_mut(), // fs_server
                    fdw_private as _, // fdw_private: our marker data
                    ptr::null_mut(), // fdw_exprs: no expressions to evaluate
                    ptr::null_mut(), // fdw_ps_tlist: no private target list
                    outer_plan,
                );
            }
        }
        
        // Regular foreign scan path handling
        let state = PgBox::<FdwState<E, W>>::from_pg((*baserel).fdw_private as _);

        // make foreign scan plan
        let scan_clauses = pg_sys::extract_actual_clauses(scan_clauses, false);

        // 'serialize' state to list, basically what we're doing here is to store
        // the state pointer as an integer constant in the list, so it can be
        // `deserialized` when executing the plan later.
        // Note that the state itself is not serialized to any memory contexts,
        // it just sits in Rust managed Box'ed memory and will be dropped when
        // end_foreign_scan() is called.
        let fdw_private =
            PgMemoryContexts::For(state.tmp_ctx).switch_to(|_| FdwState::serialize_to_list(state));

        pg_sys::make_foreignscan(
            tlist,
            scan_clauses,
            (*baserel).relid,
            ptr::null_mut(),
            fdw_private as _,
            ptr::null_mut(),
            ptr::null_mut(),
            outer_plan,
        )
    }
}

#[pg_guard]
pub(super) extern "C-unwind" fn explain_foreign_scan<
    E: Into<ErrorReport>,
    W: ForeignDataWrapper<E>,
>(
    node: *mut pg_sys::ForeignScanState,
    es: *mut pg_sys::ExplainState,
) {
    debug2!("---> explain_foreign_scan");
    unsafe {
        let fdw_state = (*node).fdw_state as *mut FdwState<E, W>;
        if fdw_state.is_null() {
            return;
        }

        let state = PgBox::<FdwState<E, W>>::from_pg(fdw_state);

        let ctx = PgMemoryContexts::For(state.tmp_ctx);

        let label = ctx.pstrdup("Wrappers");

        let value = ctx.pstrdup(&format!("quals = {:?}", state.quals));
        pg_sys::ExplainPropertyText(label, value, es);

        let value = ctx.pstrdup(&format!("tgts = {:?}", state.tgts));
        pg_sys::ExplainPropertyText(label, value, es);

        let value = ctx.pstrdup(&format!("sorts = {:?}", state.sorts));
        pg_sys::ExplainPropertyText(label, value, es);

        let value = ctx.pstrdup(&format!("limit = {:?}", state.limit));
        pg_sys::ExplainPropertyText(label, value, es);
    }
}

// extract qual conditions from scan clauses for aggregate queries
unsafe fn extract_conditions(scan_clauses: *mut pg_sys::Node, foreign_table_id: pg_sys::Oid) -> Vec<Qual> {
    let mut quals = Vec::new();
    
    if scan_clauses.is_null() {
        return quals;
    }
    
    // Use the same qual extraction logic as the regular foreign scan state initialization
    // This should work for WHERE clauses in aggregate queries
    
    // We need the tuple descriptor of the foreign table to properly extract quals
    let ftable = pg_sys::GetForeignTable(foreign_table_id);
    if !ftable.is_null() {
        let rel = pg_sys::relation_open((*ftable).relid, pg_sys::AccessShareLock as i32);
        let tupdesc = (*rel).rd_att;
        
        // Convert List to Vec<pg_sys::RestrictInfo>
        if (*scan_clauses).type_ as u32 == pg_sys::NodeTag::T_List as u32 {
            let qual_list = scan_clauses as *mut pg_sys::List;
            let list_length = pg_sys::list_length(qual_list);
            
            for i in 0..list_length {
                let node_ptr = pg_sys::list_nth(qual_list, i as i32);
                let node = node_ptr as *mut pg_sys::Node;
                
                if !node.is_null() {
                    // Try to create a Qual from this restriction
                    if let Some(qual) = create_qual_from_node(node, tupdesc) {
                        quals.push(qual);
                    }
                }
            }
        } else {
            // Single expression node
            if let Some(qual) = create_qual_from_node(scan_clauses, tupdesc) {
                quals.push(qual);
            }
        }
        
        pg_sys::relation_close(rel, pg_sys::AccessShareLock as i32);
    }
    
    quals
}

// Helper function to create a Qual from a PostgreSQL Node
unsafe fn create_qual_from_node(node: *mut pg_sys::Node, tupdesc: pg_sys::TupleDesc) -> Option<Qual> {
    if node.is_null() {
        return None;
    }
    
    let node_tag = (*node).type_ as u32;
    
    // Handle OpExpr nodes (like "id < 0")
    if node_tag == pg_sys::NodeTag::T_OpExpr as u32 {
        let opexpr = node as *mut pg_sys::OpExpr;
        let args = (*opexpr).args;
        
        if !args.is_null() && pg_sys::list_length(args) == 2 {
            let left_arg = pg_sys::list_nth(args, 0) as *mut pg_sys::Node;
            let right_arg = pg_sys::list_nth(args, 1) as *mut pg_sys::Node;
            
            // Check if left side is a Var (column reference)
            if !left_arg.is_null() && (*left_arg).type_ as u32 == pg_sys::NodeTag::T_Var as u32 {
                let var_node = left_arg as *mut pg_sys::Var;
                let varattno = (*var_node).varattno;
                
                // Get column name from tuple descriptor
                if varattno > 0 && i32::from(varattno) <= (*tupdesc).natts {
                    let attr = (*tupdesc).attrs.as_slice((*tupdesc).natts as usize)[(varattno - 1) as usize];
                    let col_name = std::ffi::CStr::from_ptr(attr.attname.data.as_ptr()).to_string_lossy().to_string();
                    
                    // Get operator name
                    let opno = (*opexpr).opno;
                    let op_name = pg_sys::get_opname(opno);
                    let operator = if !op_name.is_null() {
                        std::ffi::CStr::from_ptr(op_name).to_string_lossy().to_string()
                    } else {
                        "unknown".to_string()
                    };
                    
                    // Extract value from right side (Const node)
                    if !right_arg.is_null() && (*right_arg).type_ as u32 == pg_sys::NodeTag::T_Const as u32 {
                        let const_node = right_arg as *mut pg_sys::Const;
                        
                        // For now, handle basic integer constants
                        let value = if (*const_node).constisnull {
                            // For null values, we'll use a placeholder
                            return None; // Skip null quals for now
                        } else {
                            match (*const_node).consttype {
                                pg_sys::INT4OID => {
                                    let int_val = i32::from_datum((*const_node).constvalue, false).unwrap_or(0);
                                    Value::Cell(Cell::I32(int_val))
                                },
                                pg_sys::INT8OID => {
                                    let int_val = i64::from_datum((*const_node).constvalue, false).unwrap_or(0);
                                    Value::Cell(Cell::I64(int_val))
                                },
                                _ => {
                                    // For unsupported types, skip for now
                                    return None;
                                }
                            }
                        };
                        
                        return Some(Qual {
                            field: col_name,
                            operator,
                            value,
                            use_or: false,
                            param: None,
                        });
                    }
                }
            }
        }
    }
    
    None
}

// Check if an expression contains an Aggref node (recursively)
unsafe fn contains_aggref(expr: *mut pg_sys::Expr) -> bool {
    if expr.is_null() {
        return false;
    }
    
    let node_tag = (*expr).type_ as u32;
    
    if node_tag == pg_sys::NodeTag::T_Aggref as u32 {
        return true;
    }
    
    // For OpExpr, check the arguments
    if node_tag == pg_sys::NodeTag::T_OpExpr as u32 {
        let opexpr = expr as *mut pg_sys::OpExpr;
        let args = (*opexpr).args;
        
        if !args.is_null() {
            let list_length = pg_sys::list_length(args);
            for i in 0..list_length {
                let arg = pg_sys::list_nth(args, i as i32) as *mut pg_sys::Expr;
                if contains_aggref(arg) {
                    return true;
                }
            }
        }
    }
    
    // Handle FuncExpr (function calls that might contain aggregates)
    if node_tag == pg_sys::NodeTag::T_FuncExpr as u32 {
        let funcexpr = expr as *mut pg_sys::FuncExpr;
        let args = (*funcexpr).args;
        
        if !args.is_null() {
            let list_length = pg_sys::list_length(args);
            for i in 0..list_length {
                let arg = pg_sys::list_nth(args, i as i32) as *mut pg_sys::Expr;
                if contains_aggref(arg) {
                    return true;
                }
            }
        }
    }
    
    // Handle CaseExpr (CASE statements that might contain aggregates)
    if node_tag == pg_sys::NodeTag::T_CaseExpr as u32 {
        let caseexpr = expr as *mut pg_sys::CaseExpr;
        
        // Check the argument (test expression)
        if !(*caseexpr).arg.is_null() && contains_aggref((*caseexpr).arg) {
            return true;
        }
        
        // Check the default result
        if !(*caseexpr).defresult.is_null() && contains_aggref((*caseexpr).defresult) {
            return true;
        }
        
        // Check the WHEN clauses
        let args = (*caseexpr).args;
        if !args.is_null() {
            let list_length = pg_sys::list_length(args);
            for i in 0..list_length {
                let when_clause = pg_sys::list_nth(args, i as i32) as *mut pg_sys::CaseWhen;
                if !when_clause.is_null() {
                    if !(*when_clause).expr.is_null() && contains_aggref((*when_clause).expr) {
                        return true;
                    }
                    if !(*when_clause).result.is_null() && contains_aggref((*when_clause).result) {
                        return true;
                    }
                }
            }
        }
    }
    
    // Handle CoalesceExpr (COALESCE expressions)
    if node_tag == pg_sys::NodeTag::T_CoalesceExpr as u32 {
        let coalesceexpr = expr as *mut pg_sys::CoalesceExpr;
        let args = (*coalesceexpr).args;
        
        if !args.is_null() {
            let list_length = pg_sys::list_length(args);
            for i in 0..list_length {
                let arg = pg_sys::list_nth(args, i as i32) as *mut pg_sys::Expr;
                if contains_aggref(arg) {
                    return true;
                }
            }
        }
    }
    
    // Handle NullIfExpr (NULLIF expressions)
    if node_tag == pg_sys::NodeTag::T_NullIfExpr as u32 {
        let nullifexpr = expr as *mut pg_sys::NullIfExpr;
        let args = (*nullifexpr).args;
        
        if !args.is_null() {
            let list_length = pg_sys::list_length(args);
            for i in 0..list_length {
                let arg = pg_sys::list_nth(args, i as i32) as *mut pg_sys::Expr;
                if contains_aggref(arg) {
                    return true;
                }
            }
        }
    }
    
    false
}


// Collect aggregates preserving their original order from the target list (relation-aware version)
unsafe fn collect_aggregates_in_order_with_relation(expr: *mut pg_sys::Expr, ordered_aggregates: &mut Vec<(String, String, pg_sys::Oid)>, seen_aggregates: &mut std::collections::HashSet<String>, relid: Option<pg_sys::Oid>) {
    if expr.is_null() {
        return;
    }
    
    let node_tag = (*expr).type_ as u32;
    
    if node_tag == pg_sys::NodeTag::T_Aggref as u32 {
        let aggref = expr as *mut pg_sys::Aggref;
        let (func_name, col_name) = extract_aggref_signature_with_relation(aggref, relid);
        let result_type = (*aggref).aggtype;
        let signature = format!("{}({})", func_name, col_name);
        
        // Only add if not already seen (preserve first occurrence order)
        if !seen_aggregates.contains(&signature) {
            ordered_aggregates.push((func_name, col_name, result_type));
            seen_aggregates.insert(signature);
        }
    } else if node_tag == pg_sys::NodeTag::T_OpExpr as u32 {
        let opexpr = expr as *mut pg_sys::OpExpr;
        let args = (*opexpr).args;
        
        if !args.is_null() {
            let list_length = pg_sys::list_length(args);
            for i in 0..list_length {
                let arg = pg_sys::list_nth(args, i as i32) as *mut pg_sys::Expr;
                collect_aggregates_in_order_with_relation(arg, ordered_aggregates, seen_aggregates, relid);
            }
        }
    } else if node_tag == pg_sys::NodeTag::T_FuncExpr as u32 {
        let funcexpr = expr as *mut pg_sys::FuncExpr;
        let args = (*funcexpr).args;
        
        if !args.is_null() {
            let list_length = pg_sys::list_length(args);
            for i in 0..list_length {
                let arg = pg_sys::list_nth(args, i as i32) as *mut pg_sys::Expr;
                collect_aggregates_in_order_with_relation(arg, ordered_aggregates, seen_aggregates, relid);
            }
        }
    } else if node_tag == pg_sys::NodeTag::T_CaseExpr as u32 {
        let caseexpr = expr as *mut pg_sys::CaseExpr;
        
        // Check the argument (test expression)
        if !(*caseexpr).arg.is_null() {
            collect_aggregates_in_order_with_relation((*caseexpr).arg, ordered_aggregates, seen_aggregates, relid);
        }
        
        // Check the default result
        if !(*caseexpr).defresult.is_null() {
            collect_aggregates_in_order_with_relation((*caseexpr).defresult, ordered_aggregates, seen_aggregates, relid);
        }
        
        // Check the WHEN clauses
        let args = (*caseexpr).args;
        if !args.is_null() {
            let list_length = pg_sys::list_length(args);
            for i in 0..list_length {
                let when_clause = pg_sys::list_nth(args, i as i32) as *mut pg_sys::CaseWhen;
                if !when_clause.is_null() {
                    if !(*when_clause).expr.is_null() {
                        collect_aggregates_in_order_with_relation((*when_clause).expr, ordered_aggregates, seen_aggregates, relid);
                    }
                    if !(*when_clause).result.is_null() {
                        collect_aggregates_in_order_with_relation((*when_clause).result, ordered_aggregates, seen_aggregates, relid);
                    }
                }
            }
        }
    } else if node_tag == pg_sys::NodeTag::T_CoalesceExpr as u32 {
        let coalesceexpr = expr as *mut pg_sys::CoalesceExpr;
        let args = (*coalesceexpr).args;
        
        if !args.is_null() {
            let list_length = pg_sys::list_length(args);
            for i in 0..list_length {
                let arg = pg_sys::list_nth(args, i as i32) as *mut pg_sys::Expr;
                collect_aggregates_in_order_with_relation(arg, ordered_aggregates, seen_aggregates, relid);
            }
        }
    } else if node_tag == pg_sys::NodeTag::T_NullIfExpr as u32 {
        let nullifexpr = expr as *mut pg_sys::NullIfExpr;
        let args = (*nullifexpr).args;
        
        if !args.is_null() {
            let list_length = pg_sys::list_length(args);
            for i in 0..list_length {
                let arg = pg_sys::list_nth(args, i as i32) as *mut pg_sys::Expr;
                collect_aggregates_in_order_with_relation(arg, ordered_aggregates, seen_aggregates, relid);
            }
        }
    }
}

// Helper function to get attribute number from column name
unsafe fn get_attno_from_column_name(relid: pg_sys::Oid, column_name: &str) -> Option<i16> {
    let rel = pg_sys::relation_open(relid, pg_sys::AccessShareLock as i32);
    if rel.is_null() {
        return None;
    }
    
    let tupdesc = (*rel).rd_att;
    if tupdesc.is_null() {
        pg_sys::relation_close(rel, pg_sys::AccessShareLock as i32);
        return None;
    }
    
    let natts = (*tupdesc).natts;
    let attrs_slice = (*tupdesc).attrs.as_slice(natts as usize);
    
    for i in 0..natts {
        let attr = attrs_slice[i as usize];
        if !attr.attisdropped {
            let attr_name = std::ffi::CStr::from_ptr(attr.attname.data.as_ptr())
                .to_string_lossy()
                .to_string();
            if attr_name == column_name {
                pg_sys::relation_close(rel, pg_sys::AccessShareLock as i32);
                return Some((i + 1) as i16);
            }
        }
    }
    
    pg_sys::relation_close(rel, pg_sys::AccessShareLock as i32);
    None
}

// Helper function to get column type from relation
unsafe fn get_column_type_from_relation(relid: pg_sys::Oid, attno: i16) -> pg_sys::Oid {
    if attno <= 0 {
        return pg_sys::TEXTOID;
    }
    
    let rel = pg_sys::relation_open(relid, pg_sys::AccessShareLock as i32);
    if rel.is_null() {
        return pg_sys::TEXTOID;
    }
    
    let tupdesc = (*rel).rd_att;
    if tupdesc.is_null() {
        pg_sys::relation_close(rel, pg_sys::AccessShareLock as i32);
        return pg_sys::TEXTOID;
    }
    
    let attrs_slice = (*tupdesc).attrs.as_slice((*tupdesc).natts as usize);
    let attr_index = (attno - 1) as usize;
    
    let type_oid = if attr_index < attrs_slice.len() {
        let attr = attrs_slice[attr_index];
        attr.atttypid
    } else {
        pg_sys::TEXTOID
    };
    
    pg_sys::relation_close(rel, pg_sys::AccessShareLock as i32);
    type_oid
}

// Helper function to resolve column name from attribute number using relation descriptor  
unsafe fn get_column_name_from_relation(relid: pg_sys::Oid, varattno: i16) -> Option<String> {
    if varattno <= 0 {
        pgrx::log!("BigQuery FDW: Invalid varattno {} for relid {}", varattno, relid);
        return None;
    }
    
    // Open the relation to get the tuple descriptor
    let rel = pg_sys::relation_open(relid, pg_sys::AccessShareLock as i32);
    if rel.is_null() {
        pgrx::log!("BigQuery FDW: Failed to open relation {}", relid);
        return None;
    }
    
    let tupdesc = (*rel).rd_att;
    if tupdesc.is_null() {
        pgrx::log!("BigQuery FDW: Null tuple descriptor for relid {}", relid);
        pg_sys::relation_close(rel, pg_sys::AccessShareLock as i32);
        return None;
    }
    
    // Get the attribute descriptor using the safer slice approach
    let attrs_slice = (*tupdesc).attrs.as_slice((*tupdesc).natts as usize);
    
    // Get attribute information without excessive logging
    
    let attr_index = (varattno - 1) as usize;
    
    if attr_index >= attrs_slice.len() {
        pgrx::log!("BigQuery FDW: varattno {} (index {}) out of bounds for relid {} (max {})", 
                   varattno, attr_index, relid, attrs_slice.len());
        pg_sys::relation_close(rel, pg_sys::AccessShareLock as i32);
        return None;
    }
    
    let attr = attrs_slice[attr_index];
    
    // Check if the attribute is dropped
    if attr.attisdropped {
        pgrx::log!("BigQuery FDW: Attribute at position {} is dropped for relid {}", varattno, relid);
        pg_sys::relation_close(rel, pg_sys::AccessShareLock as i32);
        return None;
    }
    
    // Get the actual stored column name at this position
    let actual_name = std::ffi::CStr::from_ptr(attr.attname.data.as_ptr())
        .to_string_lossy()
        .to_string();
    
    // Return the resolved column name without any assumptions about column count
    let final_name = actual_name.clone();
    
    pg_sys::relation_close(rel, pg_sys::AccessShareLock as i32);
    
    if final_name.is_empty() {
        pgrx::log!("BigQuery FDW: Empty final column name for varattno {} relid {}", varattno, relid);
        None
    } else {
        Some(final_name)
    }
}


// Replace Aggref nodes in an expression with Var nodes for multiple aggregates
// Collect unique aggregates from an expression (for duplicate handling)
// Deparse an expression to SQL string for BigQuery
unsafe fn deparse_expression_to_sql_with_relation(expr: *mut pg_sys::Expr, relid: Option<pg_sys::Oid>) -> String {
    if expr.is_null() {
        return "null".to_string();
    }
    
    let node_tag = (*expr).type_ as u32;
    
    match node_tag {
        // Variable reference (column name)
        tag if tag == pg_sys::NodeTag::T_Var as u32 => {
            let var_node = expr as *mut pg_sys::Var;
            let varattno = (*var_node).varattno;
            
            // Try to get the column name using the attribute number
            if varattno > 0 {
                
                // If we have a relation ID, try to get the actual column name
                if let Some(rel_oid) = relid {
                    if let Some(column_name) = get_column_name_from_relation(rel_oid, varattno) {
                        return column_name;
                    } else {
                        // Log debug info when column name resolution fails
                        pgrx::log!("BigQuery FDW: FAILED to resolve column name for relid {} varattno {}", rel_oid, varattno);
                    }
                }
                
                // CRITICAL FIX: Instead of falling back to col_{varattno}, log the issue and return a descriptive marker
                // This will force proper column name resolution instead of silent hardcoding
                pgrx::warning!("BigQuery FDW: CRITICAL - Could not resolve column name for varattno {} with relid {:?}", varattno, relid);
                return format!("{}{}", UNRESOLVED_COLUMN_PREFIX, varattno);
            } else {
                pgrx::warning!("BigQuery FDW: Invalid varattno {} for column resolution", varattno);
                format!("INVALID_VARATTNO_{}", varattno)
            }
        }
        
        // Binary operation (e.g., id * id, id + 1)
        tag if tag == pg_sys::NodeTag::T_OpExpr as u32 => {
            let opexpr = expr as *mut pg_sys::OpExpr;
            let args = (*opexpr).args;
            
            if !args.is_null() && pg_sys::list_length(args) >= 2 {
                let left_arg = pg_sys::list_nth(args, 0) as *mut pg_sys::Expr;
                let right_arg = pg_sys::list_nth(args, 1) as *mut pg_sys::Expr;
                
                let left_str = deparse_expression_to_sql_with_relation(left_arg, relid);
                let right_str = deparse_expression_to_sql_with_relation(right_arg, relid);
                
                // Get operator name
                let opno = (*opexpr).opno;
                let op_name = pg_sys::get_opname(opno);
                let op_str = if !op_name.is_null() {
                    std::ffi::CStr::from_ptr(op_name).to_string_lossy().to_string()
                } else {
                    "?".to_string()
                };
                
                format!("{} {} {}", left_str, op_str, right_str)
            } else {
                "unknown_op".to_string()
            }
        }
        
        // Constant value
        tag if tag == pg_sys::NodeTag::T_Const as u32 => {
            let const_node = expr as *mut pg_sys::Const;
            if (*const_node).constisnull {
                "null".to_string()
            } else {
                // Debug: Log the actual constant type to understand what we're dealing with
                pgrx::log!("BigQuery FDW: Processing constant with type OID: {}, datum value: {}", (*const_node).consttype, (*const_node).constvalue.value());
                
                // For constants, try to extract the actual value
                match (*const_node).consttype {
                    pg_sys::INT2OID => {
                        let int_val = i16::from_datum((*const_node).constvalue, false).unwrap_or(0);
                        int_val.to_string()
                    }
                    pg_sys::INT4OID => {
                        let int_val = i32::from_datum((*const_node).constvalue, false).unwrap_or(0);
                        int_val.to_string()
                    }
                    pg_sys::INT8OID => {
                        let int_val = i64::from_datum((*const_node).constvalue, false).unwrap_or(0);
                        int_val.to_string()
                    }
                    pg_sys::FLOAT4OID => {
                        let float_val = f32::from_datum((*const_node).constvalue, false).unwrap_or(0.0);
                        float_val.to_string()
                    }
                    pg_sys::FLOAT8OID => {
                        let float_val = f64::from_datum((*const_node).constvalue, false).unwrap_or(0.0);
                        float_val.to_string()
                    }
                    pg_sys::NUMERICOID => {
                        // Handle PostgreSQL NUMERIC constants properly using PGRX
                        match AnyNumeric::from_datum((*const_node).constvalue, false) {
                            Some(numeric) => numeric.to_string(),
                            None => "const".to_string()
                        }
                    }
                    _ => {
                        // Last resort: try to extract as a simple integer from the datum
                        let datum_value = (*const_node).constvalue.value();
                        if datum_value < 1000 {
                            datum_value.to_string()
                        } else {
                            "const".to_string()
                        }
                    }
                }
            }
        }
        
        // Function call
        tag if tag == pg_sys::NodeTag::T_FuncExpr as u32 => {
            let funcexpr = expr as *mut pg_sys::FuncExpr;
            let funcid = (*funcexpr).funcid;
            let func_name = pg_sys::get_func_name(funcid);
            let func_name_str = if !func_name.is_null() {
                std::ffi::CStr::from_ptr(func_name).to_string_lossy().to_string()
            } else {
                "func".to_string()
            };
            
            let args = (*funcexpr).args;
            if !args.is_null() && pg_sys::list_length(args) > 0 {
                let mut arg_strings = Vec::new();
                for i in 0..pg_sys::list_length(args) {
                    let arg = pg_sys::list_nth(args, i as i32) as *mut pg_sys::Expr;
                    arg_strings.push(deparse_expression_to_sql_with_relation(arg, relid));
                }
                
                // Handle PostgreSQL-specific functions that need translation for BigQuery
                match func_name_str.as_str() {
                    "numeric" => {
                        // PostgreSQL's numeric() cast function - in BigQuery, we can just use the argument directly
                        // since BigQuery handles numeric conversions automatically in most cases
                        if arg_strings.len() == 1 {
                            arg_strings[0].clone()
                        } else {
                            format!("CAST({} AS NUMERIC)", arg_strings.join(", "))
                        }
                    }
                    _ => {
                        // For other functions, pass through as-is
                        format!("{}({})", func_name_str, arg_strings.join(", "))
                    }
                }
            } else {
                format!("{}()", func_name_str)
            }
        }
        
        // Aggregate function
        tag if tag == pg_sys::NodeTag::T_Aggref as u32 => {
            let aggref = expr as *mut pg_sys::Aggref;
            let (func_name, col_name) = extract_aggref_signature_with_relation(aggref, relid);
            format!("{}({})", func_name, col_name)
        }
        
        _ => "unknown_expr".to_string()
    }
}


// Extract function name and column name from an Aggref
unsafe fn extract_aggref_signature_with_relation(aggref: *mut pg_sys::Aggref, relid: Option<pg_sys::Oid>) -> (String, String) {
    let aggfnoid = (*aggref).aggfnoid;
    let func_name = pg_sys::get_func_name(aggfnoid);
    let func_name_str = if !func_name.is_null() {
        std::ffi::CStr::from_ptr(func_name).to_string_lossy().to_string()
    } else {
        "unknown".to_string()
    };
    
    // Check for DISTINCT qualifier
    let has_distinct = !(*aggref).aggdistinct.is_null() && 
                      pg_sys::list_length((*aggref).aggdistinct) > 0;
    
    let args = (*aggref).args;
    let col_name = if (*aggref).aggstar {
        "*".to_string() // COUNT(*) case using aggstar flag
    } else if args.is_null() || pg_sys::list_length(args) == 0 {
        "*".to_string() // Fallback for COUNT(*) case
    } else if pg_sys::list_length(args) > 0 {
        // Extract the actual expression from the first argument
        let first_arg = pg_sys::list_nth(args, 0) as *mut pg_sys::TargetEntry;
        if !first_arg.is_null() {
            let expr = (*first_arg).expr;
            if !expr.is_null() {
                deparse_expression_to_sql_with_relation(expr, relid)
            } else {
                pgrx::warning!("BigQuery FDW: Null expression in function argument");
                "UNRESOLVED_FUNC_ARG_NULL_EXPR".to_string()
            }
        } else {
            pgrx::warning!("BigQuery FDW: No arguments found in function call");
            "UNRESOLVED_FUNC_ARG_NO_ARGS".to_string()
        }
    } else {
        pgrx::warning!("BigQuery FDW: No aggregate function arguments");
        "UNRESOLVED_AGG_NO_ARGS".to_string()
    };
    
    // Build the column part including DISTINCT qualifier
    let final_col_name = if has_distinct && col_name != "*" {
        format!("distinct {}", col_name)
    } else {
        col_name
    };
    
    (func_name_str, final_col_name)
}


unsafe fn replace_multiple_aggrefs_with_vars(expr: *mut pg_sys::Expr, aggregate_mapping: &[(String, String, i32)], relid: Option<pg_sys::Oid>) -> *mut pg_sys::Expr {
    if expr.is_null() {
        return expr;
    }
    
    let node_tag = (*expr).type_ as u32;
    
    // If this is an Aggref, replace it with the appropriate Var
    if node_tag == pg_sys::NodeTag::T_Aggref as u32 {
        let aggref = expr as *mut pg_sys::Aggref;
        
        // Extract function name and column name to match with mapping
        let aggfnoid = (*aggref).aggfnoid;
        let func_name = pg_sys::get_func_name(aggfnoid);
        if !func_name.is_null() {
            let func_name_str = std::ffi::CStr::from_ptr(func_name).to_string_lossy().to_string();
            
            // Extract column name from the aggref to match with mapping
            let args = (*aggref).args;
            let column_name = if args.is_null() || pg_sys::list_length(args) == 0 {
                "*".to_string() // COUNT(*) case
            } else if pg_sys::list_length(args) > 0 {
                let first_arg = pg_sys::list_nth(args, 0) as *mut pg_sys::TargetEntry;
                if !first_arg.is_null() {
                    let arg_expr = (*first_arg).expr;
                    if !arg_expr.is_null() && (*arg_expr).type_ as u32 == pg_sys::NodeTag::T_Var as u32 {
                        // Extract the actual column name from the Var node
                        let var_node = arg_expr as *mut pg_sys::Var;
                        let varattno = (*var_node).varattno;
                        
                        // Try to get the actual column name using the relation
                        if let Some(rel_oid) = relid {
                            if let Some(column_name) = get_column_name_from_relation(rel_oid, varattno) {
                                column_name
                            } else {
                                format!("{}{}", COLUMN_POSITION_PREFIX, varattno)
                            }
                        } else {
                            // Fallback without relation
                            format!("{}{}", COLUMN_POSITION_PREFIX, varattno)
                        }
                    } else {
                        UNKNOWN_COLUMN_NAME.to_string()
                    }
                } else {
                    UNKNOWN_COLUMN_NAME.to_string()
                }
            } else {
                UNKNOWN_COLUMN_NAME.to_string()
            };
            
            // Find the corresponding var_attno in the mapping
            for (mapped_func, mapped_col, var_attno) in aggregate_mapping {
                if mapped_func == &func_name_str && mapped_col == &column_name {
                    let result_type = (*aggref).aggtype;
                    
                    
                    // Create a Var that refers to the result from our foreign scan
                    let mut var_node = PgBox::<pg_sys::Var>::alloc();
                    (*var_node).xpr.type_ = pg_sys::NodeTag::T_Var;
                    (*var_node).varno = 1;
                    (*var_node).varattno = *var_attno as i16;
                    (*var_node).vartype = result_type;
                    (*var_node).vartypmod = -1;
                    (*var_node).varcollid = pg_sys::InvalidOid;
                    (*var_node).varlevelsup = 0;
                    
                    return var_node.into_pg() as *mut pg_sys::Expr;
                }
            }
        }
    }
    
    // For OpExpr, recursively process the arguments
    if node_tag == pg_sys::NodeTag::T_OpExpr as u32 {
        let opexpr = expr as *mut pg_sys::OpExpr;
        let args = (*opexpr).args;
        
        if !args.is_null() {
            let list_length = pg_sys::list_length(args);
            let mut new_args = std::ptr::null_mut();
            
            for i in 0..list_length {
                let arg = pg_sys::list_nth(args, i as i32) as *mut pg_sys::Expr;
                let new_arg = replace_multiple_aggrefs_with_vars(arg, aggregate_mapping, relid);
                new_args = pg_sys::lappend(new_args, new_arg as *mut std::ffi::c_void);
            }
            
            // Create a new OpExpr with the modified arguments
            let mut new_opexpr = PgBox::<pg_sys::OpExpr>::alloc();
            (*new_opexpr).xpr.type_ = pg_sys::NodeTag::T_OpExpr;
            (*new_opexpr).opno = (*opexpr).opno;
            (*new_opexpr).opfuncid = (*opexpr).opfuncid;
            (*new_opexpr).opresulttype = (*opexpr).opresulttype;
            (*new_opexpr).opretset = (*opexpr).opretset;
            (*new_opexpr).opcollid = (*opexpr).opcollid;
            (*new_opexpr).inputcollid = (*opexpr).inputcollid;
            (*new_opexpr).args = new_args;
            (*new_opexpr).location = (*opexpr).location;
            
            return new_opexpr.into_pg() as *mut pg_sys::Expr;
        }
    }
    
    // For FuncExpr, recursively process the arguments
    if node_tag == pg_sys::NodeTag::T_FuncExpr as u32 {
        let funcexpr = expr as *mut pg_sys::FuncExpr;
        let args = (*funcexpr).args;
        
        if !args.is_null() {
            let list_length = pg_sys::list_length(args);
            let mut new_args = std::ptr::null_mut();
            
            for i in 0..list_length {
                let arg = pg_sys::list_nth(args, i as i32) as *mut pg_sys::Expr;
                let new_arg = replace_multiple_aggrefs_with_vars(arg, aggregate_mapping, relid);
                new_args = pg_sys::lappend(new_args, new_arg as *mut std::ffi::c_void);
            }
            
            // Create a new FuncExpr with the modified arguments
            let mut new_funcexpr = PgBox::<pg_sys::FuncExpr>::alloc();
            (*new_funcexpr).xpr.type_ = pg_sys::NodeTag::T_FuncExpr;
            (*new_funcexpr).funcid = (*funcexpr).funcid;
            (*new_funcexpr).funcresulttype = (*funcexpr).funcresulttype;
            (*new_funcexpr).funcretset = (*funcexpr).funcretset;
            (*new_funcexpr).funcvariadic = (*funcexpr).funcvariadic;
            (*new_funcexpr).funcformat = (*funcexpr).funcformat;
            (*new_funcexpr).funccollid = (*funcexpr).funccollid;
            (*new_funcexpr).inputcollid = (*funcexpr).inputcollid;
            (*new_funcexpr).args = new_args;
            (*new_funcexpr).location = (*funcexpr).location;
            
            return new_funcexpr.into_pg() as *mut pg_sys::Expr;
        }
    }
    
    // For CaseExpr, recursively process all components
    if node_tag == pg_sys::NodeTag::T_CaseExpr as u32 {
        let caseexpr = expr as *mut pg_sys::CaseExpr;
        
        let mut new_caseexpr = PgBox::<pg_sys::CaseExpr>::alloc();
        (*new_caseexpr).xpr.type_ = pg_sys::NodeTag::T_CaseExpr;
        (*new_caseexpr).casetype = (*caseexpr).casetype;
        (*new_caseexpr).casecollid = (*caseexpr).casecollid;
        (*new_caseexpr).location = (*caseexpr).location;
        
        // Process the argument (test expression)
        (*new_caseexpr).arg = if !(*caseexpr).arg.is_null() {
            replace_multiple_aggrefs_with_vars((*caseexpr).arg, aggregate_mapping, relid)
        } else {
            std::ptr::null_mut()
        };
        
        // Process the default result
        (*new_caseexpr).defresult = if !(*caseexpr).defresult.is_null() {
            replace_multiple_aggrefs_with_vars((*caseexpr).defresult, aggregate_mapping, relid)
        } else {
            std::ptr::null_mut()
        };
        
        // Process the WHEN clauses
        let args = (*caseexpr).args;
        let mut new_args = std::ptr::null_mut();
        if !args.is_null() {
            let list_length = pg_sys::list_length(args);
            for i in 0..list_length {
                let when_clause = pg_sys::list_nth(args, i as i32) as *mut pg_sys::CaseWhen;
                if !when_clause.is_null() {
                    let mut new_when = PgBox::<pg_sys::CaseWhen>::alloc();
                    (*new_when).xpr.type_ = pg_sys::NodeTag::T_CaseWhen;
                    (*new_when).location = (*when_clause).location;
                    
                    (*new_when).expr = if !(*when_clause).expr.is_null() {
                        replace_multiple_aggrefs_with_vars((*when_clause).expr, aggregate_mapping, relid)
                    } else {
                        std::ptr::null_mut()
                    };
                    
                    (*new_when).result = if !(*when_clause).result.is_null() {
                        replace_multiple_aggrefs_with_vars((*when_clause).result, aggregate_mapping, relid)
                    } else {
                        std::ptr::null_mut()
                    };
                    
                    new_args = pg_sys::lappend(new_args, new_when.into_pg() as *mut std::ffi::c_void);
                }
            }
        }
        (*new_caseexpr).args = new_args;
        
        return new_caseexpr.into_pg() as *mut pg_sys::Expr;
    }
    
    // For CoalesceExpr, recursively process the arguments
    if node_tag == pg_sys::NodeTag::T_CoalesceExpr as u32 {
        let coalesceexpr = expr as *mut pg_sys::CoalesceExpr;
        let args = (*coalesceexpr).args;
        
        if !args.is_null() {
            let list_length = pg_sys::list_length(args);
            let mut new_args = std::ptr::null_mut();
            
            for i in 0..list_length {
                let arg = pg_sys::list_nth(args, i as i32) as *mut pg_sys::Expr;
                let new_arg = replace_multiple_aggrefs_with_vars(arg, aggregate_mapping, relid);
                new_args = pg_sys::lappend(new_args, new_arg as *mut std::ffi::c_void);
            }
            
            // Create a new CoalesceExpr with the modified arguments
            let mut new_coalesceexpr = PgBox::<pg_sys::CoalesceExpr>::alloc();
            (*new_coalesceexpr).xpr.type_ = pg_sys::NodeTag::T_CoalesceExpr;
            (*new_coalesceexpr).coalescetype = (*coalesceexpr).coalescetype;
            (*new_coalesceexpr).coalescecollid = (*coalesceexpr).coalescecollid;
            (*new_coalesceexpr).args = new_args;
            (*new_coalesceexpr).location = (*coalesceexpr).location;
            
            return new_coalesceexpr.into_pg() as *mut pg_sys::Expr;
        }
    }
    
    // For NullIfExpr, recursively process the arguments
    if node_tag == pg_sys::NodeTag::T_NullIfExpr as u32 {
        let nullifexpr = expr as *mut pg_sys::NullIfExpr;
        let args = (*nullifexpr).args;
        
        if !args.is_null() {
            let list_length = pg_sys::list_length(args);
            let mut new_args = std::ptr::null_mut();
            
            for i in 0..list_length {
                let arg = pg_sys::list_nth(args, i as i32) as *mut pg_sys::Expr;
                let new_arg = replace_multiple_aggrefs_with_vars(arg, aggregate_mapping, relid);
                new_args = pg_sys::lappend(new_args, new_arg as *mut std::ffi::c_void);
            }
            
            // Create a new NullIfExpr with the modified arguments
            let mut new_nullifexpr = PgBox::<pg_sys::NullIfExpr>::alloc();
            (*new_nullifexpr).xpr.type_ = pg_sys::NodeTag::T_NullIfExpr;
            (*new_nullifexpr).opno = (*nullifexpr).opno;
            (*new_nullifexpr).opfuncid = (*nullifexpr).opfuncid;
            (*new_nullifexpr).opresulttype = (*nullifexpr).opresulttype;
            (*new_nullifexpr).opretset = (*nullifexpr).opretset;
            (*new_nullifexpr).opcollid = (*nullifexpr).opcollid;
            (*new_nullifexpr).inputcollid = (*nullifexpr).inputcollid;
            (*new_nullifexpr).args = new_args;
            (*new_nullifexpr).location = (*nullifexpr).location;
            
            return new_nullifexpr.into_pg() as *mut pg_sys::Expr;
        }
    }
    
    // For other expression types, return as-is
    expr
}

// Replace Aggref nodes in an expression with Var nodes
// Extract quals from a list of RestrictInfo structures (from upper path planning)
unsafe fn extract_quals_from_restrictinfo(restrictinfo_list: *mut pg_sys::List, foreign_table_id: pg_sys::Oid) -> Vec<Qual> {
    let mut quals = Vec::new();
    
    if restrictinfo_list.is_null() {
        return quals;
    }
    
    
    // Get the tuple descriptor of the foreign table 
    let ftable = pg_sys::GetForeignTable(foreign_table_id);
    if ftable.is_null() {
        return quals;
    }
    
    let rel = pg_sys::relation_open((*ftable).relid, pg_sys::AccessShareLock as i32);
    let tupdesc = (*rel).rd_att;
    
    let list_length = pg_sys::list_length(restrictinfo_list);
    
    for i in 0..list_length {
        let restrictinfo_ptr = pg_sys::list_nth(restrictinfo_list, i as i32);
        let restrictinfo = restrictinfo_ptr as *mut pg_sys::RestrictInfo;
        
        if !restrictinfo.is_null() {
            let clause = (*restrictinfo).clause;
            if !clause.is_null() {
                if let Some(qual) = create_qual_from_node(clause as *mut pg_sys::Node, tupdesc) {
                    quals.push(qual);
                }
            }
        }
    }
    
    pg_sys::relation_close(rel, pg_sys::AccessShareLock as i32);
    quals
}

// extract paramter value and assign it to qual in scan state
unsafe fn assign_paramenter_value<E: Into<ErrorReport>, W: ForeignDataWrapper<E>>(
    node: *mut pg_sys::ForeignScanState,
    state: &mut FdwState<E, W>,
) {
    // get parameter list in execution state
    let estate = (*node).ss.ps.state;
    let plist_info = (*estate).es_param_list_info;
    if plist_info.is_null() {
        return;
    }
    let params_cnt = (*plist_info).numParams as usize;
    let plist = (*plist_info).params.as_slice(params_cnt);
    assert!(state.quals.iter().filter(|q| q.param.is_some()).count() <= params_cnt);

    // assign parameter value to qual
    for qual in &mut state.quals.iter_mut() {
        if let Some(param) = &qual.param {
            let p: pg_sys::ParamExternData = plist[param.id - 1];
            if let Some(value) = Cell::from_polymorphic_datum(p.value, p.isnull, p.ptype) {
                qual.value = Value::Cell(value);
            }
        }
    }
}

// Constants for operation markers
const DISTINCT_OPERATION_MARKER: i32 = 2;
const AGGREGATE_PUSHDOWN_MARKER: &str = "AGGREGATE_PUSHDOWN";

// Check if fdw_private contains pushdown markers
/// 
/// # Safety
/// 
/// This function is unsafe because it:
/// - Dereferences fdw_private_list pointer without full type validation
/// - Accesses list elements through pg_sys::list_nth which may return invalid pointers
/// - Casts list items to Const nodes without verifying node type
/// 
/// # Invariants
/// 
/// Caller must ensure:
/// - fdw_private_list, if non-null, points to a valid PostgreSQL List structure
/// - List elements at positions 0 and 1 are valid Const nodes if they exist
unsafe fn check_fdw_pushdown_markers(
    fdw_private_list: *mut pg_sys::List,
) -> Option<(bool, bool, u32)> {
    if fdw_private_list.is_null() || pg_sys::list_length(fdw_private_list) < 2 {
        return None;
    }

    let first_item = pg_sys::list_nth(fdw_private_list, 0);
    let const_node = first_item as *mut pg_sys::Const;
    
    if const_node.is_null() || (*const_node).consttype != pg_sys::INT4OID {
        return None;
    }

    let second_item = pg_sys::list_nth(fdw_private_list, 1);
    let marker_node = second_item as *mut pg_sys::Const;
    
    let (is_aggregate, is_distinct) = if !marker_node.is_null() {
        if (*marker_node).consttype == pg_sys::TEXTOID {
            let marker_text = String::from_datum((*marker_node).constvalue, false).unwrap_or_default();
            (marker_text == AGGREGATE_PUSHDOWN_MARKER, false)
        } else if (*marker_node).consttype == pg_sys::INT4OID {
            let marker_val = i32::from_datum((*marker_node).constvalue, false).unwrap_or(0);
            (false, marker_val == DISTINCT_OPERATION_MARKER)
        } else {
            (false, false)
        }
    } else {
        (false, false)
    };
    
    if is_aggregate || is_distinct {
        let foreign_table_id = pg_sys::Oid::from_datum((*const_node).constvalue, false)?;
        Some((is_aggregate, is_distinct, foreign_table_id.into()))
    } else {
        None
    }
}

// Extract quals for upper relation scan
/// 
/// # Safety
/// 
/// This function is unsafe because it:
/// - Dereferences plan and fdw_private_list pointers
/// - Accesses plan's qual field which contains expression trees
/// - Calls extract_conditions which traverses PostgreSQL expression nodes
/// 
/// # Invariants
/// 
/// Caller must ensure:
/// - plan points to a valid ForeignScan structure
/// - fdw_private_list points to a valid List if non-null
/// - state is properly initialized
unsafe fn extract_quals_for_upper_relation<E: Into<ErrorReport>, W: ForeignDataWrapper<E>>(
    state: &mut FdwState<E, W>,
    plan: *mut pg_sys::ForeignScan,
    fdw_private_list: *mut pg_sys::List,
    is_distinct: bool,
    foreign_table_id: u32,
) {
    // Extract quals from scan clauses
    let scan_clauses = (*plan).scan.plan.qual;
    if !scan_clauses.is_null() {
        state.quals = extract_conditions(scan_clauses as *mut pg_sys::Node, foreign_table_id.into());
    } else {
        state.quals = Vec::new();
    }
    
    // Check for quals from upper path planning
    let quals_position = if is_distinct { 2 } else { 3 };
    if pg_sys::list_length(fdw_private_list) > quals_position {
        let quals_item = pg_sys::list_nth(fdw_private_list, quals_position);
        let node_ptr = quals_item as *mut pg_sys::Node;
        
        if !node_ptr.is_null() && (*node_ptr).type_ as u32 == pg_sys::NodeTag::T_List as u32 {
            let upper_quals_list = quals_item as *mut pg_sys::List;
            state.quals = extract_quals_from_restrictinfo(upper_quals_list, foreign_table_id.into());
        }
    }
}

// Setup columns for aggregate scan
/// 
/// # Safety
/// 
/// This function is unsafe because it:
/// - Calls GetForeignTable and relation_open which require valid OIDs
/// - Dereferences relation and tuple descriptor pointers
/// - Traverses target list expressions which may contain complex nodes
/// 
/// # Invariants
/// 
/// Caller must ensure:
/// - foreign_table_id is a valid foreign table OID
/// - fdw_private_list contains a valid target list at position 2
/// - state is properly initialized with a valid memory context
unsafe fn setup_aggregate_scan<E: Into<ErrorReport>, W: ForeignDataWrapper<E>>(
    state: &mut FdwState<E, W>,
    fdw_private_list: *mut pg_sys::List,
    foreign_table_id: u32,
) {
    let mut ordered_aggregates: Vec<(String, String, pg_sys::Oid)> = Vec::new();
    let mut seen_aggregates: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut group_by_columns: Vec<String> = Vec::new();
    
    // Collect aggregates from original target list
    let ftable = pg_sys::GetForeignTable(foreign_table_id.into());
    if !ftable.is_null() {
        let rel = pg_sys::relation_open((*ftable).relid, pg_sys::AccessShareLock as i32);
        
        // Check if we have the original target list in fdw_private (third item)
        if pg_sys::list_length(fdw_private_list) >= 3 {
            let original_tlist_ptr = pg_sys::list_nth(fdw_private_list, 2);
            let original_tlist = original_tlist_ptr as *mut pg_sys::List;
            
            if !original_tlist.is_null() {
                let list_length = pg_sys::list_length(original_tlist);
                
                // Collect aggregates preserving their original order
                for i in 0..list_length {
                    let target_entry_ptr = pg_sys::list_nth(original_tlist, i as i32);
                    let target_entry = target_entry_ptr as *mut pg_sys::TargetEntry;
                    if !target_entry.is_null() && !(*target_entry).resjunk {
                        let expr = (*target_entry).expr;
                        if !expr.is_null() {
                            let ftable = pg_sys::GetForeignTable(foreign_table_id.into());
                            let relid = if !ftable.is_null() { Some((*ftable).relid) } else { None };
                            collect_aggregates_in_order_with_relation(expr, &mut ordered_aggregates, &mut seen_aggregates, relid);
                        }
                    }
                }
                
                // Check if we have the correct GROUP BY order from upper.rs planning
                let correct_group_by_order = if pg_sys::list_length(fdw_private_list) > 3 {
                    // Look for the GROUP BY order marker (should be after the original tlist)
                    let mut found_group_by_order = None;
                    for idx in 3..pg_sys::list_length(fdw_private_list) {
                        let item = pg_sys::list_nth(fdw_private_list, idx);
                        if !item.is_null() {
                            let node = item as *mut pg_sys::Node;
                            if !node.is_null() && (*node).type_ as u32 == pg_sys::NodeTag::T_Const as u32 {
                                let const_node = item as *mut pg_sys::Const;
                                if (*const_node).consttype == pg_sys::TEXTOID {
                                    if let Some(group_by_str) = String::from_datum((*const_node).constvalue, false) {
                                        let positions: Vec<String> = group_by_str.split(',').map(|s| s.to_string()).collect();
                                        found_group_by_order = Some(positions);
                                        break;
                                    }
                                }
                            }
                        }
                    }
                    found_group_by_order
                } else {
                    None
                };
                
                if let Some(correct_order) = correct_group_by_order {
                    // Use the correct GROUP BY order from parse tree
                    group_by_columns = correct_order;
                } else {
                    // Fallback to old logic (collect GROUP BY columns by iterating target list)
                    let tupdesc = (*rel).rd_att;
                    for i in 0..list_length {
                        let target_entry_ptr = pg_sys::list_nth(original_tlist, i as i32);
                        let target_entry = target_entry_ptr as *mut pg_sys::TargetEntry;
                        if !target_entry.is_null() && !(*target_entry).resjunk {
                            let expr = (*target_entry).expr;
                            if !expr.is_null() {
                                let node_tag = (*expr).type_ as u32;
                                if node_tag == pg_sys::NodeTag::T_Var as u32 {
                                    let var_node = expr as *mut pg_sys::Var;
                                    let varattno = (*var_node).varattno;
                                    
                                    if varattno > 0 && i32::from(varattno) <= (*tupdesc).natts {
                                        let attrs_slice = (*tupdesc).attrs.as_slice((*tupdesc).natts as usize);
                                        let attr_index = (varattno - 1) as usize;
                                        
                                        if attr_index < attrs_slice.len() {
                                            // Instead of using column name, use 1-based position in SELECT list
                                            let position = (i + 1).to_string();
                                            group_by_columns.push(position);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        
        pg_sys::relation_close(rel, pg_sys::AccessShareLock as i32);
    }
    
    // Setup state columns for aggregates
    setup_aggregate_state_columns(state, &ordered_aggregates, &group_by_columns, foreign_table_id, fdw_private_list);
}

// Setup the state columns for aggregate operations
unsafe fn setup_aggregate_state_columns<E: Into<ErrorReport>, W: ForeignDataWrapper<E>>(
    state: &mut FdwState<E, W>,
    ordered_aggregates: &Vec<(String, String, pg_sys::Oid)>,
    group_by_columns: &Vec<String>,
    foreign_table_id: u32,
    fdw_private_list: *mut pg_sys::List,
) {
    let mut tgts = Vec::new();
    
    // Mark this as an aggregate operation
    state.opts.insert(AGGREGATE_MARKER_KEY.to_string(), "true".to_string());
    
    // Store aggregate metadata in options
    if !ordered_aggregates.is_empty() {
        let functions_str = ordered_aggregates.iter().map(|(f, _, _)| f.clone()).collect::<Vec<_>>().join(",");
        let columns_str = ordered_aggregates.iter().map(|(_, c, _)| c.clone()).collect::<Vec<_>>().join(",");
        state.opts.insert(AGGREGATE_FUNCTIONS_KEY.to_string(), functions_str);
        state.opts.insert(AGGREGATE_COLUMNS_KEY.to_string(), columns_str);
        
        // Keep backwards compatibility
        state.opts.insert(AGGREGATE_FUNCTION_KEY.to_string(), ordered_aggregates[0].0.clone());
        state.opts.insert(AGGREGATE_COLUMN_KEY.to_string(), ordered_aggregates[0].1.clone());
    }
    
    // Extract original column order from the target list for proper SQL generation
    let mut original_column_order = Vec::new();
    let mut original_expressions: Vec<*mut pg_sys::Expr> = Vec::new();
    if pg_sys::list_length(fdw_private_list) >= 3 {
        let original_tlist_ptr = pg_sys::list_nth(fdw_private_list, 2);
        let original_tlist = original_tlist_ptr as *mut pg_sys::List;
        
        if !original_tlist.is_null() {
            let list_length = pg_sys::list_length(original_tlist);
            
            // Process target entries in their original order
            for i in 0..list_length {
                let target_entry_ptr = pg_sys::list_nth(original_tlist, i as i32);
                let target_entry = target_entry_ptr as *mut pg_sys::TargetEntry;
                if !target_entry.is_null() && !(*target_entry).resjunk {
                    let expr = (*target_entry).expr;
                    if !expr.is_null() {
                        // Store the original expression for type determination
                        original_expressions.push(expr);
                        let node_tag = (*expr).type_ as u32;
                        
                        if node_tag == pg_sys::NodeTag::T_Aggref as u32 {
                            // This is an aggregate function
                            let aggref = expr as *mut pg_sys::Aggref;
                            let func_oid = (*aggref).aggfnoid;
                            let func_name = pg_sys::get_func_name(func_oid);
                            let func_name = if !func_name.is_null() {
                                std::ffi::CStr::from_ptr(func_name).to_string_lossy().to_string()
                            } else {
                                "unknown".to_string()
                            };
                            
                            // Get the column being aggregated
                            let args = (*aggref).args;
                            if !args.is_null() && pg_sys::list_length(args) > 0 {
                                let first_arg_ptr = pg_sys::list_nth(args, 0);
                                let target_entry = first_arg_ptr as *mut pg_sys::TargetEntry;
                                if !target_entry.is_null() {
                                    let arg_expr = (*target_entry).expr;
                                    if !arg_expr.is_null() {
                                        let arg_node_tag = (*arg_expr).type_ as u32;
                                        if arg_node_tag == pg_sys::NodeTag::T_Var as u32 {
                                            // Use the proper signature extraction that handles DISTINCT
                                            let ftable = pg_sys::GetForeignTable(foreign_table_id.into());
                                            let relid = if !ftable.is_null() {
                                                Some((*ftable).relid)
                                            } else {
                                                None
                                            };
                                            let (agg_func_name, agg_col_name) = extract_aggref_signature_with_relation(aggref, relid);
                                            original_column_order.push(format!("AGG:{}:{}", agg_func_name, agg_col_name));
                                        } else {
                                            // Handle complex expressions like OpExpr (e.g., id+id+5)
                                            let ftable = pg_sys::GetForeignTable(foreign_table_id.into());
                                            let relid = if !ftable.is_null() {
                                                Some((*ftable).relid)
                                            } else {
                                                None
                                            };
                                            let col_expr = deparse_expression_to_sql_with_relation(arg_expr, relid);
                                            original_column_order.push(format!("AGG:{}:{}", func_name, col_expr));
                                        }
                                    }
                                }
                            } else {
                                // Handle count(*) case - no arguments
                                original_column_order.push(format!("AGG:{}:*", func_name));
                            }
                        } else if node_tag == pg_sys::NodeTag::T_OpExpr as u32 && contains_aggref(expr) {
                            // This is an arithmetic expression containing aggregates like max(id) + 3
                            let ftable = pg_sys::GetForeignTable(foreign_table_id.into());
                            let relid = if !ftable.is_null() {
                                Some((*ftable).relid)
                            } else {
                                None
                            };
                            let full_expr = deparse_expression_to_sql_with_relation(expr, relid);
                            original_column_order.push(format!("EXPR:{}", full_expr));
                        } else if node_tag == pg_sys::NodeTag::T_Var as u32 {
                            // This is a GROUP BY column
                            let var_node = expr as *mut pg_sys::Var;
                            let varattno = (*var_node).varattno;
                            let ftable = pg_sys::GetForeignTable(foreign_table_id.into());
                            if !ftable.is_null() {
                                let relid = (*ftable).relid;
                                let rel = pg_sys::relation_open(relid, pg_sys::AccessShareLock as i32);
                                let tupdesc = (*rel).rd_att;
                                if varattno > 0 && i32::from(varattno) <= (*tupdesc).natts {
                                    let attrs_slice = (*tupdesc).attrs.as_slice((*tupdesc).natts as usize);
                                    let attr = attrs_slice[varattno as usize - 1];
                                    let col_name_ptr = attr.attname.data.as_ptr();
                                    if !col_name_ptr.is_null() {
                                        let col_name = std::ffi::CStr::from_ptr(col_name_ptr).to_str().unwrap_or("unknown");
                                        original_column_order.push(format!("COL:{}", col_name));
                                    }
                                }
                                pg_sys::relation_close(rel, pg_sys::AccessShareLock as i32);
                            }
                        }
                    }
                }
            }
        }
    }
    
    // Store the original column order for the BigQuery FDW
    if !original_column_order.is_empty() {
        state.opts.insert(ORIGINAL_COLUMN_ORDER_KEY.to_string(), original_column_order.join(","));
    }
    
    // Add GROUP BY information
    if !group_by_columns.is_empty() {
        let group_by_str = group_by_columns.join(",");
        state.opts.insert(GROUP_BY_COLUMNS_KEY.to_string(), group_by_str);
    }
    
    // Check for sort information in fdw_private_list
    // For now, use a simple heuristic: if the list has more than 2 items, 
    // assume the extra item is our sort marker
    // Don't automatically detect ORDER BY from fdw_private list
    // ORDER BY should be handled through the sorts parameter in the FDW
    
    // IMPORTANT: Build tgts in the same order as the original column order to ensure correct type mapping
    if !original_column_order.is_empty() {
        // Use the original column order to construct tgts with correct types
        for orig_col in &original_column_order {
            if orig_col.starts_with("AGG:") {
                // This is an aggregate function: AGG:function:column
                let parts: Vec<&str> = orig_col.split(':').collect();
                if parts.len() == 3 {
                    let func_name = parts[1];
                    let col_name = parts[2];
                    
                    // Find the matching aggregate info to get the correct type
                    if let Some((_, _, aggtype)) = ordered_aggregates.iter()
                        .find(|(f, c, _)| f == func_name && c == col_name) {
                        
                        let column_display_name = if col_name == "*" {
                            func_name.to_string()
                        } else {
                            // For complex expressions, sanitize the column name
                            let sanitized_col_name = if col_name.contains(" ") || col_name.contains("(") || col_name.contains(")") || col_name.contains("*") || col_name.contains("+") || col_name.contains("-") {
                                col_name.replace(" ", "_").replace("(", "").replace(")", "").replace("*", "_star_").replace("+", "_plus_").replace("-", "_minus_")
                            } else {
                                col_name.to_string()
                            };
                            format!("{}_{}", func_name, sanitized_col_name)
                        };
                        
                        tgts.push(Column {
                            name: column_display_name,
                            type_oid: *aggtype,
                            num: tgts.len() + 1,
                        });
                    }
                }
            } else if orig_col.starts_with("COL:") {
                // This is a regular column: COL:column_name
                let col_name = &orig_col[4..]; // Remove "COL:" prefix
                
                let ftable = pg_sys::GetForeignTable(foreign_table_id.into());
                let type_oid = if !ftable.is_null() {
                    let relid = (*ftable).relid;
                    if let Some(attno) = get_attno_from_column_name(relid, col_name) {
                        get_column_type_from_relation(relid, attno)
                    } else {
                        DEFAULT_TEXT_TYPE // Fallback to text for unknown columns
                    }
                } else {
                    DEFAULT_TEXT_TYPE // Fallback to text
                };
                
                tgts.push(Column {
                    name: col_name.to_string(),
                    type_oid,
                    num: tgts.len() + 1,
                });
            } else if orig_col.starts_with("EXPR:") {
                // This is a complex expression: EXPR:max(id) - min(id)
                let expr_str = &orig_col[5..]; // Remove "EXPR:" prefix
                
                // For complex expressions, we need to generate a meaningful column name
                let column_name = if expr_str.len() > 50 {
                    // For very long expressions, use a shortened name
                    format!("expr_{}", tgts.len() + 1)
                } else {
                    // For shorter expressions, use a sanitized version of the expression
                    expr_str.replace(" ", "_").replace("(", "").replace(")", "").replace("-", "_minus_").replace("+", "_plus_")
                };
                
                // Use proper expression type determination instead of string parsing
                let type_oid = if let Some(original_expr) = original_expressions.get(tgts.len()) {
                    determine_expression_type(*original_expr)
                } else {
                    // Fallback if we can't find the original expression
                    pg_sys::NUMERICOID
                };
                
                tgts.push(Column {
                    name: column_name,
                    type_oid,
                    num: tgts.len() + 1,
                });
            }
        }
    } else {
        // Fallback to old approach if original column order is not available
        // IMPORTANT: For PostgreSQL FDW slot mapping, we need to use meaningful column names
        // that match what PostgreSQL expects in the SELECT list, not the internal BigQuery names
        for (func_name, column_name, aggtype) in ordered_aggregates.iter() {
            // For aggregate functions, use a meaningful name that PostgreSQL can understand
            let column_display_name = if column_name == "*" {
                // For count(*), use the function name
                func_name.clone()
            } else {
                // For other aggregates like max(id), use function_column format
                format!("{}_{}", func_name, column_name)
            };
            
            tgts.push(Column {
                name: column_display_name,
                type_oid: *aggtype,
                num: tgts.len() + 1,
            });
        }
        
        // Add GROUP BY columns
        for group_col in group_by_columns {
            let ftable = pg_sys::GetForeignTable(foreign_table_id.into());
            let type_oid = if !ftable.is_null() {
                let relid = (*ftable).relid;
                if let Some(attno) = get_attno_from_column_name(relid, group_col) {
                    get_column_type_from_relation(relid, attno)
                } else {
                    DEFAULT_TEXT_TYPE // Fallback to text for unknown columns
                }
            } else {
                DEFAULT_TEXT_TYPE // Fallback to text
            };
            
            tgts.push(Column {
                name: group_col.clone(),
                type_oid,
                num: tgts.len() + 1,
            });
        }
    }
    
    // Fallback if no columns extracted
    if tgts.is_empty() {
        tgts.push(Column {
            name: "result".to_string(),
            type_oid: pg_sys::INT8OID,
            num: 1,
        });
    }
    
    state.tgts = tgts;
    
    // Debug: Log the final target column configuration
    
    // Fix the target list expressions if needed
    let ftable = pg_sys::GetForeignTable(foreign_table_id.into());
    if !ftable.is_null() && pg_sys::list_length(fdw_private_list) >= 3 {
        let original_tlist_ptr = pg_sys::list_nth(fdw_private_list, 2);
        let original_tlist = original_tlist_ptr as *mut pg_sys::List;
        
        if !original_tlist.is_null() {
            let rel = pg_sys::relation_open((*ftable).relid, pg_sys::AccessShareLock as i32);
            
            // Build the mapping from (function, column) to position in result
            let mut aggregate_mapping: Vec<(String, String, i32)> = Vec::new();
            for (i, (func_name, column_name, _)) in ordered_aggregates.iter().enumerate() {
                aggregate_mapping.push((func_name.clone(), column_name.clone(), (i + 1) as i32));
            }
            
            // Now fix the target list expressions using the proper mapping
            let list_length = pg_sys::list_length(original_tlist);
            for i in 0..list_length {
                let target_entry_ptr = pg_sys::list_nth(original_tlist, i as i32);
                let target_entry = target_entry_ptr as *mut pg_sys::TargetEntry;
                if !target_entry.is_null() && !(*target_entry).resjunk {
                    let expr = (*target_entry).expr;
                    if !expr.is_null() {
                        let node_tag = (*expr).type_ as u32;
                        
                        // Fix OpExpr expressions that contain aggregates
                        // But only if we're not pushing the entire expression to BigQuery
                        if node_tag == pg_sys::NodeTag::T_OpExpr as u32 && contains_aggref(expr) {
                            // Check if this expression is being pushed to BigQuery entirely
                            let ftable_for_check = pg_sys::GetForeignTable(foreign_table_id.into());
                            let relid_for_check = if !ftable_for_check.is_null() {
                                Some((*ftable_for_check).relid)
                            } else {
                                None
                            };
                            let full_expr = deparse_expression_to_sql_with_relation(expr, relid_for_check);
                            let expr_marker = format!("EXPR:{}", full_expr);
                            
                            // Check if this expression is in the original column order (being pushed to BigQuery)
                            let is_pushed_to_bigquery = if let Some(original_order_str) = state.opts.get(ORIGINAL_COLUMN_ORDER_KEY) {
                                original_order_str.contains(&expr_marker)
                            } else {
                                false
                            };
                            
                            // Only modify the target list if we're NOT pushing to BigQuery
                            if !is_pushed_to_bigquery {
                                let new_expr = replace_multiple_aggrefs_with_vars(expr, &aggregate_mapping, Some((*ftable).relid));
                                (*target_entry).expr = new_expr;
                            }
                        }
                    }
                }
            }
            
            pg_sys::relation_close(rel, pg_sys::AccessShareLock as i32);
        }
    }
}

// Setup columns for distinct scan
unsafe fn setup_distinct_scan<E: Into<ErrorReport>, W: ForeignDataWrapper<E>>(
    state: &mut FdwState<E, W>,
    plan: *mut pg_sys::ForeignScan,
    foreign_table_id: u32,
) {
    state.opts.insert(DISTINCT_MARKER_KEY.to_string(), "true".to_string());
    
    let mut distinct_column_names = Vec::new();
    let mut all_columns = Vec::new();
    
    // First, get all columns from the table to ensure proper column indexing
    let ftable = pg_sys::GetForeignTable(foreign_table_id.into());
    if !ftable.is_null() {
        let rel = pg_sys::relation_open((*ftable).relid, pg_sys::AccessShareLock as i32);
        let tupdesc = (*rel).rd_att;
        
        // Add ALL columns to maintain proper numbering
        let natts = (*tupdesc).natts;
        let attrs_slice = (*tupdesc).attrs.as_slice(natts as usize);
        
        for i in 0..natts {
            let attr = attrs_slice[i as usize];
            if !attr.attisdropped {
                let col_name = std::ffi::CStr::from_ptr(attr.attname.data.as_ptr())
                    .to_string_lossy()
                    .to_string();
                all_columns.push(Column {
                    name: col_name,
                    type_oid: attr.atttypid,
                    num: (i + 1) as usize,
                });
            }
        }
        
        // Now extract which columns are being used for DISTINCT
        let scan_tlist = (*plan).scan.plan.targetlist;
        if !scan_tlist.is_null() {
            let list_length = pg_sys::list_length(scan_tlist);
            for i in 0..list_length {
                let target_entry_ptr = pg_sys::list_nth(scan_tlist, i as i32);
                let target_entry = target_entry_ptr as *mut pg_sys::TargetEntry;
                if !target_entry.is_null() && !(*target_entry).resjunk {
                    let expr = (*target_entry).expr;
                    if !expr.is_null() {
                        let node_tag = (*expr).type_ as u32;
                        if node_tag == pg_sys::NodeTag::T_Var as u32 {
                            let var_node = expr as *mut pg_sys::Var;
                            let varattno = (*var_node).varattno;
                            
                            if varattno > 0 && i32::from(varattno) <= natts {
                                let attr_index = (varattno - 1) as usize;
                                if attr_index < attrs_slice.len() {
                                    let attr = attrs_slice[attr_index];
                                    let col_name = std::ffi::CStr::from_ptr(attr.attname.data.as_ptr())
                                        .to_string_lossy()
                                        .to_string();
                                    distinct_column_names.push(col_name);
                                }
                            }
                        }
                    }
                }
            }
        }
        
        pg_sys::relation_close(rel, pg_sys::AccessShareLock as i32);
    }
    
    // Store distinct columns in options
    if !distinct_column_names.is_empty() {
        state.opts.insert(DISTINCT_COLUMNS_KEY.to_string(), distinct_column_names.join(","));
    }
    
    // Use all columns for tgts to maintain proper column indexing
    state.tgts = all_columns;
}

// Handle upper relation scan (aggregate or distinct)
/// 
/// # Safety
/// 
/// This function is unsafe because it:
/// - Dereferences node pointer to access scan state
/// - Creates and manipulates PostgreSQL memory contexts
/// - Modifies node's fdw_state field with a leaked Box pointer
/// 
/// # Invariants
/// 
/// Caller must ensure:
/// - node points to a valid ForeignScanState structure
/// - fdw_private_list contains valid markers and data
/// - The memory context operations are properly nested
/// - The leaked Box will be properly freed in end_foreign_scan
/// Parse column information from the ORDER BY marker
/// 
/// This function handles column references from ORDER BY clauses.
/// It now properly distinguishes between:
/// - Actual column names (e.g., "payload") - use the name directly
/// - Positional references (e.g., "col_2") - use numeric position for BigQuery

/// Parse column information from the ORDER BY marker with target column context
/// 
/// This version can resolve positional references (col_N) to actual column names
/// using the target column information from the query.
fn parse_column_info_with_columns(column_part: &str, target_columns: &[Column]) -> (String, usize) {
    if column_part.starts_with(COLUMN_POSITION_PREFIX) {
        // This is a positional reference - try to resolve it to actual column name
        let col_num_str = &column_part[COLUMN_POSITION_PREFIX_LEN..];
        if let Ok(col_num) = col_num_str.parse::<usize>() {
            pgrx::log!("BigQuery FDW: ORDER BY parsing '{}' -> position {}, have {} target columns: {:?}", 
                       column_part, col_num, target_columns.len(), 
                       target_columns.iter().map(|c| &c.name).collect::<Vec<_>>());
            
            // PostgreSQL's attno in pathkeys doesn't directly correspond to SELECT list positions
            // in aggregate queries. We need to avoid using positional references that are
            // based on PostgreSQL's internal numbering, as they don't match BigQuery's
            // SELECT list positions.
            //
            // Instead, we should use the actual column names from the target list when possible,
            // since BigQuery can resolve column names correctly regardless of their position.
            
            pgrx::log!("BigQuery FDW: ORDER BY avoiding positional reference, using column name instead");
            
            // Try to find a matching column name in the target columns
            // This approach works because BigQuery can resolve column names correctly
            for (idx, target_col) in target_columns.iter().enumerate() {
                // Check if this could be the column being referenced
                // We can't rely on exact position matching due to PostgreSQL's internal numbering
                pgrx::log!("BigQuery FDW: Checking target column '{}' at position {}", target_col.name, idx + 1);
            }
            
            // Since we can't reliably map PostgreSQL's attno to target positions,
            // we need to use column names directly when possible
            if !target_columns.is_empty() {
                // For now, we'll need to find a way to determine which column is actually being referenced
                // This requires understanding the relationship between the pathkey and the target list
                pgrx::warning!("BigQuery FDW: Cannot reliably map ORDER BY positional reference '{}' to target columns without more context", column_part);
                return (format!("{}{}", UNMAPPED_ORDER_BY_PREFIX, col_num), col_num);
            }
            
            return (format!("{}", col_num), col_num);
        } else {
            pgrx::warning!("BigQuery FDW: Failed to parse column position from '{}'", column_part);
            return (column_part.to_string(), 1);
        }
    } else {
        // This is an actual column name - use it directly
        pgrx::log!("BigQuery FDW: ORDER BY using direct column name '{}'", column_part);
        (column_part.to_string(), 1)
    }
}

/// Extract sorts from fdw_private list for ORDER BY support (with target columns for context)
unsafe fn extract_sorts_from_fdw_private_with_columns(fdw_private_list: *mut pg_sys::List, target_columns: &[Column]) -> Vec<Sort> {
    let mut sorts = Vec::new();
    
    if fdw_private_list.is_null() {
        return sorts;
    }
    
    let list_length = pg_sys::list_length(fdw_private_list);
    
    for i in 0..list_length {
        let item = pg_sys::list_nth(fdw_private_list, i);
        if !item.is_null() {
            let node = item as *mut pg_sys::Node;
            if !node.is_null() {
                let node_type = (*node).type_ as u32;
                if node_type == pg_sys::NodeTag::T_String as u32 {
                    // PostgreSQL String nodes created by makeString have sval field
                    let str_node = item as *mut pg_sys::String;
                    if !str_node.is_null() && !(*str_node).sval.is_null() {
                        let cstr = std::ffi::CStr::from_ptr((*str_node).sval);
                        if let Ok(rust_str) = cstr.to_str() {
                            if rust_str.starts_with("ORDER_BY_ASC:") {
                                let column_part = &rust_str[13..]; // Remove "ORDER_BY_ASC:" prefix
                                let (field_name, field_no) = parse_column_info_with_columns(column_part, target_columns);
                                sorts.push(Sort {
                                    field: field_name,
                                    field_no,
                                    reversed: false,
                                    nulls_first: false,
                                    collate: None,
                                });
                            } else if rust_str.starts_with("ORDER_BY_DESC:") {
                                let column_part = &rust_str[14..]; // Remove "ORDER_BY_DESC:" prefix
                                let (field_name, field_no) = parse_column_info_with_columns(column_part, target_columns);
                                sorts.push(Sort {
                                    field: field_name,
                                    field_no,
                                    reversed: true,
                                    nulls_first: false,
                                    collate: None,
                                });
                            }
                        }
                    }
                }
            }
        }
    }
    
    sorts
}

/// Extract sorts from fdw_private list for ORDER BY support (legacy version without columns)

unsafe fn handle_upper_relation_scan<E: Into<ErrorReport>, W: ForeignDataWrapper<E>>(
    node: *mut pg_sys::ForeignScanState,
    eflags: c_int,
    is_aggregate: bool,
    is_distinct: bool,
    foreign_table_id: u32,
    fdw_private_list: *mut pg_sys::List,
) {
    // CRITICAL FIX: Get the correct foreign table ID from the actual scan relation
    // The foreign_table_id parameter comes from fdw_private_list and may be incorrect
    // due to planning-time caching issues. Use the actual relation being scanned.
    let actual_foreign_table_id = if !node.is_null() {
        let rel = (*node).ss.ss_currentRelation;
        if !rel.is_null() {
            u32::from((*rel).rd_id)
        } else {
            foreign_table_id // fallback to original if relation not available
        }
    } else {
        foreign_table_id // fallback to original if node not available
    };
    
    
    let ctx_name = format!("Wrappers_upper_{}", actual_foreign_table_id);
    let ctx = memctx::create_wrappers_memctx(&ctx_name);
    let mut state = FdwState::<E, W>::new(actual_foreign_table_id.into(), ctx);
    
    PgMemoryContexts::For(state.tmp_ctx).switch_to(|_| {
        let plan = (*node).ss.ps.plan as *mut pg_sys::ForeignScan;
        
        // Extract quals
        extract_quals_for_upper_relation(&mut state, plan, fdw_private_list, is_distinct, actual_foreign_table_id);
        
        // Extract limit for upper relations (unlike regular scans, we want LIMIT for aggregates)
        state.limit = extract_limit_for_upper_relation(node);
        
        // Get foreign table options
        let ftable = pg_sys::GetForeignTable(actual_foreign_table_id.into());
        if !ftable.is_null() {
            state.opts = options_to_hashmap((*ftable).options).report_unwrap();
        }
        
        // Setup scan based on type (this populates state.tgts)
        if is_aggregate {
            setup_aggregate_scan(&mut state, fdw_private_list, actual_foreign_table_id);
        } else if is_distinct {
            setup_distinct_scan(&mut state, plan, actual_foreign_table_id);
        }
        
        // Extract sorts from fdw_private AFTER target columns are available
        state.sorts = extract_sorts_from_fdw_private_with_columns(fdw_private_list, &state.tgts);
    });
    
    // Begin scan if not EXPLAIN
    if eflags & pg_sys::EXEC_FLAG_EXPLAIN_ONLY as c_int <= 0 {
        state.begin_scan().report_unwrap();
        
        let natts = state.tgts.len();
        let default_datum = match 0.into_datum() {
            Some(datum) => datum,
            None => {
                pgrx::error!("Failed to create default datum");
            }
        };
        state.values.extend_from_slice(&vec![default_datum; natts]);
        state.nulls.extend_from_slice(&vec![true; natts]);
    }
    
    (*node).fdw_state = Box::leak(Box::new(state)) as *mut FdwState<E, W> as _;
}

/// Begin a foreign scan operation
/// 
/// # Safety
/// 
/// This function is unsafe because it:
/// - Dereferences the node pointer to access scan state and plan
/// - Deserializes FdwState from fdw_private list for regular scans
/// - Allocates memory that must be freed in end_foreign_scan
/// - Modifies the node's fdw_state field
/// 
/// # Invariants
/// 
/// Caller (PostgreSQL) must ensure:
/// - node points to a valid, properly initialized ForeignScanState
/// - The plan's fdw_private contains valid serialized state or markers
/// - This function is called exactly once per scan
/// - end_foreign_scan will be called to clean up
#[pg_guard]
pub(super) extern "C-unwind" fn begin_foreign_scan<
    E: Into<ErrorReport>,
    W: ForeignDataWrapper<E>,
>(
    node: *mut pg_sys::ForeignScanState,
    eflags: c_int,
) {
    debug2!("---> begin_foreign_scan");
    unsafe {
        let scan_state = (*node).ss;
        let plan = scan_state.ps.plan as *mut pg_sys::ForeignScan;
        let fdw_private_list = (*plan).fdw_private as *mut pg_sys::List;
        
        // Check if this is an upper relation scan
        if let Some((is_aggregate, is_distinct, foreign_table_id)) = 
            check_fdw_pushdown_markers(fdw_private_list) {
            
            handle_upper_relation_scan::<E, W>(
                node,
                eflags,
                is_aggregate,
                is_distinct,
                foreign_table_id,
                fdw_private_list,
            );
            return;
        }
        
        // Regular foreign scan - deserialize the normal FdwState
        let mut state = FdwState::<E, W>::deserialize_from_list((*plan).fdw_private as _);
        assert!(!state.is_null());

        // assign parameter values to qual
        assign_paramenter_value(node, &mut state);

        // begin scan if it is not EXPLAIN statement
        if eflags & pg_sys::EXEC_FLAG_EXPLAIN_ONLY as c_int <= 0 {
            state.begin_scan().report_unwrap();

            let rel = scan_state.ss_currentRelation;
            let tup_desc = (*rel).rd_att;
            let natts = (*tup_desc).natts as usize;

            // initialize scan result lists
            state
                .values
                .extend_from_slice(&vec![match 0.into_datum() {
                    Some(datum) => datum,
                    None => pgrx::error!("Failed to create default datum"),
                }; natts]);
            state.nulls.extend_from_slice(&vec![true; natts]);
        }

        (*node).fdw_state = state.into_pg() as _;
    }
}

#[pg_guard]
pub(super) extern "C-unwind" fn iterate_foreign_scan<
    E: Into<ErrorReport>,
    W: ForeignDataWrapper<E>,
>(
    node: *mut pg_sys::ForeignScanState,
) -> *mut pg_sys::TupleTableSlot {
    // `debug!` macros are quite expensive at the moment, so avoid logging in the inner loop
    // debug2!("---> iterate_foreign_scan");
    unsafe {
        let mut state = PgBox::<FdwState<E, W>>::from_pg((*node).fdw_state as _);

        // clear slot
        let slot = (*node).ss.ss_ScanTupleSlot;
        polyfill::exec_clear_tuple(slot);

        state.row.clear();
        if state.iter_scan().report_unwrap().is_some() {
            if state.row.cols.len() != state.tgts.len() {
                report_error(
                    PgSqlErrorCode::ERRCODE_FDW_INVALID_COLUMN_NUMBER,
                    "target column number not match",
                );
                return slot;
            }

            PgMemoryContexts::For(state.tmp_ctx).switch_to(|_| {
                // Reset all values and nulls arrays first
                for j in 0..state.values.len() {
                    state.values[j] = pg_sys::Datum::from(0);
                    state.nulls[j] = true;
                }
                
                for i in 0..state.row.cells.len() {
                    // Use the column's num field to determine the correct slot position
                    let att_idx = (state.tgts[i].num - 1) as usize; // Column num is 1-based, convert to 0-based index
                    let cell = state.row.cells.get_unchecked_mut(i);
                    match cell.take() {
                        Some(cell) => {
                            state.values[att_idx] = match cell.into_datum() {
                                Some(datum) => datum,
                                None => {
                                    pgrx::warning!("Failed to convert cell to datum at index {}", att_idx);
                                    pg_sys::Datum::from(0)
                                }
                            };
                            state.nulls[att_idx] = false;
                        }
                        None => {
                            state.nulls[att_idx] = true;
                        }
                    }
                }

                // Clear the slot before setting new values
                pg_sys::ExecClearTuple(slot);
                
                (*slot).tts_values = state.values.as_mut_ptr();
                (*slot).tts_isnull = state.nulls.as_mut_ptr();
                
                
                // For aggregate operations, check if we need to modify the slot's tuple descriptor
                // to match the aggregate result types instead of the original table types
                let scan_node = (*node).ss.ps.plan as *mut pg_sys::ForeignScan;
                
                // Check if this is actually an upper path (aggregate/distinct) query by examining fdw_private
                let is_upper_path_query = if !scan_node.is_null() {
                    let fdw_private_list = (*scan_node).fdw_private as *mut pg_sys::List;
                    check_fdw_pushdown_markers(fdw_private_list).is_some()
                } else {
                    false
                };
                
                if is_upper_path_query {
                    // Check if this appears to be an aggregate operation by examining the target list
                    // and if the types don't match between source and target
                    let original_desc = (*slot).tts_tupleDescriptor;
                    let needs_type_adjustment = state.tgts.len() > 0 && 
                        (state.tgts.len() > (*original_desc).natts as usize || // More aggregates than base table columns
                        state.tgts.iter().enumerate().any(|(i, tgt)| {
                            let att_idx = i as i32; // Fixed: use sequential index instead of tgt.num - 1
                            if att_idx >= 0 && att_idx < (*original_desc).natts {
                                let attr = (*original_desc).attrs.as_slice((*original_desc).natts as usize)[att_idx as usize];
                                attr.atttypid != tgt.type_oid
                            } else {
                                true // Column index exceeds base table columns, need adjustment
                            }
                        }));
                    
                    if needs_type_adjustment {
                        // Create a new tuple descriptor that matches the aggregate result types
                        let new_desc = pg_sys::CreateTemplateTupleDesc(state.tgts.len() as i32);
                        
                        for (i, tgt) in state.tgts.iter().enumerate() {
                            let attr_name = match std::ffi::CString::new(tgt.name.clone()) {
                                Ok(name) => name,
                                Err(_) => {
                                    pgrx::error!("Failed to create attribute name for column {}", tgt.name);
                                }
                            };
                            pg_sys::TupleDescInitEntry(
                                new_desc,
                                (i + 1) as i16,
                                attr_name.as_ptr(),
                                tgt.type_oid,
                                -1,    // typmod
                                0      // attdim
                            );
                        }
                        
                        // Replace the slot's tuple descriptor
                        (*slot).tts_tupleDescriptor = new_desc;
                        (*slot).tts_nvalid = 0; // Reset validation state
                    }
                }
                
                pg_sys::ExecStoreVirtualTuple(slot);
            });
        }

        slot
    }
}

#[pg_guard]
pub(super) extern "C-unwind" fn re_scan_foreign_scan<
    E: Into<ErrorReport>,
    W: ForeignDataWrapper<E>,
>(
    node: *mut pg_sys::ForeignScanState,
) {
    debug2!("---> re_scan_foreign_scan");
    unsafe {
        let fdw_state = (*node).fdw_state as *mut FdwState<E, W>;
        if !fdw_state.is_null() {
            let mut state = PgBox::<FdwState<E, W>>::from_pg(fdw_state);
            state.re_scan().report_unwrap();
        }
    }
}

#[pg_guard]
pub(super) extern "C-unwind" fn end_foreign_scan<E: Into<ErrorReport>, W: ForeignDataWrapper<E>>(
    node: *mut pg_sys::ForeignScanState,
) {
    debug2!("---> end_foreign_scan");
    unsafe {
        let fdw_state = (*node).fdw_state as *mut FdwState<E, W>;
        if fdw_state.is_null() {
            return;
        }

        // the scan state is actually not allocated by PG, but we use 'from_pg()'
        // here just to tell PgBox don't free the state, instead we will handle
        // drop the state by ourselves
        let mut state = PgBox::<FdwState<E, W>>::from_pg(fdw_state);
        state.end_scan().report_unwrap();

        // remove the allocated memory context
        memctx::delete_wrappers_memctx(state.tmp_ctx);
        state.tmp_ctx = ptr::null::<MemoryContextData>() as _;

        (*node).fdw_state = ptr::null::<FdwState<E, W>>() as _;

        // drop the scan state, so the fdw instance can be dropped too
        let boxed_fdw_state = Box::from_raw(fdw_state);
        drop(boxed_fdw_state);
    }
}

/// Extract limit for upper relations (aggregates)
/// Unlike regular scans, we want to push down LIMIT for aggregate queries to BigQuery
unsafe fn extract_limit_for_upper_relation(node: *mut pg_sys::ForeignScanState) -> Option<Limit> {
    if node.is_null() {
        return None;
    }
    
    // Get the parent plan node from planstate
    let planstate = &(*node).ss.ps;
    let parent_plan = planstate.state;
    if parent_plan.is_null() {
        return None;
    }
    
    // Navigate through the estate to find limit information
    let estate = parent_plan;
    let plan_tree = (*estate).es_plannedstmt;
    if plan_tree.is_null() {
        return None;  
    }
    
    let top_plan = (*plan_tree).planTree;
    if top_plan.is_null() {
        return None;
    }
    
    // Check if the top plan is a Limit node
    if pgrx::is_a(top_plan as *mut pg_sys::Node, pg_sys::NodeTag::T_Limit) {
        let limit_plan = top_plan as *mut pg_sys::Limit;
        let mut limit = Limit::default();
        
        // Extract count
        let limit_count = (*limit_plan).limitCount;
        if !limit_count.is_null() && pgrx::is_a(limit_count as *mut pg_sys::Node, pg_sys::NodeTag::T_Const) {
            let const_node = limit_count as *mut pg_sys::Const;
            if let Some(count) = i64::from_polymorphic_datum(
                (*const_node).constvalue,
                (*const_node).constisnull,
                (*const_node).consttype,
            ) {
                limit.count = count;
            } else {
                return None;
            }
        } else {
            return None;
        }
        
        // Extract offset
        let limit_offset = (*limit_plan).limitOffset;
        if !limit_offset.is_null() && pgrx::is_a(limit_offset as *mut pg_sys::Node, pg_sys::NodeTag::T_Const) {
            let const_node = limit_offset as *mut pg_sys::Const;
            if let Some(offset) = i64::from_polymorphic_datum(
                (*const_node).constvalue,
                (*const_node).constisnull,
                (*const_node).consttype,
            ) {
                limit.offset = offset;
            }
        }
        
        return Some(limit);
    }
    
    None
}
