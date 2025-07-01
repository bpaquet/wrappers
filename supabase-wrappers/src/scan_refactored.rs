// This is the properly refactored version of begin_foreign_scan that maintains correct behavior

use pgrx::pg_sys;
use pgrx::*;
use std::ptr;
use std::collections::HashSet;
use crate::memctx;
use crate::interface::ForeignDataWrapper;
use crate::options::options_to_hashmap;
use crate::polyfill;
use crate::Column;
use crate::FdwState;
use crate::Qual;
use crate::Value;
use crate::Cell;
use crate::utils::report_error;
use pgrx::pg_sys::panic::ErrorReport;

// Constants
const DISTINCT_OPERATION_MARKER: i32 = 2;
const AGGREGATE_PUSHDOWN_MARKER: &str = "AGGREGATE_PUSHDOWN";

// Check if fdw_private contains pushdown markers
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
unsafe fn setup_aggregate_scan<E: Into<ErrorReport>, W: ForeignDataWrapper<E>>(
    state: &mut FdwState<E, W>,
    fdw_private_list: *mut pg_sys::List,
    foreign_table_id: u32,
) {
    let mut ordered_aggregates: Vec<(String, String, pg_sys::Oid)> = Vec::new();
    let mut seen_aggregates: HashSet<String> = HashSet::new();
    let mut group_by_columns: Vec<String> = Vec::new();
    
    // Collect aggregates from original target list
    let ftable = pg_sys::GetForeignTable(foreign_table_id.into());
    if !ftable.is_null() && pg_sys::list_length(fdw_private_list) >= 3 {
        let original_tlist_ptr = pg_sys::list_nth(fdw_private_list, 2);
        let original_tlist = original_tlist_ptr as *mut pg_sys::List;
        
        if !original_tlist.is_null() {
            let rel = pg_sys::relation_open((*ftable).relid, pg_sys::AccessShareLock as i32);
            let list_length = pg_sys::list_length(original_tlist);
            
            // Collect aggregates preserving order
            for i in 0..list_length {
                let target_entry_ptr = pg_sys::list_nth(original_tlist, i as i32);
                let target_entry = target_entry_ptr as *mut pg_sys::TargetEntry;
                if !target_entry.is_null() && !(*target_entry).resjunk {
                    let expr = (*target_entry).expr;
                    if !expr.is_null() {
                        let relid = Some((*ftable).relid);
                        collect_aggregates_in_order_with_relation(
                            expr, 
                            &mut ordered_aggregates, 
                            &mut seen_aggregates, 
                            relid
                        );
                    }
                }
            }
            
            // Collect GROUP BY columns
            collect_group_by_columns(
                original_tlist,
                rel,
                &mut group_by_columns,
                foreign_table_id
            );
            
            pg_sys::relation_close(rel, pg_sys::AccessShareLock as i32);
        }
    }
    
    // Setup state columns for aggregates
    setup_aggregate_state_columns(
        state,
        &ordered_aggregates,
        &group_by_columns,
        foreign_table_id
    );
}

// Setup the state columns for aggregate operations
unsafe fn setup_aggregate_state_columns<E: Into<ErrorReport>, W: ForeignDataWrapper<E>>(
    state: &mut FdwState<E, W>,
    ordered_aggregates: &Vec<(String, String, pg_sys::Oid)>,
    group_by_columns: &Vec<String>,
    foreign_table_id: u32,
) {
    let mut tgts = Vec::new();
    
    // Store aggregate metadata in options
    if !ordered_aggregates.is_empty() {
        let functions_str = ordered_aggregates.iter()
            .map(|(f, _, _)| f.clone())
            .collect::<Vec<_>>()
            .join(",");
        let columns_str = ordered_aggregates.iter()
            .map(|(_, c, _)| c.clone())
            .collect::<Vec<_>>()
            .join(",");
            
        state.opts.insert("__aggregate_functions".to_string(), functions_str);
        state.opts.insert("__aggregate_columns".to_string(), columns_str);
        
        // Keep backwards compatibility
        state.opts.insert("__aggregate_function".to_string(), ordered_aggregates[0].0.clone());
        state.opts.insert("__aggregate_column".to_string(), ordered_aggregates[0].1.clone());
    }
    
    // Add GROUP BY information
    if !group_by_columns.is_empty() {
        let group_by_str = group_by_columns.join(",");
        state.opts.insert("__group_by_columns".to_string(), group_by_str);
    }
    
    // IMPORTANT: Add aggregate columns with the COLUMN NAME, not the expression
    // The BigQuery FDW's extract_row accesses by index, so names don't matter for lookup
    // but they need to be the column names for the SQL generation
    for (_func_name, column_name, aggtype) in ordered_aggregates.iter() {
        tgts.push(Column {
            name: column_name.clone(),  // Use column name, not expression
            type_oid: *aggtype,
            num: tgts.len() + 1,
        });
    }
    
    // Add GROUP BY columns
    for group_col in group_by_columns {
        let type_oid = get_column_type_for_group_by(foreign_table_id, group_col);
        
        tgts.push(Column {
            name: group_col.clone(),
            type_oid,
            num: tgts.len() + 1,
        });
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
}

// Get column type for GROUP BY column
unsafe fn get_column_type_for_group_by(
    foreign_table_id: u32,
    column_name: &str,
) -> pg_sys::Oid {
    let ftable = pg_sys::GetForeignTable(foreign_table_id.into());
    if !ftable.is_null() {
        let relid = (*ftable).relid;
        if let Some(attno) = get_attno_from_column_name(relid, column_name) {
            return get_column_type_from_relation(relid, attno);
        }
    }
    pg_sys::TEXTOID // Fallback to text
}

// Collect GROUP BY columns from target list
unsafe fn collect_group_by_columns(
    original_tlist: *mut pg_sys::List,
    rel: *mut pg_sys::RelationData,
    group_by_columns: &mut Vec<String>,
    foreign_table_id: u32,
) {
    let tupdesc = (*rel).rd_att;
    let list_length = pg_sys::list_length(original_tlist);
    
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
                            let attr = attrs_slice[attr_index];
                            let col_name = std::ffi::CStr::from_ptr(attr.attname.data.as_ptr())
                                .to_string_lossy()
                                .to_string();
                            group_by_columns.push(col_name);
                        }
                    }
                }
            }
        }
    }
}

// Setup columns for distinct scan
unsafe fn setup_distinct_scan<E: Into<ErrorReport>, W: ForeignDataWrapper<E>>(
    state: &mut FdwState<E, W>,
    plan: *mut pg_sys::ForeignScan,
    foreign_table_id: u32,
) {
    state.opts.insert("__distinct_marker".to_string(), "true".to_string());
    
    let mut distinct_columns = Vec::new();
    
    // Extract distinct columns from scan target list
    let scan_tlist = (*plan).scan.plan.targetlist;
    if !scan_tlist.is_null() {
        setup_distinct_state_columns(
            state,
            scan_tlist,
            &mut distinct_columns,
            foreign_table_id
        );
    }
    
    // Store distinct columns in options
    if !distinct_columns.is_empty() {
        let columns_str = distinct_columns.iter()
            .map(|c| &c.name)
            .cloned()
            .collect::<Vec<_>>()
            .join(",");
        state.opts.insert("__distinct_columns".to_string(), columns_str);
    }
    
    state.tgts = distinct_columns;
}

// Setup the state columns for distinct operations
unsafe fn setup_distinct_state_columns<E: Into<ErrorReport>, W: ForeignDataWrapper<E>>(
    state: &mut FdwState<E, W>,
    scan_tlist: *mut pg_sys::List,
    distinct_columns: &mut Vec<Column>,
    foreign_table_id: u32,
) {
    let ftable = pg_sys::GetForeignTable(foreign_table_id.into());
    if ftable.is_null() {
        return;
    }
    
    let rel = pg_sys::relation_open((*ftable).relid, pg_sys::AccessShareLock as i32);
    let tupdesc = (*rel).rd_att;
    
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
                    
                    if varattno > 0 && i32::from(varattno) <= (*tupdesc).natts {
                        let attrs_slice = (*tupdesc).attrs.as_slice((*tupdesc).natts as usize);
                        let attr_index = (varattno - 1) as usize;
                        
                        if attr_index < attrs_slice.len() {
                            let attr = attrs_slice[attr_index];
                            let col_name = std::ffi::CStr::from_ptr(attr.attname.data.as_ptr())
                                .to_string_lossy()
                                .to_string();
                            
                            distinct_columns.push(Column {
                                name: col_name,
                                type_oid: attr.atttypid,
                                num: distinct_columns.len() + 1,
                            });
                        }
                    }
                }
            }
        }
    }
    
    pg_sys::relation_close(rel, pg_sys::AccessShareLock as i32);
}

// Handle upper relation scan (aggregate or distinct)
unsafe fn handle_upper_relation_scan<E: Into<ErrorReport>, W: ForeignDataWrapper<E>>(
    node: *mut pg_sys::ForeignScanState,
    eflags: c_int,
    is_aggregate: bool,
    is_distinct: bool,
    foreign_table_id: u32,
    fdw_private_list: *mut pg_sys::List,
) {
    let ctx_name = format!("Wrappers_upper_{}", foreign_table_id);
    let ctx = memctx::create_wrappers_memctx(&ctx_name);
    let mut state = FdwState::<E, W>::new(foreign_table_id.into(), ctx);
    
    PgMemoryContexts::For(state.tmp_ctx).switch_to(|_| {
        let plan = (*node).ss.ps.plan as *mut pg_sys::ForeignScan;
        
        // Extract quals
        extract_quals_for_upper_relation(&mut state, plan, fdw_private_list, is_distinct, foreign_table_id);
        
        // Initialize common fields
        state.sorts = Vec::new();
        state.limit = None;
        
        // Get foreign table options
        let ftable = pg_sys::GetForeignTable(foreign_table_id.into());
        if !ftable.is_null() {
            state.opts = options_to_hashmap((*ftable).options).report_unwrap();
        }
        
        // Setup scan based on type
        if is_aggregate {
            setup_aggregate_scan(&mut state, fdw_private_list, foreign_table_id);
        } else if is_distinct {
            setup_distinct_scan(&mut state, plan, foreign_table_id);
        }
    });
    
    // Begin scan if not EXPLAIN
    if eflags & pg_sys::EXEC_FLAG_EXPLAIN_ONLY as c_int <= 0 {
        state.begin_scan().report_unwrap();
        
        let natts = state.tgts.len();
        state.values.extend_from_slice(&vec![0.into_datum().unwrap(); natts]);
        state.nulls.extend_from_slice(&vec![true; natts]);
    }
    
    (*node).fdw_state = Box::leak(Box::new(state)) as *mut FdwState<E, W> as _;
}

// Main refactored function
#[pg_guard]
pub extern "C-unwind" fn begin_foreign_scan<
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
                .extend_from_slice(&vec![0.into_datum().unwrap(); natts]);
            state.nulls.extend_from_slice(&vec![true; natts]);
        }

        (*node).fdw_state = state.into_pg() as _;
    }
}

// Helper functions that need to be defined or imported:
// - extract_conditions
// - extract_quals_from_restrictinfo  
// - collect_aggregates_in_order_with_relation
// - get_attno_from_column_name
// - get_column_type_from_relation
// - assign_paramenter_value

// Note: These functions would need to be imported from the original module
// or defined here with their full implementations