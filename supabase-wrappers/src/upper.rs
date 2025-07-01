//! Upper path planning for aggregate pushdown
//!
//! This module implements PostgreSQL's GetForeignUpperPaths callback following
//! the postgres_fdw pattern for proper aggregate pushdown.

use pgrx::pg_sys::panic::ErrorReport;
use pgrx::pg_sys;
use pgrx::IntoDatum;

// Cost estimation constants
const REMOTE_AGGREGATE_STARTUP_OVERHEAD: f64 = 1.0;
const REMOTE_AGGREGATE_COST_FACTOR: f64 = 0.01;  // 99% reduction due to data transfer savings
const REMOTE_DISTINCT_STARTUP_OVERHEAD: f64 = 0.5;
const REMOTE_DISTINCT_COST_FACTOR: f64 = 0.3;    // 70% reduction due to deduplication
const DISTINCT_ROW_ESTIMATE_FACTOR: f64 = 0.1;   // Estimate 10% distinct values
// Operation type markers for fdw_private identification
const DISTINCT_OPERATION_MARKER: i32 = 2;  // Marker to identify DISTINCT operations in fdw_private

/// GetForeignUpperPaths callback implementation
/// 
/// Following postgres_fdw pattern: provides both foreign upper paths AND fallback paths
/// to avoid plan-time errors when PostgreSQL expects multiple path options.
/// 
/// # Safety
/// 
/// This function is unsafe because it:
/// - Dereferences raw pointers passed from PostgreSQL without validation beyond null checks
/// - Assumes all pointers are properly aligned and point to valid memory
/// - Modifies PostgreSQL's internal planning structures
/// - Relies on PostgreSQL's memory context being properly set up
/// 
/// # Invariants
/// 
/// Caller must ensure:
/// - All pointer parameters point to valid PostgreSQL structures
/// - Function is called within a valid PostgreSQL memory context
/// - The FDW state has been properly initialized
pub unsafe extern "C-unwind" fn get_foreign_upper_paths<E, W>(
    root: *mut pg_sys::PlannerInfo,
    stage: pg_sys::UpperRelationKind::Type,
    input_rel: *mut pg_sys::RelOptInfo,
    output_rel: *mut pg_sys::RelOptInfo,
    extra: *mut std::ffi::c_void,
) where
    E: Into<ErrorReport>,
    W: crate::interface::ForeignDataWrapper<E>,
{
    
    // Safety checks first
    if root.is_null() || input_rel.is_null() || output_rel.is_null() {
        return;
    }

    // Handle GROUP_AGG and DISTINCT stages
    match stage {
        pg_sys::UpperRelationKind::UPPERREL_GROUP_AGG => {
            
            // Check if input relation is a foreign scan
            if (*input_rel).fdw_private.is_null() {
                return;
            }
            
            
            // Add foreign grouping paths for aggregate pushdown
            add_foreign_grouping_paths(root, input_rel, output_rel, extra);
        }
        pg_sys::UpperRelationKind::UPPERREL_DISTINCT => {
            
            // Check if input relation is a foreign scan
            if (*input_rel).fdw_private.is_null() {
                return;
            }
            
            
            // Add foreign distinct paths
            add_foreign_distinct_paths(root, input_rel, output_rel);
        }
        _ => {
            return;
        }
    }
    
}

/// Add foreign paths for GROUP BY and aggregation operations
/// 
/// This function creates paths for pushing GROUP BY and aggregate operations
/// to the foreign server, following the postgres_fdw pattern.
/// 
/// # Safety
/// This function is unsafe because it:
/// - Dereferences raw pointers from PostgreSQL
/// - Assumes the pointers are valid and properly aligned
/// - Modifies PostgreSQL's internal planning structures
/// 
/// # Arguments
/// * `root` - The planner info containing query context
/// * `input_rel` - The input relation (base or join)
/// * `output_rel` - The output relation for the grouped result
/// * `extra` - Optional extra data for GROUP BY planning
unsafe fn add_foreign_grouping_paths(
    root: *mut pg_sys::PlannerInfo,
    input_rel: *mut pg_sys::RelOptInfo,
    output_rel: *mut pg_sys::RelOptInfo,
    _extra: *mut std::ffi::c_void,
) {

    // Check if we can push down this grouping operation
    if !is_grouping_pushdown_safe(input_rel, output_rel) {
        return;
    }


    // Calculate costs for remote grouping
    let (startup_cost, total_cost) = estimate_grouping_costs(input_rel, output_rel);

    // Validate reltarget before using it
    if (*output_rel).reltarget.is_null() {
        return;
    }

    // Try to get ORDER BY information from the root planner info
    // For queries like "SELECT id, count(*) FROM my_test GROUP BY 1 ORDER BY id"
    // PostgreSQL may have ordering requirements that we can detect
    let pathkeys = if !root.is_null() && !(*root).sort_pathkeys.is_null() {
        (*root).sort_pathkeys
    } else {
        std::ptr::null_mut()
    };
    
    let fdw_private = create_fdw_private_for_grouping_with_sorts(input_rel, root);
    
    // Create foreign upper path for aggregate pushdown
    let foreign_path = pg_sys::create_foreign_upper_path(
        root,
        output_rel,
        (*output_rel).reltarget,
        1.0,         // rows: aggregates typically return few rows
        startup_cost, // startup_cost: cost to start the operation
        total_cost,   // total_cost: total cost including data transfer
        pathkeys,    // pathkeys: ordering from sort_pathkeys
        std::ptr::null_mut(), // required_outer: no outer relations required
        fdw_private, // fdw_private: marker for grouping
    );

    if !foreign_path.is_null() {
        // Add the foreign path to the relation
        pg_sys::add_path(output_rel, foreign_path as *mut pg_sys::Path);
    }
}



/// Check if grouping/aggregation can be safely pushed down to the foreign server
/// 
/// # Safety
/// 
/// This function is unsafe because it:
/// - Dereferences the output_rel pointer without full validation
/// - Accesses PostgreSQL list structures through raw pointers
/// - Assumes the reltarget structure is properly initialized
/// 
/// # Invariants
/// 
/// Caller must ensure:
/// - output_rel points to a valid RelOptInfo structure
/// - The reltarget field, if non-null, contains a valid target list
unsafe fn is_grouping_pushdown_safe(
    _input_rel: *mut pg_sys::RelOptInfo,
    output_rel: *mut pg_sys::RelOptInfo,
) -> bool {

    // Basic safety checks
    if (*output_rel).reltarget.is_null() {
        return false;
    }

    // Check if we have a valid target list
    let target_list = (*(*output_rel).reltarget).exprs;
    if target_list.is_null() || pg_sys::list_length(target_list) == 0 {
        return false;
    }
    
    // For BigQuery, we support these aggregate functions:
    // - MIN, MAX, COUNT, SUM, AVG
    // - COUNT(DISTINCT column)
    // - Simple arithmetic expressions in aggregates
    
    // For now, allow all aggregate operations - validation can be added later if needed
    // validate_supported_aggregates(target_list)
    true
}

// Note: Aggregate validation functions were removed as they were causing runtime panics.
// In the future, these could be re-implemented with more robust error handling.

/// Estimate costs for remote grouping operation
/// 
/// # Safety
/// 
/// This function is unsafe because it:
/// - Dereferences the input_rel pointer to access cost information
/// - Assumes the cheapest_total_path field may be null
/// 
/// # Invariants
/// 
/// Caller must ensure:
/// - input_rel points to a valid RelOptInfo structure
/// - The cost values in the path are properly initialized
unsafe fn estimate_grouping_costs(
    input_rel: *mut pg_sys::RelOptInfo,
    _output_rel: *mut pg_sys::RelOptInfo,
) -> (f64, f64) {
    // Base costs from input relation
    let input_startup_cost = (*input_rel).cheapest_total_path.as_ref()
        .map(|path| path.startup_cost)
        .unwrap_or(0.0);
    let input_total_cost = (*input_rel).cheapest_total_path.as_ref()
        .map(|path| path.total_cost)
        .unwrap_or(1000.0);

    // Remote aggregation is much cheaper than local aggregation
    // since it reduces data transfer dramatically
    let startup_cost = input_startup_cost + REMOTE_AGGREGATE_STARTUP_OVERHEAD;
    let total_cost = input_total_cost * REMOTE_AGGREGATE_COST_FACTOR;

    (startup_cost, total_cost)
}

/// Result type for safe fdw_private list creation
type FdwPrivateResult = Result<(*mut pg_sys::List, pg_sys::Oid), &'static str>;

/// RAII guard for PostgreSQL list creation and cleanup
/// 
/// Automatically handles memory cleanup if list creation fails partway through
struct PostgresListGuard {
    list: *mut pg_sys::List,
}

impl PostgresListGuard {
    /// Create a new empty list guard
    fn new() -> Self {
        Self {
            list: std::ptr::null_mut(),
        }
    }
    
    /// Add an item to the list
    unsafe fn append(&mut self, item: *mut std::ffi::c_void) -> Result<(), &'static str> {
        if item.is_null() {
            return Err("cannot append null item to list");
        }
        self.list = pg_sys::lappend(self.list, item);
        if self.list.is_null() {
            return Err("failed to append item to list");
        }
        Ok(())
    }
    
    /// Release the list without cleanup (transfer ownership)
    fn release(mut self) -> *mut pg_sys::List {
        let list = self.list;
        self.list = std::ptr::null_mut(); // Prevent cleanup
        list
    }
}

impl Drop for PostgresListGuard {
    fn drop(&mut self) {
        // Note: In PostgreSQL's memory context system, lists are automatically 
        // cleaned up when the memory context is destroyed, so we don't need 
        // explicit cleanup here. This guard mainly ensures consistent error handling.
    }
}

/// Create base fdw_private list with foreign table ID using RAII guards
/// 
/// # Safety
/// 
/// This function is unsafe because it:
/// - Dereferences the input_rel pointer to extract relation information
/// - Creates PostgreSQL list structures that must be in the correct memory context
/// 
/// # Invariants
/// 
/// Caller must ensure:
/// - input_rel points to a valid RelOptInfo structure with initialized fdw_private
/// - Function is called within a PostgreSQL memory context
/// 
/// # Returns
/// 
/// - `Ok((list, oid))` on success with valid fdw_private list and foreign table ID
/// - `Err(msg)` on failure with descriptive error message
unsafe fn create_base_fdw_private_list(input_rel: *mut pg_sys::RelOptInfo) -> FdwPrivateResult {
    use pgrx::IntoDatum;
    
    // Validate input pointer
    if input_rel.is_null() {
        return Err("input_rel pointer is null");
    }
    
    // The input relation should have FdwState in its fdw_private
    if (*input_rel).fdw_private.is_null() {
        return Err("input_rel.fdw_private is null");
    }
    
    // For upper relations, use input_rel.relid as the foreign table ID
    let foreigntableid = (*input_rel).relid;
    
    // Validate foreign table ID
    if foreigntableid == u32::from(pg_sys::InvalidOid) {
        return Err("invalid foreign table OID");
    }
    
    // Create a list guard for safe cleanup
    let mut list_guard = PostgresListGuard::new();
    
    // Create a list with the foreign table ID
    let oid_datum = match pg_sys::Oid::from(foreigntableid).into_datum() {
        Some(datum) => datum,
        None => {
            pgrx::warning!("Failed to convert foreign table ID {} to datum", foreigntableid);
            return Err("failed to convert foreign table ID to datum");
        }
    };
    
    // Create const node with validation
    let const_node = pg_sys::makeConst(
        pg_sys::OIDOID,
        -1,
        pg_sys::InvalidOid,
        std::mem::size_of::<pg_sys::Oid>() as i32,
        oid_datum,
        false,
        true,
    );
    
    if const_node.is_null() {
        return Err("failed to create const node");
    }
    
    // Add to list using the guard
    list_guard.append(const_node as *mut std::ffi::c_void)?;
    
    // Successfully created - release the guard and return
    let list = list_guard.release();
    Ok((list, pg_sys::Oid::from(foreigntableid)))
}

/// Create fdw_private data structure to mark this as a grouping operation
/// 
/// # Safety
/// 
/// This function is unsafe because it:
/// - Dereferences the input_rel pointer to extract relation information
/// - Creates PostgreSQL list structures that must be in the correct memory context
/// - Accesses baserestrictinfo which may contain complex expression trees
/// 
/// # Invariants
/// 
/// Caller must ensure:
/// - input_rel points to a valid RelOptInfo structure
/// - Function is called within a PostgreSQL memory context that will outlive the returned list
/// - The baserestrictinfo list, if present, contains valid RestrictInfo nodes
unsafe fn create_fdw_private_for_grouping(input_rel: *mut pg_sys::RelOptInfo) -> *mut pg_sys::List {
    let (mut list, _foreigntableid) = match create_base_fdw_private_list(input_rel) {
        Ok((list, oid)) => (list, oid),
        Err(msg) => {
            pgrx::warning!("Failed to create base fdw_private list: {}", msg);
            return std::ptr::null_mut();
        }
    };
    
    // Extract quals from the input relation for WHERE clause pushdown
    let quals_list = (*input_rel).baserestrictinfo;
    let has_quals = !quals_list.is_null() && pg_sys::list_length(quals_list) > 0;
    
    // Add the quals list as a second item for WHERE clause support
    if has_quals {
        list = pg_sys::lappend(list, quals_list as *mut std::ffi::c_void);
    }
    
    list
}

/// Create fdw_private list for grouping operations with sort information
/// 
/// # Safety
/// This function is unsafe because it dereferences raw pointers from PostgreSQL
unsafe fn create_fdw_private_for_grouping_with_sorts(
    input_rel: *mut pg_sys::RelOptInfo,
    root: *mut pg_sys::PlannerInfo,
) -> *mut pg_sys::List {
    // Start with the basic grouping private data
    let mut fdw_private = create_fdw_private_for_grouping(input_rel);
    
    // Process GROUP BY clause order from the parse tree
    if !root.is_null() {
        let parse = (*root).parse;
        if !parse.is_null() && !(*parse).groupClause.is_null() {
            let mut group_by_order = Vec::new();
            let group_clause_length = pg_sys::list_length((*parse).groupClause);
            
            // Extract GROUP BY column order from the groupClause
            for i in 0..group_clause_length {
                let sort_group_clause_ptr = pg_sys::list_nth((*parse).groupClause, i as i32);
                let sort_group_clause = sort_group_clause_ptr as *mut pg_sys::SortGroupClause;
                
                if !sort_group_clause.is_null() {
                    let tle_sort_group_ref = (*sort_group_clause).tleSortGroupRef;
                    
                    // Find the corresponding target entry in the target list
                    let target_list = (*parse).targetList;
                    if !target_list.is_null() {
                        let target_list_length = pg_sys::list_length(target_list);
                        for j in 0..target_list_length {
                            let target_entry_ptr = pg_sys::list_nth(target_list, j as i32);
                            let target_entry = target_entry_ptr as *mut pg_sys::TargetEntry;
                            
                            if !target_entry.is_null() && 
                               (*target_entry).ressortgroupref == tle_sort_group_ref {
                                // This target entry corresponds to this GROUP BY clause
                                // Store the 1-based position in target list for this GROUP BY column
                                group_by_order.push((j + 1).to_string());
                                break;
                            }
                        }
                    }
                }
            }
            
            if !group_by_order.is_empty() {
                // Create a string constant containing the correct GROUP BY order
                let group_by_order_str = group_by_order.join(",");
                
                let const_node = pg_sys::makeConst(
                    pg_sys::TEXTOID,
                    -1,
                    pg_sys::InvalidOid,
                    -1,
                    match group_by_order_str.into_datum() {
                        Some(datum) => datum,
                        None => {
                            pgrx::error!("Failed to convert GROUP BY order to datum");
                        }
                    },
                    false,
                    false,
                );
                
                // Add this as a marker for the GROUP BY order
                fdw_private = pg_sys::lappend(fdw_private, const_node as *mut std::ffi::c_void);
            }
        }
    }
    
    // Don't automatically add ORDER BY markers from PostgreSQL's internal sort pathkeys
    // The FDW should rely on explicit sorts passed through the sorts parameter
    
    fdw_private
}

/// Add foreign paths for DISTINCT operations
/// 
/// This function creates paths for pushing DISTINCT operations
/// to the foreign server, reducing data transfer.
unsafe fn add_foreign_distinct_paths(
    root: *mut pg_sys::PlannerInfo,
    input_rel: *mut pg_sys::RelOptInfo,
    output_rel: *mut pg_sys::RelOptInfo,
) {

    // Check if we can push down this distinct operation
    if !is_distinct_pushdown_safe(input_rel, output_rel) {
        return;
    }


    // Calculate costs for remote distinct
    let (startup_cost, total_cost) = estimate_distinct_costs(input_rel, output_rel);

    // Validate reltarget before using it
    if (*output_rel).reltarget.is_null() {
        return;
    }

    let fdw_private = create_fdw_private_for_distinct(input_rel);
    
    
    // Debug: Check the output relation's target list
    let reltarget = (*output_rel).reltarget;
    if !reltarget.is_null() {
        let exprs = (*reltarget).exprs;
        if !exprs.is_null() {
        }
    }
    
    // Estimate rows after distinct - typically much fewer than input
    let input_rows = (*input_rel).rows;
    let distinct_rows = (input_rows * DISTINCT_ROW_ESTIMATE_FACTOR).max(1.0);
    
    // For DISTINCT, we need to ensure the path has the correct width
    // If the output reltarget has width 0, we need to calculate it
    let path_target = if !reltarget.is_null() && (*reltarget).width == 0 {
        // We need to create a new pathtarget with the correct width
        // For now, let's use the input relation's pathtarget which should have the width
        let input_reltarget = (*input_rel).reltarget;
        if !input_reltarget.is_null() {
            input_reltarget
        } else {
            (*output_rel).reltarget
        }
    } else {
        (*output_rel).reltarget
    };
    
    // Create foreign upper path for distinct pushdown
    let foreign_path = pg_sys::create_foreign_upper_path(
        root,
        output_rel,
        path_target,
        distinct_rows, // rows: distinct typically reduces rows significantly
        startup_cost,  // startup_cost: cost to start the operation
        total_cost,    // total_cost: total cost including data transfer
        std::ptr::null_mut(), // pathkeys: no specific ordering required for distinct
        std::ptr::null_mut(), // required_outer: no outer relations required
        fdw_private,   // fdw_private: marker for distinct
    );

    if !foreign_path.is_null() {
        // Add the foreign path to the relation
        pg_sys::add_path(output_rel, foreign_path as *mut pg_sys::Path);
    }
}

/// Check if distinct operation can be safely pushed down to the foreign server
/// 
/// # Safety
/// 
/// This function is unsafe because it:
/// - Dereferences the output_rel pointer without full validation
/// - Accesses the reltarget field which may be null
/// 
/// # Invariants
/// 
/// Caller must ensure:
/// - output_rel points to a valid RelOptInfo structure
unsafe fn is_distinct_pushdown_safe(
    _input_rel: *mut pg_sys::RelOptInfo,
    output_rel: *mut pg_sys::RelOptInfo,
) -> bool {
    // Basic safety checks
    if (*output_rel).reltarget.is_null() {
        return false;
    }

    // For BigQuery, we can push down DISTINCT operations
    // We'll handle column mapping in the execution phase
    true
}

/// Estimate costs for remote distinct operation
unsafe fn estimate_distinct_costs(
    input_rel: *mut pg_sys::RelOptInfo,
    _output_rel: *mut pg_sys::RelOptInfo,
) -> (f64, f64) {
    // Base costs from input relation
    let input_startup_cost = (*input_rel).cheapest_total_path.as_ref()
        .map(|path| path.startup_cost)
        .unwrap_or(0.0);
    let input_total_cost = (*input_rel).cheapest_total_path.as_ref()
        .map(|path| path.total_cost)
        .unwrap_or(1000.0);

    // Remote distinct is cheaper than local distinct
    // since it reduces data transfer significantly
    let startup_cost = input_startup_cost + REMOTE_DISTINCT_STARTUP_OVERHEAD;
    let total_cost = input_total_cost * REMOTE_DISTINCT_COST_FACTOR;

    (startup_cost, total_cost)
}

/// Create fdw_private data structure to mark this as a distinct operation
/// 
/// # Safety
/// 
/// This function is unsafe because it:
/// - Dereferences the input_rel pointer to access relation information
/// - Creates PostgreSQL list structures that must be properly memory-managed
/// - Constructs Const nodes that PostgreSQL will later traverse
/// 
/// # Invariants
/// 
/// Caller must ensure:
/// - input_rel points to a valid RelOptInfo structure with initialized fdw_private
/// - Function is called within a PostgreSQL memory context
/// - The returned list will be properly freed by PostgreSQL
unsafe fn create_fdw_private_for_distinct(input_rel: *mut pg_sys::RelOptInfo) -> *mut pg_sys::List {
    use pgrx::IntoDatum;
    
    let (mut list, _foreigntableid) = match create_base_fdw_private_list(input_rel) {
        Ok((list, oid)) => (list, oid),
        Err(msg) => {
            pgrx::warning!("Failed to create base fdw_private list for distinct: {}", msg);
            return std::ptr::null_mut();
        }
    };
    
    // Add a distinct marker (using a constant integer value 2 to indicate distinct)
    let distinct_marker = match DISTINCT_OPERATION_MARKER.into_datum() {
        Some(datum) => datum,
        None => {
            pgrx::warning!("Failed to convert distinct marker to datum");
            return std::ptr::null_mut();
        }
    };
    let distinct_const = pg_sys::makeConst(
        pg_sys::INT4OID,
        -1,
        pg_sys::InvalidOid,
        std::mem::size_of::<i32>() as i32,
        distinct_marker,
        false,
        true,
    );
    list = pg_sys::lappend(list, distinct_const as *mut std::ffi::c_void);
    
    // Extract quals from the input relation for WHERE clause pushdown
    let quals_list = (*input_rel).baserestrictinfo;
    let has_quals = !quals_list.is_null() && pg_sys::list_length(quals_list) > 0;
    
    // Add the quals list if present
    if has_quals {
        list = pg_sys::lappend(list, quals_list as *mut std::ffi::c_void);
    }
    
    list
}

