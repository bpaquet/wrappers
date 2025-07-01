//! Helper functions for Wrappers Memory Context management
//!

use pgrx::{
    memcxt::PgMemoryContexts,
    pg_sys::{AsPgCStr, MemoryContext},
    prelude::*,
};

// Wrappers root memory context name
const ROOT_MEMCTX_NAME: &str = "WrappersRootMemCtx";

// search memory context by name under specified MemoryContext
unsafe fn find_memctx_under(name: &str, under: PgMemoryContexts) -> Option<PgMemoryContexts> {
    let mut ctx = (*under.value()).firstchild;
    while !ctx.is_null() {
        if let Ok(ctx_name) = std::ffi::CStr::from_ptr((*ctx).name).to_str() {
            if ctx_name == name {
                return Some(PgMemoryContexts::For(ctx));
            }
        }
        ctx = (*ctx).nextchild;
    }
    None
}

// search for root memory context under CacheMemoryContext, create a new one if not exists
unsafe fn ensure_root_wrappers_memctx() -> PgMemoryContexts {
    find_memctx_under(ROOT_MEMCTX_NAME, PgMemoryContexts::CacheMemoryContext).unwrap_or_else(|| {
        let name = PgMemoryContexts::CacheMemoryContext.pstrdup(ROOT_MEMCTX_NAME);
        let ctx = pg_sys::AllocSetContextCreateExtended(
            PgMemoryContexts::CacheMemoryContext.value(),
            name,
            pg_sys::ALLOCSET_DEFAULT_MINSIZE as usize,
            pg_sys::ALLOCSET_DEFAULT_INITSIZE as usize,
            pg_sys::ALLOCSET_DEFAULT_MAXSIZE as usize,
        );
        PgMemoryContexts::For(ctx)
    })
}

pub(super) unsafe fn create_wrappers_memctx(name: &str) -> MemoryContext {
    let mut root = ensure_root_wrappers_memctx();
    let name = root.switch_to(|_| name.as_pg_cstr());
    pg_sys::AllocSetContextCreateExtended(
        root.value(),
        name,
        pg_sys::ALLOCSET_DEFAULT_MINSIZE as usize,
        pg_sys::ALLOCSET_DEFAULT_INITSIZE as usize,
        pg_sys::ALLOCSET_DEFAULT_MAXSIZE as usize,
    )
}

pub(super) unsafe fn delete_wrappers_memctx(ctx: MemoryContext) {
    if !ctx.is_null() {
        pg_sys::pfree((*ctx).name as _);
        pg_sys::MemoryContextDelete(ctx)
    }
}

/// RAII guard for PostgreSQL memory context switching
/// 
/// Automatically restores the previous memory context when dropped,
/// ensuring memory context switches are exception-safe.
/// 
/// # Example
/// ```ignore
/// let guard = MemoryContextGuard::new(new_context);
/// // Do work in new_context
/// // Previous context automatically restored when guard drops
/// ```
pub struct MemoryContextGuard {
    previous_context: MemoryContext,
}

impl MemoryContextGuard {
    /// Create a new memory context guard and switch to the specified context
    /// 
    /// # Safety
    /// 
    /// The caller must ensure:
    /// - new_context is a valid PostgreSQL memory context
    /// - The memory context will remain valid for the lifetime of the guard
    pub unsafe fn new(new_context: MemoryContext) -> Self {
        let previous_context = pg_sys::CurrentMemoryContext;
        pg_sys::CurrentMemoryContext = new_context;
        
        Self { previous_context }
    }
    
    /// Execute a closure in the specified memory context
    /// 
    /// This is a convenience method that creates a guard, executes the closure,
    /// and ensures the context is restored even if the closure panics.
    /// 
    /// # Safety
    /// 
    /// The caller must ensure new_context is valid for the duration of the closure
    pub unsafe fn with_context<F, R>(new_context: MemoryContext, f: F) -> R
    where
        F: FnOnce() -> R,
    {
        let _guard = Self::new(new_context);
        f()
    }
}

impl Drop for MemoryContextGuard {
    fn drop(&mut self) {
        unsafe {
            pg_sys::CurrentMemoryContext = self.previous_context;
        }
    }
}

