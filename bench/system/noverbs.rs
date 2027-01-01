//! Preloaded into the unmodified upstream programs on a kernel without RDMA.
//! It lists one RDMA device that cannot be opened. The programs skip such a
//! device, and `allow_no_usable_devices` lets them go on without any. An empty
//! list, or the error that libibverbs gives on this kernel, would stop them.
use std::ffi::{c_char, c_int, c_void};
use std::ptr::null_mut;

struct List([*mut c_void; 2]);
unsafe impl Sync for List {}
static DEVICE: u64 = 0;
static LIST: List = List([(&raw const DEVICE).cast_mut().cast(), null_mut()]);

#[unsafe(no_mangle)]
pub unsafe extern "C" fn ibv_get_device_list(count: *mut c_int) -> *const *mut c_void {
    if !count.is_null() {
        unsafe { *count = 1 };
    }
    LIST.0.as_ptr()
}

#[unsafe(no_mangle)]
pub extern "C" fn ibv_free_device_list(_: *const *mut c_void) {}

#[unsafe(no_mangle)]
pub extern "C" fn ibv_get_device_name(_: *mut c_void) -> *const c_char {
    c"none0".as_ptr()
}

#[unsafe(no_mangle)]
pub extern "C" fn ibv_open_device(_: *mut c_void) -> *mut c_void {
    null_mut()
}
