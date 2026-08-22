/*
 * Copyright 2026 Sergey Sokolov
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

//! JNI bridge for the standalone Flink row converter.

use std::collections::HashMap;
use std::ffi::c_void;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use flink_row_core::page;
use flink_row_core::parquet_pipeline::{
    DictionaryPolicy, FillStatus, ParquetRowSink, ParquetRowSource, ReaderOptions, WriterOptions,
};
use flink_row_core::{KernelMode, RowSchema};
use jni::objects::{JClass, JString};
use jni::sys::{jboolean, jint, jlong, jstring, JNI_VERSION_1_8};
use jni::{JNIEnv, JavaVM};

const MAX_PAGE_CAPACITY: usize = 256 * 1024 * 1024;
type BridgeResult<T> = Result<T, String>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HandleKind {
    Reader,
    Writer,
}

enum Resource {
    Reader(ParquetRowSource),
    Writer(ParquetRowSink),
}

struct Entry {
    kind: HandleKind,
    resource: Mutex<Option<Resource>>,
}

static NEXT_HANDLE: AtomicU64 = AtomicU64::new(1);
static REGISTRY: OnceLock<Mutex<HashMap<u64, Arc<Entry>>>> = OnceLock::new();

fn registry() -> &'static Mutex<HashMap<u64, Arc<Entry>>> {
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

fn lock_registry() -> BridgeResult<std::sync::MutexGuard<'static, HashMap<u64, Arc<Entry>>>> {
    registry()
        .lock()
        .map_err(|_| "native handle registry lock is poisoned".into())
}

fn insert(resource: Resource, kind: HandleKind) -> BridgeResult<jlong> {
    let id = NEXT_HANDLE.fetch_add(1, Ordering::Relaxed);
    if id == 0 || id > jlong::MAX as u64 {
        return Err("native handle ID space exhausted".into());
    }
    lock_registry()?.insert(
        id,
        Arc::new(Entry {
            kind,
            resource: Mutex::new(Some(resource)),
        }),
    );
    Ok(id as jlong)
}

fn lookup(handle: jlong, expected: HandleKind) -> BridgeResult<Arc<Entry>> {
    if handle <= 0 {
        return Err(format!("invalid native handle {handle}"));
    }
    let entry = lock_registry()?
        .get(&(handle as u64))
        .cloned()
        .ok_or_else(|| format!("unknown or closed native handle {handle}"))?;
    if entry.kind != expected {
        return Err(format!(
            "native handle {handle} has kind {:?}, expected {:?}",
            entry.kind, expected
        ));
    }
    Ok(entry)
}

fn remove(handle: jlong, expected: HandleKind) -> BridgeResult<Arc<Entry>> {
    if handle <= 0 {
        return Err(format!("invalid native handle {handle}"));
    }
    let mut registry = lock_registry()?;
    let entry = registry
        .get(&(handle as u64))
        .ok_or_else(|| format!("unknown or closed native handle {handle}"))?;
    if entry.kind != expected {
        return Err(format!(
            "native handle {handle} has kind {:?}, expected {:?}",
            entry.kind, expected
        ));
    }
    registry
        .remove(&(handle as u64))
        .ok_or_else(|| format!("unknown or closed native handle {handle}"))
}

fn with_resource<T>(
    entry: &Entry,
    operation: impl FnOnce(&mut Resource) -> BridgeResult<T>,
) -> BridgeResult<T> {
    let mut guard = entry
        .resource
        .lock()
        .map_err(|_| "native handle lock is poisoned".to_string())?;
    operation(
        guard
            .as_mut()
            .ok_or_else(|| "native handle is already closed".to_string())?,
    )
}

fn take_resource(entry: &Entry) -> BridgeResult<Resource> {
    entry
        .resource
        .lock()
        .map_err(|_| "native handle lock is poisoned".to_string())?
        .take()
        .ok_or_else(|| "native handle is already closed".to_string())
}

fn panic_message(panic: Box<dyn std::any::Any + Send>) -> String {
    if let Some(message) = panic.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = panic.downcast_ref::<String>() {
        message.clone()
    } else {
        "unknown Rust panic".into()
    }
}

fn boundary<T: Default>(
    mut env: JNIEnv,
    operation: impl FnOnce(&mut JNIEnv) -> BridgeResult<T>,
) -> T {
    match catch_unwind(AssertUnwindSafe(|| operation(&mut env))) {
        Ok(Ok(value)) => value,
        Ok(Err(message)) => {
            let _ = env.throw_new("java/lang/RuntimeException", message);
            T::default()
        }
        Err(panic) => {
            let _ = env.throw_new(
                "java/lang/RuntimeException",
                format!("panic in flink-row JNI: {}", panic_message(panic)),
            );
            T::default()
        }
    }
}

fn java_string(env: &mut JNIEnv, value: JString) -> BridgeResult<String> {
    env.get_string(&value)
        .map(|text| text.to_string_lossy().into_owned())
        .map_err(|error| format!("invalid Java string: {error}"))
}

fn checked_page_args(address: jlong, capacity: jint) -> BridgeResult<(usize, usize)> {
    if address <= 0 {
        return Err(format!("page address must be positive, got {address}"));
    }
    if capacity < page::PAGE_HEADER_BYTES as jint {
        return Err(format!(
            "page capacity {capacity} is smaller than {}",
            page::PAGE_HEADER_BYTES
        ));
    }
    let capacity = capacity as usize;
    if capacity > MAX_PAGE_CAPACITY {
        return Err(format!(
            "page capacity {capacity} exceeds hard maximum {MAX_PAGE_CAPACITY}"
        ));
    }
    Ok((address as usize, capacity))
}

#[no_mangle]
pub extern "system" fn JNI_OnLoad(_vm: JavaVM, _reserved: *mut c_void) -> jint {
    JNI_VERSION_1_8
}

#[no_mangle]
pub extern "system" fn Java_io_flinkrow_converter_NativeRowCodec_openReaderConfigured(
    env: JNIEnv,
    _class: JClass,
    parquet_path: JString,
    validation: jboolean,
    batch_rows: jint,
    kernel_mode: JString,
) -> jlong {
    boundary(env, |env| {
        if batch_rows <= 0 {
            return Err(format!(
                "reader batch rows must be positive, got {batch_rows}"
            ));
        }
        let path = java_string(env, parquet_path)?;
        let kernel_mode =
            KernelMode::parse(&java_string(env, kernel_mode)?).map_err(|e| e.to_string())?;
        let reader = ParquetRowSource::open_with_options(
            &path,
            validation != 0,
            ReaderOptions {
                batch_rows: batch_rows as usize,
                kernel_mode,
            },
        )
        .map_err(|e| e.to_string())?;
        insert(Resource::Reader(reader), HandleKind::Reader)
    })
}

#[no_mangle]
pub extern "system" fn Java_io_flinkrow_converter_NativeRowCodec_readerSchemaDescriptor(
    env: JNIEnv,
    _class: JClass,
    handle: jlong,
) -> jstring {
    boundary(env, |env| {
        let entry = lookup(handle, HandleKind::Reader)?;
        let descriptor = with_resource(&entry, |resource| match resource {
            Resource::Reader(reader) => Ok(reader.schema_descriptor().to_owned()),
            Resource::Writer(_) => Err("internal reader handle type mismatch".into()),
        })?;
        env.new_string(descriptor)
            .map(|value| value.into_raw())
            .map_err(|error| format!("failed to allocate Java string: {error}"))
    })
}

#[no_mangle]
pub extern "system" fn Java_io_flinkrow_converter_NativeRowCodec_fillRowPage(
    env: JNIEnv,
    _class: JClass,
    handle: jlong,
    address: jlong,
    capacity: jint,
) -> jlong {
    boundary(env, |_env| {
        let (address, capacity) = checked_page_args(address, capacity)?;
        let entry = lookup(handle, HandleKind::Reader)?;
        // SAFETY: Java owns this off-heap RowPage for this synchronous call.
        let page = unsafe { std::slice::from_raw_parts_mut(address as *mut u8, capacity) };
        with_resource(&entry, |resource| match resource {
            Resource::Reader(reader) => match reader.fill_page(page).map_err(|e| e.to_string())? {
                FillStatus::PageReady { used_bytes, .. } => Ok(used_bytes as jlong),
                FillStatus::Eof => Ok(0),
                FillStatus::RowTooLarge { required_bytes } => Ok(-(required_bytes as jlong)),
            },
            Resource::Writer(_) => Err("internal reader handle type mismatch".into()),
        })
    })
}

#[no_mangle]
pub extern "system" fn Java_io_flinkrow_converter_NativeRowCodec_readerChecksum(
    env: JNIEnv,
    _class: JClass,
    handle: jlong,
) -> jlong {
    boundary(env, |_env| {
        let entry = lookup(handle, HandleKind::Reader)?;
        with_resource(&entry, |resource| match resource {
            Resource::Reader(reader) => reader
                .checksum()
                .map(|v| v as jlong)
                .map_err(|e| e.to_string()),
            Resource::Writer(_) => Err("internal reader handle type mismatch".into()),
        })
    })
}

#[no_mangle]
pub extern "system" fn Java_io_flinkrow_converter_NativeRowCodec_readerPayloadBytes(
    env: JNIEnv,
    _class: JClass,
    handle: jlong,
) -> jlong {
    boundary(env, |_env| {
        let entry = lookup(handle, HandleKind::Reader)?;
        with_resource(&entry, |resource| match resource {
            Resource::Reader(reader) => Ok(reader.stats().payload_bytes as jlong),
            Resource::Writer(_) => Err("internal reader handle type mismatch".into()),
        })
    })
}

#[no_mangle]
pub extern "system" fn Java_io_flinkrow_converter_NativeRowCodec_closeReader(
    env: JNIEnv,
    _class: JClass,
    handle: jlong,
) {
    boundary(env, |_env| {
        let entry = remove(handle, HandleKind::Reader)?;
        match take_resource(&entry)? {
            Resource::Reader(_) => Ok(()),
            Resource::Writer(_) => Err("internal reader handle type mismatch".into()),
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_io_flinkrow_converter_NativeRowCodec_openWriterConfigured(
    env: JNIEnv,
    _class: JClass,
    parquet_path: JString,
    schema_descriptor: JString,
    validation: jboolean,
    batch_rows: jint,
    max_row_group_rows: jint,
    max_row_group_bytes: jlong,
    dictionary_policy: JString,
    kernel_mode: JString,
) -> jlong {
    boundary(env, |env| {
        if batch_rows <= 0 || max_row_group_rows <= 0 || max_row_group_bytes < 0 {
            return Err(format!(
                "invalid writer options: batchRows={batch_rows}, maxRowGroupRows={max_row_group_rows}, maxRowGroupBytes={max_row_group_bytes}"
            ));
        }
        let path = java_string(env, parquet_path)?;
        let descriptor = java_string(env, schema_descriptor)?;
        let dictionary_policy = DictionaryPolicy::parse(&java_string(env, dictionary_policy)?)
            .map_err(|e| e.to_string())?;
        let kernel_mode =
            KernelMode::parse(&java_string(env, kernel_mode)?).map_err(|e| e.to_string())?;
        let schema = RowSchema::parse_descriptor(&descriptor).map_err(|e| e.to_string())?;
        schema.validate_lineitem().map_err(|e| e.to_string())?;
        let writer = ParquetRowSink::create_with_options(
            &path,
            &schema,
            validation != 0,
            WriterOptions {
                batch_rows: batch_rows as usize,
                max_row_group_rows: max_row_group_rows as usize,
                max_row_group_bytes: max_row_group_bytes as usize,
                dictionary_policy,
                kernel_mode,
            },
        )
        .map_err(|e| e.to_string())?;
        insert(Resource::Writer(writer), HandleKind::Writer)
    })
}

#[no_mangle]
pub extern "system" fn Java_io_flinkrow_converter_NativeRowCodec_writeRowPage(
    env: JNIEnv,
    _class: JClass,
    handle: jlong,
    address: jlong,
    capacity: jint,
    used_bytes: jint,
    row_count: jint,
) {
    boundary(env, |_env| {
        let (address, capacity) = checked_page_args(address, capacity)?;
        if used_bytes < page::PAGE_HEADER_BYTES as jint || used_bytes as usize > capacity {
            return Err(format!(
                "invalid usedBytes {used_bytes} for page capacity {capacity}"
            ));
        }
        if row_count <= 0 {
            return Err(format!("rowCount must be positive, got {row_count}"));
        }
        let entry = lookup(handle, HandleKind::Writer)?;
        // SAFETY: Java owns this allocation for the duration of the call.
        let full_page = unsafe { std::slice::from_raw_parts(address as *const u8, capacity) };
        let info = page::inspect_page(full_page).map_err(|e| e.to_string())?;
        if info.capacity != capacity
            || info.used_bytes != used_bytes as usize
            || info.row_count != row_count as usize
        {
            return Err(format!(
                "page arguments disagree with header: args capacity={capacity}, used={used_bytes}, rows={row_count}; header capacity={}, used={}, rows={}",
                info.capacity, info.used_bytes, info.row_count));
        }
        with_resource(&entry, |resource| match resource {
            Resource::Writer(writer) => writer
                .write_page(&full_page[..used_bytes as usize])
                .map_err(|e| e.to_string()),
            Resource::Reader(_) => Err("internal writer handle type mismatch".into()),
        })
    })
}

#[no_mangle]
pub extern "system" fn Java_io_flinkrow_converter_NativeRowCodec_closeWriter(
    env: JNIEnv,
    _class: JClass,
    handle: jlong,
) -> jlong {
    boundary(env, |_env| {
        let entry = remove(handle, HandleKind::Writer)?;
        match take_resource(&entry)? {
            Resource::Writer(writer) => writer
                .close()
                .map(|stats| stats.checksum.unwrap_or(0) as jlong)
                .map_err(|e| e.to_string()),
            Resource::Reader(_) => Err("internal writer handle type mismatch".into()),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_rejects_wrong_kind_and_double_remove() {
        let id = NEXT_HANDLE.fetch_add(1, Ordering::Relaxed);
        lock_registry().unwrap().insert(
            id,
            Arc::new(Entry {
                kind: HandleKind::Reader,
                resource: Mutex::new(None),
            }),
        );
        assert!(lookup(id as jlong, HandleKind::Writer).is_err());
        assert!(remove(id as jlong, HandleKind::Reader).is_ok());
        assert!(remove(id as jlong, HandleKind::Reader).is_err());
        assert!(lookup(0, HandleKind::Reader).is_err());
    }
}
