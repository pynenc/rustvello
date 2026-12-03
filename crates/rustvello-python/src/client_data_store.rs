//! PyO3 wrapper for the in-memory keyed store.

use pyo3::prelude::*;
use std::sync::Arc;

use rustvello_core::payload::PayloadManager;
use rustvello_mem::payload_store::MemPayloadStore;

/// In-memory keyed store exposed to Python (pynenc's client data store).
///
/// Values are kept by key, compressed, in a process-local payload store.
/// `min_size_to_cache`, `max_size_to_cache` and `local_cache_size` are
/// accepted for compatibility and have no effect: Rustvello routes large
/// values itself.
#[pyclass(name = "RustMemClientDataStore")]
pub struct PyMemClientDataStore {
    pub(crate) inner: Arc<PayloadManager>,
}

#[pymethods]
impl PyMemClientDataStore {
    #[new]
    #[pyo3(signature = (min_size_to_cache=1024, max_size_to_cache=0, local_cache_size=128, *, max_payload_size=None))]
    fn new(
        min_size_to_cache: usize,
        max_size_to_cache: usize,
        local_cache_size: usize,
        max_payload_size: Option<usize>,
    ) -> Self {
        let _ = (min_size_to_cache, max_size_to_cache, local_cache_size);
        let config = crate::payloads::payload_config(None, max_payload_size);
        Self {
            inner: crate::payloads::manager(MemPayloadStore::new(), config),
        }
    }
}

impl_py_client_data_store!(PyMemClientDataStore);

#[cfg(test)]
mod tests {
    use super::*;
    use pyo3::Python;

    #[test]
    fn store_and_retrieve_by_key() {
        Python::attach(|py| {
            let store = PyMemClientDataStore::new(1024, 0, 128, None);
            store.store(py, "k1", "small").unwrap();
            assert_eq!(store.retrieve(py, "k1").unwrap(), "small");
            let large = "ab".repeat(100_000);
            store.store(py, "k2", &large).unwrap();
            assert_eq!(store.retrieve(py, "k2").unwrap(), large);
        });
    }

    #[test]
    fn missing_key_says_key_not_found() {
        Python::attach(|py| {
            let store = PyMemClientDataStore::new(1024, 0, 128, None);
            let err = store.retrieve(py, "nope").unwrap_err();
            assert!(err.to_string().contains("key not found"), "{err}");
        });
    }

    #[test]
    fn purge_clears_store() {
        Python::attach(|py| {
            let store = PyMemClientDataStore::new(1024, 0, 128, None);
            store.store(py, "k", "value").unwrap();
            store.purge(py).unwrap();
            assert!(store.retrieve(py, "k").is_err());
        });
    }

    #[test]
    fn too_large_value_is_refused() {
        Python::attach(|py| {
            let store = PyMemClientDataStore::new(1024, 0, 128, Some(10));
            let err = store.store(py, "k", "01234567890").unwrap_err();
            assert!(err.is_instance_of::<crate::error::PayloadTooLargeError>(py));
        });
    }
}
