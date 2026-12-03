/// Generates the `#[pymethods]` of a Python keyed store (`*ClientDataStore`).
///
/// The target type must have an `inner: Arc<PayloadManager>` field. Values
/// are kept by key in the backend's payload store until a full purge.
///
/// Each backend keeps its own `#[new]` constructor in a separate
/// `#[pymethods]` block. Every method releases the GIL via `py.detach()`.
macro_rules! impl_py_client_data_store {
    ($py_type:ty) => {
        #[pyo3::pymethods]
        impl $py_type {
            /// Store a value by key.
            fn store(&self, py: pyo3::Python<'_>, key: &str, value: &str) -> pyo3::PyResult<()> {
                let mgr = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(mgr.put_keyed(key, value)))
                    .map_err(crate::error::to_py_err)
            }

            /// Retrieve a value by key. A missing key raises an error whose
            /// message contains `key not found`.
            fn retrieve(&self, py: pyo3::Python<'_>, key: &str) -> pyo3::PyResult<String> {
                let mgr = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(mgr.get_keyed(key)))
                    .map_err(crate::error::to_py_err)
            }

            /// Delete every stored value and clear the cache.
            fn purge(&self, py: pyo3::Python<'_>) -> pyo3::PyResult<()> {
                let mgr = std::sync::Arc::clone(&self.inner);
                let rt = crate::runtime::shared_runtime()?;
                py.detach(|| rt.block_on(mgr.purge()))
                    .map_err(crate::error::to_py_err)
            }

            /// Name of the underlying payload store.
            fn backend_name(&self) -> String {
                self.inner.backend_name().to_owned()
            }
        }
    };
}
