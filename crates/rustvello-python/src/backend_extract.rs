//! Backend extraction helpers for `from_backends`.
//!
//! Each function accepts a `&Bound<'_, PyAny>` and tries to downcast it to
//! every known PyO3 backend wrapper, returning the shared `Arc` as a trait
//! object (or concrete manager type). Feature-gated backends are only
//! attempted when the corresponding feature is enabled.

use pyo3::prelude::*;
use std::sync::Arc;

use rustvello_core::broker::Broker;
use rustvello_core::orchestrator::InvocationControlBackend;
use rustvello_core::payload::PayloadManager;
use rustvello_core::state_backend::StateBackend;
use rustvello_core::trigger::TriggerManager;

use crate::broker::PyMemBroker;
use crate::orchestrator::PyMemOrchestrator;
use crate::state_backend::PyMemStateBackend;
use crate::trigger::PyMemTriggerStore;

pub fn extract_orchestrator(obj: &Bound<'_, PyAny>) -> PyResult<Arc<dyn InvocationControlBackend>> {
    if let Ok(r) = obj.extract::<PyRef<'_, PyMemOrchestrator>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn InvocationControlBackend>);
    }
    #[cfg(feature = "sqlite")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::sqlite::PySqliteOrchestrator>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn InvocationControlBackend>);
    }
    #[cfg(feature = "postgres")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::postgres::PyPostgresOrchestrator>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn InvocationControlBackend>);
    }
    #[cfg(feature = "redis")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::redis::PyRedisOrchestrator>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn InvocationControlBackend>);
    }
    #[cfg(feature = "mongodb")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::mongo::PyMongoOrchestrator>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn InvocationControlBackend>);
    }
    #[cfg(feature = "mongodb3")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::mongo3::PyMongo3Orchestrator>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn InvocationControlBackend>);
    }
    #[cfg(feature = "celler")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::celler::PyCellerOrchestrator>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn InvocationControlBackend>);
    }
    Err(pyo3::exceptions::PyTypeError::new_err(
        "unsupported orchestrator backend type",
    ))
}

pub fn extract_state_backend(obj: &Bound<'_, PyAny>) -> PyResult<Arc<dyn StateBackend>> {
    if let Ok(r) = obj.extract::<PyRef<'_, PyMemStateBackend>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn StateBackend>);
    }
    #[cfg(feature = "sqlite")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::sqlite::PySqliteStateBackend>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn StateBackend>);
    }
    #[cfg(feature = "postgres")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::postgres::PyPostgresStateBackend>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn StateBackend>);
    }
    #[cfg(feature = "redis")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::redis::PyRedisStateBackend>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn StateBackend>);
    }
    #[cfg(feature = "mongodb")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::mongo::PyMongoStateBackend>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn StateBackend>);
    }
    #[cfg(feature = "mongodb3")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::mongo3::PyMongo3StateBackend>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn StateBackend>);
    }
    #[cfg(feature = "celler")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::celler::PyCellerStateBackend>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn StateBackend>);
    }
    Err(pyo3::exceptions::PyTypeError::new_err(
        "unsupported state backend type",
    ))
}

pub fn extract_broker(obj: &Bound<'_, PyAny>) -> PyResult<Arc<dyn Broker>> {
    if let Ok(r) = obj.extract::<PyRef<'_, PyMemBroker>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn Broker>);
    }
    #[cfg(feature = "sqlite")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::sqlite::PySqliteBroker>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn Broker>);
    }
    #[cfg(feature = "postgres")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::postgres::PyPostgresBroker>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn Broker>);
    }
    #[cfg(feature = "redis")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::redis::PyRedisBroker>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn Broker>);
    }
    #[cfg(feature = "mongodb")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::mongo::PyMongoBroker>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn Broker>);
    }
    #[cfg(feature = "mongodb3")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::mongo3::PyMongo3Broker>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn Broker>);
    }
    #[cfg(feature = "celler")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::celler::PyCellerBroker>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn Broker>);
    }
    #[cfg(feature = "rabbitmq")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::rabbitmq::PyRabbitmqBroker>>() {
        return Ok(Arc::clone(&r.inner) as Arc<dyn Broker>);
    }
    Err(pyo3::exceptions::PyTypeError::new_err(
        "unsupported broker backend type",
    ))
}

pub fn extract_trigger_manager(obj: &Bound<'_, PyAny>) -> PyResult<TriggerManager> {
    if let Ok(r) = obj.extract::<PyRef<'_, PyMemTriggerStore>>() {
        return Ok(r.manager.clone());
    }
    #[cfg(feature = "sqlite")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::sqlite::PySqliteTriggerStore>>() {
        return Ok(r.manager.clone());
    }
    #[cfg(feature = "postgres")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::postgres::PyPostgresTriggerStore>>() {
        return Ok(r.manager.clone());
    }
    #[cfg(feature = "redis")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::redis::PyRedisTriggerStore>>() {
        return Ok(r.manager.clone());
    }
    #[cfg(feature = "mongodb")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::mongo::PyMongoTriggerStore>>() {
        return Ok(r.manager.clone());
    }
    #[cfg(feature = "mongodb3")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::mongo3::PyMongo3TriggerStore>>() {
        return Ok(r.manager.clone());
    }
    #[cfg(feature = "celler")]
    if let Ok(r) = obj.extract::<PyRef<'_, crate::celler::PyCellerTriggerStore>>() {
        return Ok(r.manager.clone());
    }
    Err(pyo3::exceptions::PyTypeError::new_err(
        "unsupported trigger store backend type",
    ))
}

/// The payload manager of a state backend wrapper: references in its
/// records point into this store, so everything that reads or writes
/// payloads for that state (app, runner, monitor) uses it.
pub fn extract_payloads(state_backend: &Bound<'_, PyAny>) -> PyResult<Arc<PayloadManager>> {
    if let Ok(r) = state_backend.extract::<PyRef<'_, PyMemStateBackend>>() {
        return Ok(Arc::clone(&r.payloads));
    }
    #[cfg(feature = "sqlite")]
    if let Ok(r) = state_backend.extract::<PyRef<'_, crate::sqlite::PySqliteStateBackend>>() {
        return Ok(Arc::clone(&r.payloads));
    }
    #[cfg(feature = "postgres")]
    if let Ok(r) = state_backend.extract::<PyRef<'_, crate::postgres::PyPostgresStateBackend>>() {
        return Ok(Arc::clone(&r.payloads));
    }
    #[cfg(feature = "redis")]
    if let Ok(r) = state_backend.extract::<PyRef<'_, crate::redis::PyRedisStateBackend>>() {
        return Ok(Arc::clone(&r.payloads));
    }
    #[cfg(feature = "mongodb")]
    if let Ok(r) = state_backend.extract::<PyRef<'_, crate::mongo::PyMongoStateBackend>>() {
        return Ok(Arc::clone(&r.payloads));
    }
    #[cfg(feature = "mongodb3")]
    if let Ok(r) = state_backend.extract::<PyRef<'_, crate::mongo3::PyMongo3StateBackend>>() {
        return Ok(Arc::clone(&r.payloads));
    }
    #[cfg(feature = "celler")]
    if let Ok(r) = state_backend.extract::<PyRef<'_, crate::celler::PyCellerStateBackend>>() {
        return Ok(Arc::clone(&r.payloads));
    }
    Err(pyo3::exceptions::PyTypeError::new_err(
        "unsupported state backend type",
    ))
}
