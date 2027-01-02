//! Errors over the network: what a caller tells apart in one process it can tell
//! apart across two.

use rustvello_core::error::{InfraErrorKind, RustvelloError};
use rustvello_proto::identifiers::{InvocationId, TaskId};
use rustvello_proto::status::InvocationStatus;
use serde::{Deserialize, Serialize};

/// A [`RustvelloError`] as it travels, with the names of its fields.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum WireError {
    InvocationNotFound {
        invocation_id: InvocationId,
    },
    InvalidStatusTransition {
        invocation_id: InvocationId,
        from_status: InvocationStatus,
        to_status: InvocationStatus,
        allowed_statuses: Vec<InvocationStatus>,
    },
    OwnershipViolation {
        invocation_id: InvocationId,
        from_status: InvocationStatus,
        to_status: InvocationStatus,
        current_owner: String,
        attempted_owner: String,
        reason: String,
    },
    StatusRaceCondition {
        invocation_id: InvocationId,
        previous_status: InvocationStatus,
        expected_status: InvocationStatus,
        actual_status: InvocationStatus,
    },
    InvocationCancelled {
        invocation_id: InvocationId,
    },
    ConcurrencyRetry {
        task_id: TaskId,
        reason: String,
    },
    TaskNotFound {
        task_id: TaskId,
    },
    TaskNotRegistered {
        task_id: TaskId,
    },
    PayloadTooLarge {
        what: String,
        size: u64,
        limit: u64,
    },
    PartialSubmission {
        submitted: usize,
        total: usize,
        source: Box<WireError>,
    },
    WorkflowMembershipRequired {
        invocation_id: InvocationId,
    },
    WorkflowRootRequired {
        invocation_id: InvocationId,
        workflow_id: InvocationId,
    },
    WorkflowStepMismatch {
        workflow_id: InvocationId,
        position: u64,
        saved: String,
        asked: String,
    },
    WorkflowAttemptReplaced {
        workflow_id: InvocationId,
    },
    Configuration {
        message: String,
    },
    Serialization {
        message: String,
    },
    NotSupported {
        backend: String,
        method: String,
    },
    Infrastructure {
        kind: String,
        message: String,
    },
    Internal {
        message: String,
    },
}

const KINDS: [InfraErrorKind; 5] = [
    InfraErrorKind::Connection,
    InfraErrorKind::Timeout,
    InfraErrorKind::Query,
    InfraErrorKind::DataCorruption,
    InfraErrorKind::Other,
];

impl From<&RustvelloError> for WireError {
    fn from(error: &RustvelloError) -> Self {
        use RustvelloError as E;
        match error {
            E::InvocationNotFound { invocation_id } => Self::InvocationNotFound {
                invocation_id: invocation_id.clone(),
            },
            E::InvalidStatusTransition {
                invocation_id,
                from_status,
                to_status,
                allowed_statuses,
            } => Self::InvalidStatusTransition {
                invocation_id: invocation_id.clone(),
                from_status: *from_status,
                to_status: *to_status,
                allowed_statuses: allowed_statuses.clone(),
            },
            E::OwnershipViolation {
                invocation_id,
                from_status,
                to_status,
                current_owner,
                attempted_owner,
                reason,
            } => Self::OwnershipViolation {
                invocation_id: invocation_id.clone(),
                from_status: *from_status,
                to_status: *to_status,
                current_owner: current_owner.clone(),
                attempted_owner: attempted_owner.clone(),
                reason: reason.clone(),
            },
            E::StatusRaceCondition {
                invocation_id,
                previous_status,
                expected_status,
                actual_status,
            } => Self::StatusRaceCondition {
                invocation_id: invocation_id.clone(),
                previous_status: *previous_status,
                expected_status: *expected_status,
                actual_status: *actual_status,
            },
            E::InvocationCancelled { invocation_id } => Self::InvocationCancelled {
                invocation_id: invocation_id.clone(),
            },
            E::ConcurrencyRetry { task_id, reason } => Self::ConcurrencyRetry {
                task_id: task_id.clone(),
                reason: reason.clone(),
            },
            E::TaskNotFound { task_id } => Self::TaskNotFound {
                task_id: task_id.clone(),
            },
            E::TaskNotRegistered { task_id } => Self::TaskNotRegistered {
                task_id: task_id.clone(),
            },
            E::PayloadTooLarge { what, size, limit } => Self::PayloadTooLarge {
                what: what.clone(),
                size: *size,
                limit: *limit,
            },
            E::PartialSubmission {
                submitted,
                total,
                source,
            } => Self::PartialSubmission {
                submitted: *submitted,
                total: *total,
                source: Box::new(Self::from(&**source)),
            },
            E::WorkflowMembershipRequired { invocation_id } => Self::WorkflowMembershipRequired {
                invocation_id: invocation_id.clone(),
            },
            E::WorkflowRootRequired {
                invocation_id,
                workflow_id,
            } => Self::WorkflowRootRequired {
                invocation_id: invocation_id.clone(),
                workflow_id: workflow_id.clone(),
            },
            E::WorkflowStepMismatch {
                workflow_id,
                position,
                saved,
                asked,
            } => Self::WorkflowStepMismatch {
                workflow_id: workflow_id.clone(),
                position: *position,
                saved: saved.clone(),
                asked: asked.clone(),
            },
            E::WorkflowAttemptReplaced { workflow_id } => Self::WorkflowAttemptReplaced {
                workflow_id: workflow_id.clone(),
            },
            E::Configuration { message } => Self::Configuration {
                message: message.clone(),
            },
            E::Serialization { message } => Self::Serialization {
                message: message.clone(),
            },
            E::NotSupported { backend, method } => Self::NotSupported {
                backend: backend.clone(),
                method: method.clone(),
            },
            E::Infrastructure { kind, message, .. } => Self::Infrastructure {
                kind: kind.to_string(),
                message: message.clone(),
            },
            E::Internal { message } => Self::Internal {
                message: message.clone(),
            },
            // The others are made by workers, never by a store.
            other => Self::Internal {
                message: other.to_string(),
            },
        }
    }
}

impl From<WireError> for RustvelloError {
    fn from(error: WireError) -> Self {
        use WireError as W;
        match error {
            W::InvocationNotFound { invocation_id } => Self::InvocationNotFound { invocation_id },
            W::InvalidStatusTransition {
                invocation_id,
                from_status,
                to_status,
                allowed_statuses,
            } => Self::InvalidStatusTransition {
                invocation_id,
                from_status,
                to_status,
                allowed_statuses,
            },
            W::OwnershipViolation {
                invocation_id,
                from_status,
                to_status,
                current_owner,
                attempted_owner,
                reason,
            } => Self::OwnershipViolation {
                invocation_id,
                from_status,
                to_status,
                current_owner,
                attempted_owner,
                reason,
            },
            W::StatusRaceCondition {
                invocation_id,
                previous_status,
                expected_status,
                actual_status,
            } => Self::StatusRaceCondition {
                invocation_id,
                previous_status,
                expected_status,
                actual_status,
            },
            W::InvocationCancelled { invocation_id } => Self::InvocationCancelled { invocation_id },
            W::ConcurrencyRetry { task_id, reason } => Self::ConcurrencyRetry { task_id, reason },
            W::TaskNotFound { task_id } => Self::TaskNotFound { task_id },
            W::TaskNotRegistered { task_id } => Self::TaskNotRegistered { task_id },
            W::PayloadTooLarge { what, size, limit } => Self::PayloadTooLarge { what, size, limit },
            W::PartialSubmission {
                submitted,
                total,
                source,
            } => Self::PartialSubmission {
                submitted,
                total,
                source: Box::new(Self::from(*source)),
            },
            W::WorkflowMembershipRequired { invocation_id } => {
                Self::WorkflowMembershipRequired { invocation_id }
            }
            W::WorkflowRootRequired {
                invocation_id,
                workflow_id,
            } => Self::WorkflowRootRequired {
                invocation_id,
                workflow_id,
            },
            W::WorkflowStepMismatch {
                workflow_id,
                position,
                saved,
                asked,
            } => Self::WorkflowStepMismatch {
                workflow_id,
                position,
                saved,
                asked,
            },
            W::WorkflowAttemptReplaced { workflow_id } => {
                Self::WorkflowAttemptReplaced { workflow_id }
            }
            W::Configuration { message } => Self::Configuration { message },
            W::Serialization { message } => Self::Serialization { message },
            W::NotSupported { backend, method } => Self::NotSupported { backend, method },
            W::Infrastructure { kind, message } => Self::Infrastructure {
                kind: KINDS
                    .into_iter()
                    .find(|known| known.to_string() == kind)
                    .unwrap_or(InfraErrorKind::Other),
                message,
                source: None,
            },
            W::Internal { message } => Self::Internal { message },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_error_keeps_its_meaning_over_the_network() {
        let run = InvocationId::from_string("run-1");
        let (from, to) = (InvocationStatus::Pending, InvocationStatus::Running);
        let mut errors = vec![
            RustvelloError::InvocationNotFound {
                invocation_id: run.clone(),
            },
            RustvelloError::InvalidStatusTransition {
                invocation_id: run.clone(),
                from_status: from,
                to_status: to,
                allowed_statuses: vec![to],
            },
            RustvelloError::OwnershipViolation {
                invocation_id: run.clone(),
                from_status: from,
                to_status: to,
                current_owner: "a".into(),
                attempted_owner: "b".into(),
                reason: "held".into(),
            },
            RustvelloError::StatusRaceCondition {
                invocation_id: run,
                previous_status: from,
                expected_status: from,
                actual_status: to,
            },
            RustvelloError::Configuration {
                message: "wrong".into(),
            },
            RustvelloError::NotSupported {
                backend: "Celler".into(),
                method: "x".into(),
            },
            RustvelloError::Internal {
                message: "bug".into(),
            },
            RustvelloError::PayloadTooLarge {
                what: "a result".into(),
                size: 2,
                limit: 1,
            },
        ];
        errors.extend(KINDS.map(|kind| RustvelloError::Infrastructure {
            kind,
            message: "gone".into(),
            source: None,
        }));
        for error in errors {
            let bytes = crate::call::to_wire(&WireError::from(&error)).unwrap();
            let wire: WireError = crate::call::from_wire(&bytes).unwrap();
            let back = RustvelloError::from(wire);
            assert_eq!(format!("{back:?}"), format!("{error:?}"));
        }
    }
}
