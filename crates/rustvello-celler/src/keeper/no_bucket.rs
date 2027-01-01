//! Stands for `bucket.rs` in a program that is built without the feature.

use std::sync::Arc;

use rustvello_celler_log::folder::Named;
use rustvello_celler_log::Frame;
use rustvello_celler_repl::{KeeperId, Place};
use rustvello_core::error::RustvelloResult;

use super::decider::Shared;
use super::member::{not_built, Links};
use super::settings::KeeperSettings;

/// There is none.
pub(super) enum BucketPlace {}

impl BucketPlace {
    pub fn check(_: &str) -> RustvelloResult<()> {
        Err(not_built("a bucket as a place", "bucket"))
    }

    pub fn open(
        _: &KeeperSettings,
        _: &Arc<Links>,
        _: &Arc<Shared>,
        address: &str,
    ) -> RustvelloResult<Arc<Self>> {
        Err(not_built(
            &format!("the bucket {address} as a place"),
            "bucket",
        ))
    }

    pub fn address(&self) -> &str {
        match *self {}
    }

    pub fn id(&self) -> Option<KeeperId> {
        match *self {}
    }

    pub fn frame(&self, _: u64, _: Frame) {
        match *self {}
    }

    pub fn look(&self, _: u64, _: u64) {
        match *self {}
    }

    pub fn log(&self, _: u64, _: u64) {
        match *self {}
    }

    pub fn close(&self, _: u64, _: Place, _: u64, _: bool) {
        match *self {}
    }

    pub fn add(&self, _: u64) {
        match *self {}
    }

    pub fn leave(&self) {
        match *self {}
    }

    pub fn put(&self, _: &Named) -> RustvelloResult<()> {
        match *self {}
    }

    pub fn keep(&self, _: u64) {
        match *self {}
    }
}
