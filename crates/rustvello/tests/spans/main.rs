//! Tests of the spans around a run. They have a process of their own: tracing remembers
//! for the whole process whether anybody wants a span, so a test without a subscriber
//! beside them could switch the spans off here. Every test of this program has one.

mod async_task_span;
mod runner_span_tests;
