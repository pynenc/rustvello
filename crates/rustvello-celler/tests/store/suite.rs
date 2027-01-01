//! The shared suite of all backends, for each layout of the store.

macro_rules! layout {
    ($name:ident, $store:path) => {
        mod $name {
            use std::sync::Arc;

            use rustvello_celler::{
                CellerBroker, CellerOrchestrator, CellerPayloadStore, CellerStateBackend,
                CellerTriggerStore, Link,
            };
            use rustvello_test_suite::lifecycle::BackendTriple;
            use rustvello_test_suite::purge::PurgeBackends;

            async fn link() -> Link {
                $store().await.link("shop")
            }

            async fn broker() -> CellerBroker {
                CellerBroker::new(link().await)
            }

            async fn control() -> CellerOrchestrator {
                CellerOrchestrator::new(link().await)
            }

            async fn state() -> CellerStateBackend {
                CellerStateBackend::new(link().await)
            }

            async fn triple() -> BackendTriple {
                let link = link().await;
                BackendTriple {
                    broker: Arc::new(CellerBroker::new(link.clone())),
                    orchestrator: Arc::new(CellerOrchestrator::new(link.clone())),
                    state_backend: Arc::new(CellerStateBackend::new(link)),
                }
            }

            async fn for_purge() -> PurgeBackends {
                let link = link().await;
                PurgeBackends {
                    orchestrator: Arc::new(CellerOrchestrator::new(link.clone())),
                    state_backend: Arc::new(CellerStateBackend::new(link.clone())),
                    payload_store: Arc::new(CellerPayloadStore::new(link)),
                }
            }

            async fn two_apps() -> [Link; 2] {
                let store = $store().await;
                [store.link("app_a"), store.link("app_b")]
            }

            mod broker_suite {
                rustvello_test_suite::broker_suite!(super::broker().await);

                #[tokio::test]
                async fn suite_broker_forget_invocation() {
                    let broker = super::broker().await;
                    rustvello_test_suite::broker::test_forget_invocation(&broker).await;
                }
            }

            mod waited_delivery_suite {
                rustvello_test_suite::waited_delivery_suite!(((), super::broker().await));
            }

            mod next_delivery_suite {
                rustvello_test_suite::next_delivery_suite!(((), super::triple().await));
            }

            mod publication_suite {
                rustvello_test_suite::publication_suite!(((), super::triple().await));
            }

            mod orchestrator_suite {
                rustvello_test_suite::orchestrator_suite!(super::control().await);
            }

            mod waiting_suite {
                rustvello_test_suite::waiting_suite!(((), super::control().await));
            }

            mod rate_publication_suite {
                rustvello_test_suite::rate_publication_suite!(((), super::triple().await));
            }

            mod rate_store_suite {
                rustvello_test_suite::rate_store_suite!(((), super::triple().await));
            }

            mod queue_intent_suite {
                rustvello_test_suite::queue_intent_suite!(((), super::triple().await));
            }

            mod state_backend_suite {
                rustvello_test_suite::state_backend_suite!(super::state().await);
            }

            mod join_suite {
                rustvello_test_suite::join_suite!(super::state().await);
            }

            mod trigger_suite {
                use rustvello_celler::CellerTriggerStore;
                rustvello_test_suite::trigger_suite!(CellerTriggerStore::new(super::link().await));
            }

            mod payload_store_suite {
                use rustvello_celler::CellerPayloadStore;
                rustvello_test_suite::payload_store_suite!(CellerPayloadStore::new(
                    super::link().await
                ));
            }

            mod concurrency_suite {
                rustvello_test_suite::concurrency_suite!(super::control().await);
            }

            mod lifecycle_suite {
                rustvello_test_suite::lifecycle_suite!(super::triple().await);
            }

            mod suspension_suite {
                rustvello_test_suite::suspension_suite!(((), super::triple().await));
            }

            mod purge_suite {
                rustvello_test_suite::purge_suite!(super::for_purge().await);
            }

            #[tokio::test]
            async fn suite_isolation_broker() {
                let [a, b] = two_apps().await.map(CellerBroker::new);
                rustvello_test_suite::isolation::test_broker_isolation(&a, &b).await;
            }

            #[tokio::test]
            async fn suite_isolation_orchestrator() {
                let [a, b] = two_apps().await.map(CellerOrchestrator::new);
                rustvello_test_suite::isolation::test_orchestrator_isolation(&a, &b).await;
            }

            #[tokio::test]
            async fn suite_isolation_state_backend() {
                let [a, b] = two_apps().await.map(CellerStateBackend::new);
                rustvello_test_suite::isolation::test_state_backend_isolation(&a, &b).await;
            }

            #[tokio::test]
            async fn suite_isolation_trigger_store() {
                let [a, b] = two_apps().await.map(CellerTriggerStore::new);
                rustvello_test_suite::isolation::test_trigger_store_isolation(&a, &b).await;
            }

            #[tokio::test]
            async fn suite_isolation_payload_store() {
                let [a, b] = two_apps().await.map(CellerPayloadStore::new);
                rustvello_test_suite::isolation::test_payload_store_isolation(&a, &b).await;
            }

            #[tokio::test]
            async fn declared_guarantees_match_ports() {
                let link = link().await;
                rustvello_test_suite::trigger::test_declared_guarantees(
                    &CellerOrchestrator::new(link.clone()),
                    &CellerTriggerStore::new(link),
                );
            }
        }
    };
}

layout!(memory, crate::common::layouts::memory);
layout!(folder, crate::common::layouts::folder);
layout!(network, crate::common::layouts::network);

/// A suite that is added to the shared crate has to run here too.
#[test]
fn every_shared_suite_runs_on_every_layout() {
    let here = include_str!("suite.rs");
    let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/../rustvello-test-suite/src");
    let mut shared = String::new();
    for file in std::fs::read_dir(folder).unwrap() {
        shared.push_str(&std::fs::read_to_string(file.unwrap().path()).unwrap());
    }
    let after = |start: &str| -> Vec<String> {
        shared
            .split(start)
            .skip(1)
            .map(|rest| {
                rest.chars()
                    .take_while(|c| c.is_alphanumeric() || *c == '_')
                    .collect()
            })
            .collect()
    };
    let suites = after("macro_rules! ");
    let mut missing: Vec<String> = suites
        .into_iter()
        .filter(|name| name.ends_with("_suite"))
        // The same tests, for a backend that starts in a container.
        .filter(|name| !name.starts_with("async_"))
        .filter(|name| !here.contains(&format!("rustvello_test_suite::{name}!")))
        .collect();
    let tests = after("pub async fn test_")
        .into_iter()
        .chain(after("pub fn test_"));
    missing.extend(tests.filter(|name| {
        let named = format!("test_{name}");
        shared.matches(&named).count() < 2 && !here.contains(&named)
    }));
    assert!(missing.is_empty(), "not wired: {missing:?}");
}
