//! Final assembly: `build()` and backend resolution.

use std::sync::Arc;

use cistell_core::Resolver;
use rustvello_core::broker::Broker;
use rustvello_core::broker::{validate_routing, DEFAULT_QUEUE};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::orchestrator::InvocationControlBackend;
use rustvello_core::payload::{PayloadManager, PayloadStore};
use rustvello_core::state_backend::StateBackend;
use rustvello_core::trigger::{TriggerManager, TriggerStore};
use rustvello_proto::config::AppConfig;

use crate::app::{RustvelloApp, TaskEntry};

use super::RustvelloBuilder;

/// All five backend trait objects created from a preset.
struct ResolvedBackends {
    broker: Arc<dyn Broker>,
    orchestrator: Arc<dyn InvocationControlBackend>,
    state_backend: Arc<dyn StateBackend>,
    payload_store: Arc<dyn PayloadStore>,
    trigger_store: Arc<dyn TriggerStore>,
}

impl RustvelloBuilder {
    /// Consume the builder and produce a [`RustvelloApp`].
    ///
    /// Establishes all backend connections (database, Redis, etc.) that were
    /// configured via preset methods like [`.sqlite()`](Self::sqlite),
    /// [`.redis()`](Self::redis), or [`.postgres()`](Self::postgres).
    ///
    /// If no backends were explicitly provided, falls back to:
    /// - In-memory backends (when the `mem` feature is enabled)
    /// - Error otherwise
    ///
    /// If `auto_discover_tasks()` was called, all tasks registered via
    /// `#[rustvello::task]` are automatically added to the registry.
    /// Additionally, any task modules added via `task_module()` are
    /// registered.
    pub async fn build(mut self) -> RustvelloResult<RustvelloApp> {
        // -----------------------------------------------------------------------
        // Resolve AppConfig via cistell (programmatic > [env >] file > pyproject > defaults)
        // -----------------------------------------------------------------------
        let mut config: AppConfig = {
            let mut builder = Resolver::builder().add_source(self.programmatic.clone());

            if self.use_env {
                builder = builder.env();
            }

            for path in &self.file_paths {
                builder = builder
                    .file(path)
                    .map_err(|e| RustvelloError::Configuration {
                        message: e.to_string(),
                    })?;
            }

            builder = builder.pyproject_toml("rustvello", "app").map_err(|e| {
                RustvelloError::Configuration {
                    message: e.to_string(),
                }
            })?;

            let resolved = builder.build().resolve::<AppConfig>().map_err(|e| {
                RustvelloError::Configuration {
                    message: e.to_string(),
                }
            })?;

            tracing::info!("Configuration loaded:\n{}", resolved.explain());
            resolved.value
        };

        if !config
            .broker_queues
            .iter()
            .any(|queue| queue == DEFAULT_QUEUE)
        {
            config.broker_queues.insert(0, DEFAULT_QUEUE.to_owned());
        }
        validate_queue_config(&config)?;

        // Validate timing configuration
        if config.heartbeat_interval_seconds == 0 {
            return Err(RustvelloError::Configuration {
                message: "heartbeat_interval_seconds must be > 0".into(),
            });
        }
        if config.recovery_check_interval_seconds == 0 {
            return Err(RustvelloError::Configuration {
                message: "recovery_check_interval_seconds must be > 0".into(),
            });
        }
        config
            .check_heartbeat()
            .map_err(|error| RustvelloError::Configuration {
                message: error.to_string(),
            })?;

        // Materialise the preset (if any) into concrete backend objects.
        let preset_backends = self.resolve_preset().await?;

        // Apply preset backends — individual `.broker()` / `.state_backend()`
        // etc. take precedence over the preset.
        if let Some(pb) = preset_backends {
            if self.broker.is_none() {
                self.broker = Some(pb.broker);
            }
            if self.orchestrator.is_none() {
                self.orchestrator = Some(pb.orchestrator);
            }
            if self.state_backend.is_none() {
                self.state_backend = Some(pb.state_backend);
            }
            if self.payload_store.is_none() {
                self.payload_store = Some(pb.payload_store);
            }
            if self.trigger_store.is_none() {
                self.trigger_store = Some(pb.trigger_store);
            }
        }

        // RabbitMQ overrides only the broker (if configured).
        #[cfg(feature = "rabbitmq")]
        if let Some(ref rmq) = self.rabbitmq_config {
            self.broker = Some(Arc::new(rustvello_rabbitmq::prelude::RabbitMqBroker::new(
                &rmq.uri,
                &rmq.prefix,
            )));
        }

        // Celler for the queue only.
        #[cfg(feature = "celler")]
        if let Some(config) = &self.celler_broker_config {
            self.broker = Some(Arc::new(rustvello_celler::CellerBroker::new(
                open_celler(config).await?,
            )));
        }

        let broker = self.resolve_broker()?;
        let orchestrator = self.resolve_orchestrator()?;
        let state_backend = self.resolve_state_backend()?;
        let payload_store = self.resolve_payload_store()?;
        let payloads = Arc::new(PayloadManager::new(
            payload_store,
            self.payload_config.clone(),
        ));

        let mut app =
            RustvelloApp::with_backends(config, broker, orchestrator, state_backend, payloads);
        app.check_backends()?;
        app.set_task_config_overrides(self.task_config_overrides, self.task_defaults_override);

        // Auto-discover tasks from inventory (compile-time registration)
        if self.auto_discover {
            let mut discovered = 0u32;
            for entry in inventory::iter::<TaskEntry> {
                (entry.register_fn)(app.task_registry_mut())?;
                discovered += 1;
            }
            tracing::info!("Auto-discovered {} tasks via inventory", discovered);
        }

        // Register task modules
        for module in &self.task_modules {
            tracing::info!("Registering task module: {}", module.name());
            module.register(app.task_registry_mut())?;
        }

        // Configure trigger manager if a trigger store was provided
        if let Some(trigger_store) = self.trigger_store {
            app.set_trigger_manager(TriggerManager::new(trigger_store));
        }

        Ok(app)
    }

    // ------------------------------------------------------------------
    // Preset materialisation
    // ------------------------------------------------------------------

    async fn resolve_preset(&self) -> RustvelloResult<Option<ResolvedBackends>> {
        let preset = match self.backend_preset {
            Some(ref p) => p,
            // Without any backend this is `.memory()`, triggers included.
            #[cfg(feature = "mem")]
            None if self.broker.is_none()
                && self.orchestrator.is_none()
                && self.state_backend.is_none() =>
            {
                &super::BackendPreset::Memory
            }
            None => return Ok(None),
        };
        match preset {
            #[cfg(feature = "mem")]
            super::BackendPreset::Memory => {
                let control = rustvello_mem::orchestrator::MemOrchestrator::new();
                let runs = rustvello_mem::state_backend::MemStateBackend::new();
                // The queue looks into these two only if the app uses both of them.
                let uses_both = self.orchestrator.is_none() && self.state_backend.is_none();
                let broker = if uses_both {
                    rustvello_mem::broker::MemBroker::beside(&control, &runs)
                } else {
                    rustvello_mem::broker::MemBroker::new()
                };
                Ok(Some(ResolvedBackends {
                    broker: Arc::new(broker),
                    orchestrator: Arc::new(control),
                    state_backend: Arc::new(runs),
                    payload_store: Arc::new(rustvello_mem::payload_store::MemPayloadStore::new()),
                    trigger_store: Arc::new(rustvello_mem::trigger::MemTriggerStore::new()),
                }))
            }
            #[cfg(feature = "sqlite")]
            super::BackendPreset::Sqlite {
                path,
                app_id,
                options,
            } => {
                let db = Arc::new(rustvello_sqlite::db::Database::open_with_options(
                    path,
                    app_id,
                    options.clone(),
                )?);
                Ok(Some(ResolvedBackends {
                    broker: Arc::new(rustvello_sqlite::broker::SqliteBroker::new(Arc::clone(&db))),
                    orchestrator: Arc::new(
                        rustvello_sqlite::orchestrator::SqliteOrchestrator::new(Arc::clone(&db)),
                    ),
                    state_backend: Arc::new(
                        rustvello_sqlite::state_backend::SqliteStateBackend::new(Arc::clone(&db)),
                    ),
                    payload_store: Arc::new(
                        rustvello_sqlite::payload_store::SqlitePayloadStore::new(Arc::clone(&db)),
                    ),
                    trigger_store: Arc::new(rustvello_sqlite::trigger::SqliteTriggerStore::new(db)),
                }))
            }
            #[cfg(feature = "redis")]
            super::BackendPreset::Redis {
                uri,
                app_id,
                options,
                tls,
            } => {
                let pool = Arc::new(match tls {
                    Some(tls) => rustvello_redis::prelude::RedisPool::new_tls_with_options(
                        uri,
                        app_id,
                        options.clone(),
                        tls.clone(),
                    )?,
                    None => rustvello_redis::prelude::RedisPool::new_with_options(
                        uri,
                        app_id,
                        options.clone(),
                    )?,
                });
                if options.require_durable_server {
                    pool.verify_server_policy().await?;
                }
                Ok(Some(ResolvedBackends {
                    broker: Arc::new(rustvello_redis::prelude::RedisBroker::new(Arc::clone(
                        &pool,
                    ))),
                    orchestrator: Arc::new(rustvello_redis::prelude::RedisOrchestrator::new(
                        Arc::clone(&pool),
                    )),
                    state_backend: Arc::new(rustvello_redis::prelude::RedisStateBackend::new(
                        Arc::clone(&pool),
                    )),
                    payload_store: Arc::new(rustvello_redis::prelude::RedisPayloadStore::new(
                        Arc::clone(&pool),
                    )),
                    trigger_store: Arc::new(rustvello_redis::prelude::RedisTriggerStore::new(pool)),
                }))
            }
            #[cfg(feature = "postgres")]
            super::BackendPreset::Postgres {
                connection_string,
                app_id,
                options,
            } => {
                let db = Arc::new(
                    rustvello_postgres::prelude::Database::connect_with_options(
                        connection_string,
                        app_id,
                        options.clone(),
                    )
                    .await?,
                );
                Ok(Some(ResolvedBackends {
                    broker: Arc::new(rustvello_postgres::prelude::PostgresBroker::new(
                        Arc::clone(&db),
                    )),
                    orchestrator: Arc::new(rustvello_postgres::prelude::PostgresOrchestrator::new(
                        Arc::clone(&db),
                    )),
                    state_backend: Arc::new(
                        rustvello_postgres::prelude::PostgresStateBackend::new(Arc::clone(&db)),
                    ),
                    payload_store: Arc::new(
                        rustvello_postgres::prelude::PostgresPayloadStore::new(Arc::clone(&db)),
                    ),
                    trigger_store: Arc::new(
                        rustvello_postgres::prelude::PostgresTriggerStore::new(db),
                    ),
                }))
            }
            #[cfg(all(feature = "postgres", feature = "tls"))]
            super::BackendPreset::PostgresTls {
                connection_string,
                app_id,
                options,
                tls,
            } => {
                let database = match tls {
                    Some(tls) => {
                        rustvello_postgres::prelude::Database::connect_tls_with_options(
                            connection_string,
                            app_id,
                            options.clone(),
                            tls.clone(),
                        )
                        .await?
                    }
                    None => {
                        rustvello_postgres::prelude::Database::connect_tls_with_pool_size(
                            connection_string,
                            app_id,
                            Some(options.max_pool_size),
                        )
                        .await?
                    }
                };
                let db = Arc::new(database);
                Ok(Some(ResolvedBackends {
                    broker: Arc::new(rustvello_postgres::prelude::PostgresBroker::new(
                        Arc::clone(&db),
                    )),
                    orchestrator: Arc::new(rustvello_postgres::prelude::PostgresOrchestrator::new(
                        Arc::clone(&db),
                    )),
                    state_backend: Arc::new(
                        rustvello_postgres::prelude::PostgresStateBackend::new(Arc::clone(&db)),
                    ),
                    payload_store: Arc::new(
                        rustvello_postgres::prelude::PostgresPayloadStore::new(Arc::clone(&db)),
                    ),
                    trigger_store: Arc::new(
                        rustvello_postgres::prelude::PostgresTriggerStore::new(db),
                    ),
                }))
            }
            #[cfg(feature = "mongodb")]
            super::BackendPreset::MongoDB {
                uri,
                db_name,
                app_id,
            } => {
                let pool = Arc::new(rustvello_mongo::prelude::MongoPool::new(
                    uri, db_name, app_id,
                ));
                // Finds out whether the server has transactions. So a build fails
                // while MongoDB is down.
                pool.connect().await?;
                Ok(Some(ResolvedBackends {
                    broker: Arc::new(rustvello_mongo::prelude::MongoBroker::new(Arc::clone(
                        &pool,
                    ))),
                    orchestrator: Arc::new(rustvello_mongo::prelude::MongoOrchestrator::new(
                        Arc::clone(&pool),
                    )),
                    state_backend: Arc::new(rustvello_mongo::prelude::MongoStateBackend::new(
                        Arc::clone(&pool),
                    )),
                    payload_store: Arc::new(rustvello_mongo::prelude::MongoPayloadStore::new(
                        Arc::clone(&pool),
                    )),
                    trigger_store: Arc::new(rustvello_mongo::prelude::MongoTriggerStore::new(pool)),
                }))
            }
            #[cfg(feature = "mongodb3")]
            super::BackendPreset::Mongo3 {
                uri,
                db_name,
                app_id,
            } => {
                let pool = Arc::new(rustvello_mongo3::prelude::MongoPool::new(
                    uri, db_name, app_id,
                ));
                Ok(Some(ResolvedBackends {
                    broker: Arc::new(rustvello_mongo3::prelude::Mongo3Broker::new(Arc::clone(
                        &pool,
                    ))),
                    orchestrator: Arc::new(rustvello_mongo3::prelude::Mongo3Orchestrator::new(
                        Arc::clone(&pool),
                    )),
                    state_backend: Arc::new(rustvello_mongo3::prelude::Mongo3StateBackend::new(
                        Arc::clone(&pool),
                    )),
                    payload_store: Arc::new(rustvello_mongo3::prelude::Mongo3PayloadStore::new(
                        Arc::clone(&pool),
                    )),
                    trigger_store: Arc::new(rustvello_mongo3::prelude::Mongo3TriggerStore::new(
                        pool,
                    )),
                }))
            }
            #[cfg(feature = "celler")]
            super::BackendPreset::Celler(config) => {
                let link = open_celler(config).await?;
                Ok(Some(ResolvedBackends {
                    broker: Arc::new(rustvello_celler::CellerBroker::new(link.clone())),
                    orchestrator: Arc::new(rustvello_celler::CellerOrchestrator::new(link.clone())),
                    state_backend: Arc::new(rustvello_celler::CellerStateBackend::new(
                        link.clone(),
                    )),
                    payload_store: Arc::new(rustvello_celler::CellerPayloadStore::new(
                        link.clone(),
                    )),
                    trigger_store: Arc::new(rustvello_celler::CellerTriggerStore::new(link)),
                }))
            }
        }
    }

    // ------------------------------------------------------------------
    // Fallback resolution (explicit backend or mem default)
    // ------------------------------------------------------------------

    fn resolve_broker(&self) -> RustvelloResult<Arc<dyn Broker>> {
        if let Some(ref b) = self.broker {
            return Ok(Arc::clone(b));
        }
        #[cfg(feature = "mem")]
        {
            return Ok(Arc::new(rustvello_mem::broker::MemBroker::new()));
        }
        #[allow(unreachable_code)]
        Err(RustvelloError::Configuration {
            message: "no broker configured and no default backend feature enabled".into(),
        })
    }

    fn resolve_orchestrator(&self) -> RustvelloResult<Arc<dyn InvocationControlBackend>> {
        if let Some(ref o) = self.orchestrator {
            return Ok(Arc::clone(o));
        }
        #[cfg(feature = "mem")]
        {
            return Ok(Arc::new(rustvello_mem::orchestrator::MemOrchestrator::new()));
        }
        #[allow(unreachable_code)]
        Err(RustvelloError::Configuration {
            message: "no orchestrator configured and no default backend feature enabled".into(),
        })
    }

    fn resolve_state_backend(&self) -> RustvelloResult<Arc<dyn StateBackend>> {
        if let Some(ref sb) = self.state_backend {
            return Ok(Arc::clone(sb));
        }
        #[cfg(feature = "mem")]
        {
            return Ok(Arc::new(
                rustvello_mem::state_backend::MemStateBackend::new(),
            ));
        }
        #[allow(unreachable_code)]
        Err(RustvelloError::Configuration {
            message: "no state backend configured and no default backend feature enabled".into(),
        })
    }

    fn resolve_payload_store(&self) -> RustvelloResult<Arc<dyn PayloadStore>> {
        if let Some(ref store) = self.payload_store {
            return Ok(Arc::clone(store));
        }
        #[cfg(feature = "mem")]
        {
            return Ok(Arc::new(
                rustvello_mem::payload_store::MemPayloadStore::new(),
            ));
        }
        #[allow(unreachable_code)]
        Err(RustvelloError::Configuration {
            message: "no payload store configured and no default backend feature enabled".into(),
        })
    }
}

#[cfg(feature = "celler")]
async fn open_celler(config: &super::CellerConfig) -> RustvelloResult<rustvello_celler::Link> {
    rustvello_celler::open(&config.url, &config.app_id, config.options.clone()).await
}

fn validate_queue_config(config: &AppConfig) -> RustvelloResult<()> {
    if config.broker_queues.is_empty() {
        return Err(RustvelloError::Configuration {
            message: "broker_queues cannot be empty".to_owned(),
        });
    }
    for queue in config
        .broker_queues
        .iter()
        .chain(config.runner_queues.iter())
    {
        validate_routing(queue, 0.0)?;
    }
    for queues in [&config.broker_queues, &config.runner_queues] {
        let mut unique = std::collections::HashSet::new();
        if queues.iter().any(|queue| !unique.insert(queue)) {
            return Err(RustvelloError::Configuration {
                message: "queue lists cannot contain duplicate names".to_owned(),
            });
        }
    }
    for rule in &config.priority_rules {
        validate_routing(DEFAULT_QUEUE, rule.priority)?;
        if rule.task_id.is_empty() {
            return Err(RustvelloError::Configuration {
                message: "priority rule task_id cannot be empty".to_owned(),
            });
        }
        glob::Pattern::new(&rule.task_id).map_err(|error| RustvelloError::Configuration {
            message: format!("invalid priority rule pattern {:?}: {error}", rule.task_id),
        })?;
    }
    Ok(())
}
