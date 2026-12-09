//! Commit-Confirm failure scenarios, end to end: REST, Web RPC, reconcile and a
//! native core over an in-memory tunnel. Each prints a timeline. Run with
//! `cargo test -p easytier-web --bin easytier-web commit_confirm_demo -- --ignored --nocapture --test-threads=1`.

use std::{
    future::Future,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use easytier::proto::web::config_status::Phase;
use easytier::{
    common::config::{NetworkConfigExt as _, load_config_from_file},
    instance::factory::{NativeInstanceManager, native_instance_manager},
    web_client::WebClient,
};
use easytier_core::{
    connectivity::protocol::raw::TunnelDialer,
    socket::SocketListener,
    tunnel::{
        Tunnel,
        ring::{RING_TUNNEL_CAP, RingTunnel, create_ring_socket_pair},
    },
};
use tower::ServiceExt as _;

use super::*;
use crate::{
    client_manager::{ClientManager, HeartbeatPolicy},
    db::Db,
    webhook::{
        ManagedNetworkConfig, ValidateTokenRequest, ValidateTokenResponse, WebhookConfig,
        WebhookHandler,
    },
};

const CONFIRM_SECS: u32 = 3;

fn phase(r: &easytier::proto::web::HeartbeatRequest) -> Option<Phase> {
    r.config_status.as_ref().map(|s| s.phase())
}

#[derive(Debug)]
struct Listener(tokio::sync::mpsc::UnboundedReceiver<Box<dyn Tunnel>>);

#[async_trait::async_trait]
impl SocketListener for Listener {
    type Accepted = Box<dyn Tunnel>;
    async fn listen(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    async fn accept(&mut self) -> anyhow::Result<Self::Accepted> {
        self.0
            .recv()
            .await
            .ok_or_else(|| anyhow::anyhow!("test listener closed"))
    }
    fn local_url(&self) -> url::Url {
        "ring://server".parse().unwrap()
    }
}

/// Dials the server unless the network is partitioned.
#[derive(Clone)]
struct Dialer {
    tx: tokio::sync::mpsc::UnboundedSender<Box<dyn Tunnel>>,
    partitioned: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl TunnelDialer for Dialer {
    async fn connect(&self) -> anyhow::Result<Box<dyn Tunnel>> {
        if self.partitioned.load(Ordering::SeqCst) {
            anyhow::bail!("network partitioned");
        }
        let (server, client) = create_ring_socket_pair(RING_TUNNEL_CAP);
        let server = Box::new(RingTunnel::new(
            server,
            Some(easytier::proto::common::TunnelInfo {
                tunnel_type: "ring".to_owned(),
                local_addr: Some("ring://server".parse::<url::Url>().unwrap().into()),
                remote_addr: Some(
                    format!("ring://{}", uuid::Uuid::new_v4())
                        .parse::<url::Url>()
                        .unwrap()
                        .into(),
                ),
                ..Default::default()
            }),
        ));
        self.tx
            .send(server)
            .map_err(|_| anyhow::anyhow!("test listener closed"))?;
        Ok(Box::new(RingTunnel::new(client, None)))
    }
    fn remote_url(&self) -> url::Url {
        "ring://server".parse().unwrap()
    }
}

#[derive(Debug, Default)]
struct Webhook {
    target: std::sync::Mutex<String>,
    last: std::sync::Mutex<Option<serde_json::Value>>,
}

#[async_trait::async_trait]
impl WebhookHandler for Webhook {
    async fn validate_token(
        &self,
        request: &ValidateTokenRequest,
    ) -> anyhow::Result<ValidateTokenResponse> {
        *self.last.lock().unwrap() = Some(serde_json::to_value(request).unwrap());
        Ok(ValidateTokenResponse {
            valid: true,
            pre_approved: true,
            binding_version: 0,
            config_revision: self.target.lock().unwrap().clone(),
        })
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("0.0.0.0:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn net(id: uuid::Uuid, name: &str, port: Option<u16>) -> serde_json::Value {
    let mut c = serde_json::json!({
        "instance_id": id.to_string(),
        "network_name": name, "network_secret": "secret",
        "networking_method": "Standalone", "no_tun": true,
        "disable_ipv6": true, "multi_thread": false,
    });
    if let Some(port) = port {
        c["listener_urls"] = serde_json::json!([format!("tcp://0.0.0.0:{port}")]);
    }
    c
}

struct Lab {
    t0: Instant,
    db: Db,
    user_id: UserIdInDb,
    machine_id: uuid::Uuid,
    manager: Arc<ClientManager>,
    webhook: Arc<Webhook>,
    dialer: Dialer,
    core: Arc<NativeInstanceManager>,
    client: Option<WebClient>,
    config_dir: Option<PathBuf>,
}

impl Lab {
    async fn new(title: &str, config_dir: bool) -> Self {
        println!("\n================ {title} ================");
        let db = Db::memory_db().await;
        let user_id = db.auto_create_user("demo").await.unwrap().id;
        let webhook = Arc::new(Webhook::default());
        let mut manager = ClientManager::new(
            db.clone(),
            None,
            HeartbeatPolicy::from_millis(1_000, 10_000).unwrap(),
            Arc::new(crate::FeatureFlags {
                config_confirm_timeout_secs: CONFIRM_SECS,
                ..Default::default()
            }),
            Arc::new(
                WebhookConfig::new(None, None, None, None, None).with_handler(webhook.clone()),
            ),
        );
        let (tx, listener) = tokio::sync::mpsc::unbounded_channel();
        manager.add_listener(Listener(listener)).await.unwrap();
        let config_dir = config_dir.then(|| {
            let dir = std::env::temp_dir().join(format!("cc-demo-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir).unwrap();
            dir
        });
        Self {
            t0: Instant::now(),
            db,
            user_id,
            machine_id: uuid::Uuid::new_v4(),
            manager: Arc::new(manager),
            webhook,
            dialer: Dialer {
                tx,
                partitioned: Arc::default(),
            },
            core: Arc::new(native_instance_manager().with_config_path(config_dir.clone())),
            client: None,
            config_dir,
        }
    }

    fn log(&self, msg: impl AsRef<str>) {
        println!(
            "[{:>5.1}s] {}",
            self.t0.elapsed().as_secs_f32(),
            msg.as_ref()
        );
    }

    fn connect(&mut self) {
        self.client = Some(WebClient::new(
            self.dialer.clone(),
            "demo",
            self.machine_id,
            "demo-device",
            false,
            self.core.clone(),
            None,
        ));
    }

    /// Kills the core without a chance to persist anything, then starts a new
    /// one from the config dir, as `easytier-core --config-dir` does.
    async fn crash_and_restart(&mut self) {
        self.client = None;
        self.core.retain_network_instances(&[]).await.unwrap();
        let dir = self.config_dir.clone().unwrap();
        self.core = Arc::new(native_instance_manager().with_config_path(Some(dir.clone())));
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|e| e == "toml") {
                let (cfg, control) = load_config_from_file(&path, Some(&dir), true)
                    .await
                    .unwrap();
                self.core.run_network_instance(cfg, control).unwrap();
            }
        }
        self.connect();
    }

    fn dir_listing(&self) -> String {
        let dir = self.config_dir.as_ref().unwrap();
        let mut out = Vec::new();
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let body = std::fs::read_to_string(&path).unwrap();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            let summary = if name.ends_with(".toml") {
                body.lines()
                    .find(|l| l.starts_with("network_name"))
                    .unwrap_or("?")
                    .to_owned()
            } else {
                body
            };
            out.push(format!("{name}: {summary}"));
        }
        out.sort();
        out.join("\n           ")
    }

    async fn heartbeat(&self) -> Option<HeartbeatRequest> {
        self.manager
            .get_session_by_machine_id(self.user_id, &self.machine_id)?
            .get_heartbeat_req()
            .await
    }

    async fn applied(&self) -> Option<String> {
        self.manager
            .get_session_by_machine_id(self.user_id, &self.machine_id)?
            .applied_config_revision()
            .await
    }

    /// One line of what the server knows about the device.
    async fn status(&self) -> String {
        let Some(req) = self.heartbeat().await else {
            return "server: device OFFLINE".to_owned();
        };
        format!(
            "server: online applied={:?} status={} running={} failed={}",
            self.applied().await,
            match &req.config_status {
                Some(s) => format!(
                    "{{rev={:?}, {:?}, reason={:?}, message={:?}}}",
                    s.revision,
                    s.phase(),
                    s.reason,
                    s.message
                ),
                None => "None".to_owned(),
            },
            req.running_network_instances.len(),
            req.failed_network_instances.len(),
        )
    }

    /// `GET /api/v1/machines`, trimmed to the Commit-Confirm fields.
    async fn machines_json(&self) -> String {
        let mut machines = Vec::new();
        for client_url in self.manager.list_machine_by_user_id(self.user_id).await {
            let info = self.manager.get_heartbeat_requests(&client_url).await;
            let item = ListMachineItem {
                client_url: Some(client_url),
                online: info.is_some(),
                last_seen: None,
                info,
                location: None,
                alias: None,
                networks: Vec::new(),
            };
            let mut v = serde_json::to_value(item).unwrap();
            if let Some(info) = v["info"].as_object_mut() {
                info.retain(|k, _| k == "config_status");
            }
            v.as_object_mut()
                .unwrap()
                .retain(|k, _| k == "info" || k == "online");
            machines.push(v);
        }
        serde_json::to_string_pretty(&serde_json::json!({ "machines": machines })).unwrap()
    }

    fn core_name(&self, id: uuid::Uuid) -> Option<String> {
        self.core
            .config(id)
            .and_then(|c| NetworkConfig::new_from_config(&c).ok())
            .and_then(|c| c.network_name)
    }

    fn core_instances(&self) -> String {
        let mut out: Vec<String> = self
            .core
            .instances()
            .iter()
            .map(|i| {
                let name = self.core_name(i.instance_id()).unwrap_or_default();
                match i.latest_error() {
                    Some(e) if !i.is_ready() => format!("{name}(FAILED: {e})"),
                    _ => format!("{name}({:?})", i.state()),
                }
            })
            .collect();
        out.sort();
        format!("core: [{}]", out.join(", "))
    }

    async fn publish(&self, revision: &str, configs: Vec<serde_json::Value>) {
        *self.webhook.target.lock().unwrap() = revision.to_owned();
        let started = Instant::now();
        self.manager
            .reconcile_managed_network_configs(
                self.user_id,
                self.machine_id,
                configs
                    .into_iter()
                    .map(|c| ManagedNetworkConfig {
                        instance_id: c["instance_id"].as_str().unwrap().to_owned(),
                        network_config: c,
                    })
                    .collect(),
                Some(revision.to_owned()),
                None,
            )
            .await
            .unwrap();
        self.log(format!(
            "publish {revision}: call returned in {} ms",
            started.elapsed().as_millis()
        ));
    }

    /// `POST /api/internal/users/{u}/machines/{m}/networks`, a saved direct run.
    async fn direct_run(&self, config: serde_json::Value) -> StatusCode {
        NetworkApi::build_route_internal()
            .with_state(self.manager.clone())
            .oneshot(
                axum::http::Request::post(format!(
                    "/api/internal/users/{}/machines/{}/networks",
                    self.user_id, self.machine_id
                ))
                .header(axum::http::header::CONTENT_TYPE, "application/json")
                .body(axum::body::Body::from(
                    serde_json::json!({"config": config, "save": true}).to_string(),
                ))
                .unwrap(),
            )
            .await
            .unwrap()
            .status()
    }

    async fn retry(&self) -> StatusCode {
        NetworkApi::build_route_internal()
            .with_state(self.manager.clone())
            .oneshot(
                axum::http::Request::post(format!(
                    "/api/internal/users/{}/machines/{}/config-retry",
                    self.user_id, self.machine_id
                ))
                .body(axum::body::Body::empty())
                .unwrap(),
            )
            .await
            .unwrap()
            .status()
    }

    async fn wait<F, Fut>(&self, what: &str, mut condition: F)
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = bool>,
    {
        tokio::time::timeout(Duration::from_secs(30), async {
            while !condition().await {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
    }

    async fn wait_confirmed(&self, revision: &str) {
        self.wait(&format!("{revision} confirmed"), || async {
            self.applied().await.as_deref() == Some(revision)
                && self.heartbeat().await.is_some_and(|r| {
                    phase(&r) != Some(Phase::Pending) && !r.running_network_instances.is_empty()
                })
        })
        .await;
    }

    async fn wait_rolled_back(&self) {
        self.wait("rollback report", || async {
            self.heartbeat()
                .await
                .is_some_and(|r| phase(&r) == Some(Phase::RolledBack))
        })
        .await;
    }

    async fn finish(self) {
        let ids: Vec<_> = self
            .core
            .instances()
            .iter()
            .map(|i| i.instance_id())
            .collect();
        drop(self.client);
        self.core.delete_network_instances(ids).await.unwrap();
        if let Some(dir) = self.config_dir {
            let _ = std::fs::remove_dir_all(dir);
        }
        let _ = self.db;
    }
}

#[tokio::test]
#[ignore = "Commit-Confirm demo"]
async fn s1_startup_failure_then_operator_publishes_a_fix() {
    let mut lab = Lab::new("S1 new config fails to start", false).await;
    let id = uuid::Uuid::new_v4();
    lab.connect();
    lab.publish("rev-1", vec![net(id, "v1", None)]).await;
    lab.wait_confirmed("rev-1").await;
    lab.log(format!("rev-1 confirmed. {}", lab.status().await));

    let busy = std::net::TcpListener::bind("0.0.0.0:0").unwrap();
    let port = busy.local_addr().unwrap().port();
    lab.publish("rev-2", vec![net(id, "v2", Some(port))]).await;
    lab.wait("rev-2 pending", || async {
        lab.heartbeat()
            .await
            .and_then(|r| r.config_status)
            .is_some_and(|s| s.revision == "rev-2")
    })
    .await;
    lab.log(lab.status().await);
    lab.log(lab.core_instances());
    lab.wait_rolled_back().await;
    lab.log(format!("rolled back. {}", lab.status().await));
    lab.log(lab.core_instances());
    lab.log(format!(
        "GET /api/v1/machines:\n{}",
        lab.machines_json().await
    ));

    tokio::time::sleep(Duration::from_secs(3)).await;
    lab.log(format!(
        "3s later, reconcile paused: {}",
        lab.status().await
    ));

    lab.publish("rev-3", vec![net(id, "v3", None)]).await;
    lab.wait_confirmed("rev-3").await;
    lab.log(format!(
        "rev-3 confirmed, no retry needed. {}",
        lab.status().await
    ));
    lab.log(lab.core_instances());
    drop(busy);
    lab.finish().await;
}

#[tokio::test]
#[ignore = "Commit-Confirm demo"]
async fn s2_change_cuts_the_control_plane() {
    let mut lab = Lab::new("S2 new config cuts the core off the web server", false).await;
    let id = uuid::Uuid::new_v4();
    lab.connect();
    lab.publish("rev-1", vec![net(id, "v1", None)]).await;
    lab.wait_confirmed("rev-1").await;
    lab.log(format!("rev-1 confirmed. {}", lab.status().await));

    // The new config takes the control plane down as soon as the core runs it.
    lab.publish("rev-2", vec![net(id, "cuts-control-plane", None)])
        .await;
    lab.wait("rev-2 on core", || async {
        lab.core_name(id).as_deref() == Some("cuts-control-plane")
    })
    .await;
    lab.dialer.partitioned.store(true, Ordering::SeqCst);
    lab.manager
        .disconnect_session_by_machine_id(lab.user_id, &lab.machine_id)
        .await;
    lab.log("core runs rev-2; network to the web server is now cut");
    lab.log(lab.status().await);

    lab.wait("core rolls back alone", || async {
        lab.core_name(id).as_deref() == Some("v1")
    })
    .await;
    lab.log(format!(
        "core restored v1 by itself. {}",
        lab.core_instances()
    ));
    lab.log(lab.status().await);

    tokio::time::sleep(Duration::from_secs(2)).await;
    lab.dialer.partitioned.store(false, Ordering::SeqCst);
    lab.log("network heals");
    lab.wait_rolled_back().await;
    lab.log(format!(
        "core reconnected and reports. {}",
        lab.status().await
    ));
    tokio::time::sleep(Duration::from_secs(2)).await;
    lab.log(format!(
        "2s later, rev-2 not retried: {}",
        lab.status().await
    ));
    lab.log(lab.core_instances());
    lab.finish().await;
}

#[tokio::test]
#[ignore = "Commit-Confirm demo"]
async fn s3_process_crash_before_confirm() {
    let mut lab = Lab::new("S3 core crashes before the change is confirmed", true).await;
    let id = uuid::Uuid::new_v4();
    lab.connect();
    lab.publish("rev-1", vec![net(id, "v1", None)]).await;
    lab.wait_confirmed("rev-1").await;
    lab.wait("rev-1 on disk", || async {
        lab.dir_listing().contains("v1")
    })
    .await;
    lab.log(format!(
        "rev-1 confirmed. config dir:\n           {}",
        lab.dir_listing()
    ));

    lab.publish("rev-2", vec![net(id, "v2", None)]).await;
    lab.wait("rev-2 on core", || async {
        lab.core_name(id).as_deref() == Some("v2")
    })
    .await;
    lab.log(format!(
        "core runs v2 (unconfirmed). config dir:\n           {}",
        lab.dir_listing()
    ));
    lab.crash_and_restart().await;
    lab.log(format!(
        "CRASH + restart from config dir. {}",
        lab.core_instances()
    ));
    lab.wait_rolled_back().await;
    lab.log(format!("reconnected and reports. {}", lab.status().await));
    tokio::time::sleep(Duration::from_secs(2)).await;
    lab.log(format!(
        "2s later, rev-2 not retried: {}",
        lab.status().await
    ));

    lab.log(format!(
        "operator retries: POST config-retry -> {}",
        lab.retry().await
    ));
    lab.wait_confirmed("rev-2").await;
    lab.log(format!(
        "rev-2 retried and confirmed. {}",
        lab.status().await
    ));
    lab.wait("rev-2 on disk", || async {
        lab.dir_listing().contains("v2")
    })
    .await;
    lab.log(format!("config dir:\n           {}", lab.dir_listing()));
    lab.finish().await;
}

#[tokio::test]
#[ignore = "Commit-Confirm demo"]
async fn s4_direct_changes_share_one_window() {
    let mut lab = Lab::new("S4 two direct REST changes land in one window", false).await;
    lab.connect();
    lab.wait("online", || async { lab.heartbeat().await.is_some() })
        .await;
    let (a, b, c) = (
        uuid::Uuid::new_v4(),
        uuid::Uuid::new_v4(),
        uuid::Uuid::new_v4(),
    );
    lab.log(format!(
        "POST network A -> {}",
        lab.direct_run(net(a, "A", None)).await
    ));
    lab.wait("A confirmed", || async {
        lab.heartbeat().await.is_some_and(|r| {
            phase(&r) != Some(Phase::Pending) && r.running_network_instances.len() == 1
        })
    })
    .await;
    lab.log(format!("A confirmed. {}", lab.status().await));

    let busy = std::net::TcpListener::bind("0.0.0.0:0").unwrap();
    let port = busy.local_addr().unwrap().port();
    lab.log(format!(
        "POST network B (good) -> {}",
        lab.direct_run(net(b, "B", None)).await
    ));
    lab.log(format!(
        "POST network C (port taken) -> {}",
        lab.direct_run(net(c, "C", Some(port))).await
    ));
    lab.log(lab.core_instances());
    lab.wait_rolled_back().await;
    lab.log(format!("rolled back. {}", lab.status().await));
    lab.log(lab.core_instances());
    lab.log(format!(
        "operator retries: POST config-retry -> {}",
        lab.retry().await
    ));
    tokio::time::sleep(Duration::from_secs(5)).await;
    lab.log(format!("5s later: {}", lab.status().await));
    lab.log(lab.core_instances());
    drop(busy);
    lab.finish().await;
}

#[tokio::test]
#[ignore = "Commit-Confirm demo"]
async fn s5_restoring_the_last_known_good_also_fails() {
    let mut lab = Lab::new("S5 the LKG cannot come back either", false).await;
    let id = uuid::Uuid::new_v4();
    let p1 = free_port();
    lab.connect();
    lab.publish("rev-1", vec![net(id, "v1", Some(p1))]).await;
    lab.wait_confirmed("rev-1").await;
    lab.log(format!(
        "rev-1 (listens on {p1}) confirmed. {}",
        lab.status().await
    ));

    // rev-2 starts fine but cuts the control plane, so it times out; while
    // it runs, another process takes the port the LKG needs.
    lab.publish("rev-2", vec![net(id, "v2", Some(free_port()))])
        .await;
    lab.wait("rev-2 on core", || async {
        lab.core_name(id).as_deref() == Some("v2")
    })
    .await;
    lab.dialer.partitioned.store(true, Ordering::SeqCst);
    lab.manager
        .disconnect_session_by_machine_id(lab.user_id, &lab.machine_id)
        .await;
    let squatter = std::net::TcpListener::bind(("0.0.0.0", p1)).unwrap();
    lab.log(format!(
        "rev-2 runs, control plane cut; another process now holds {p1}"
    ));
    tokio::time::sleep(Duration::from_secs(5)).await;
    lab.dialer.partitioned.store(false, Ordering::SeqCst);
    lab.log("network heals");
    lab.wait_rolled_back().await;
    lab.wait("restore attempt", || async {
        lab.heartbeat()
            .await
            .is_some_and(|r| !r.failed_network_instances.is_empty())
    })
    .await;
    lab.log(format!("rolled back. {}", lab.status().await));
    lab.log(lab.core_instances());
    drop(squatter);
    lab.finish().await;
}

#[tokio::test]
#[ignore = "Commit-Confirm demo"]
async fn s6_publish_while_offline() {
    let mut lab = Lab::new("S6 publish while the device is offline", false).await;
    let id = uuid::Uuid::new_v4();
    lab.publish("rev-1", vec![net(id, "v1", None)]).await;
    lab.log(format!(
        "{}; persisted target={:?}",
        lab.status().await,
        lab.db
            .get_managed_config_revision((lab.user_id, lab.machine_id))
            .await
            .unwrap()
    ));
    lab.log(format!(
        "GET /api/v1/machines:\n{}",
        lab.machines_json().await
    ));
    tokio::time::sleep(Duration::from_secs(2)).await;
    lab.connect();
    lab.log("device comes online");
    lab.wait_confirmed("rev-1").await;
    lab.log(format!("rev-1 confirmed. {}", lab.status().await));
    lab.finish().await;
}

#[tokio::test]
#[ignore = "Commit-Confirm demo"]
async fn s7_saved_direct_change_fails_on_an_unmanaged_device() {
    let mut lab = Lab::new("S7 saved direct change fails (unmanaged device)", false).await;
    lab.connect();
    lab.wait("online", || async { lab.heartbeat().await.is_some() })
        .await;
    let a = uuid::Uuid::new_v4();
    let busy = std::net::TcpListener::bind("0.0.0.0:0").unwrap();
    let port = busy.local_addr().unwrap().port();
    let status = NetworkApi::build_route_internal()
        .with_state(lab.manager.clone())
        .oneshot(
            axum::http::Request::post(format!(
                "/api/internal/users/{}/machines/{}/networks",
                lab.user_id, lab.machine_id
            ))
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(
                serde_json::json!({"config": net(a, "A", Some(port)), "save": true}).to_string(),
            ))
            .unwrap(),
        )
        .await
        .unwrap()
        .status();
    lab.log(format!(
        "POST network A (port taken, save=true) -> {status}"
    ));
    let mut seen = std::collections::BTreeSet::new();
    for _ in 0..24 {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let req = lab.heartbeat().await.unwrap();
        if let Some(s) = &req.config_status {
            seen.insert(s.revision.clone());
        }
        if phase(&req) == Some(Phase::RolledBack) {
            break;
        }
    }
    lab.log(format!("distinct pending revisions seen: {}", seen.len()));
    lab.log(lab.status().await);
    lab.log(lab.core_instances());
    drop(busy);
    lab.finish().await;
}
