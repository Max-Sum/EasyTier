use std::{
    cell::Cell,
    collections::HashSet,
    ffi::{CString, c_char, c_int, c_void},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use easytier::{
    common::{
        MachineIdOptions,
        config::{ConfigLoader as _, TomlConfigLoader, load_config_from_file},
    },
    web_client::{
        WebClient, WebClientConnectOptions, WebClientHooks, parse_config_server_endpoint,
        run_web_client_with_options,
    },
};
use uuid::Uuid;

use crate::{
    data_plane::remove_data_plane_sessions_by_instance_ids,
    error::set_error_msg,
    state::{ffi_context, resolve_instance_id_by_name},
    strings::{c_str_to_string, optional_c_str_to_string},
    types::ConfigServerEventCallback,
};

thread_local! {
    static IN_CONFIG_SERVER_CALLBACK: Cell<bool> = const { Cell::new(false) };
}

static CONFIG_SERVER_CLIENT: once_cell::sync::Lazy<Mutex<Option<ManagedConfigServerClient>>> =
    once_cell::sync::Lazy::new(|| Mutex::new(None));
static CONFIG_SERVER_CLIENT_ACTIVE: once_cell::sync::Lazy<AtomicBool> =
    once_cell::sync::Lazy::new(|| AtomicBool::new(false));
static CONFIG_SERVER_CLIENT_STOPPING: once_cell::sync::Lazy<AtomicBool> =
    once_cell::sync::Lazy::new(|| AtomicBool::new(false));
static LAST_CONFIG_SERVER_CALLBACK_ERROR: once_cell::sync::Lazy<Mutex<Option<String>>> =
    once_cell::sync::Lazy::new(|| Mutex::new(None));

pub(crate) struct ConfigServerCallbackScope;

impl ConfigServerCallbackScope {
    pub(crate) fn enter() -> Self {
        IN_CONFIG_SERVER_CALLBACK.with(|in_callback| in_callback.set(true));
        Self
    }
}

impl Drop for ConfigServerCallbackScope {
    fn drop(&mut self) {
        IN_CONFIG_SERVER_CALLBACK.with(|in_callback| in_callback.set(false));
    }
}

pub fn in_config_server_callback() -> bool {
    IN_CONFIG_SERVER_CALLBACK.with(Cell::get)
}

fn config_server_machine_id_options(machine_id: String) -> MachineIdOptions {
    MachineIdOptions {
        explicit_machine_id: Some(machine_id),
        state_dir: None,
    }
}

pub fn validate_config_server_client_options(
    config_server_url_s: &str,
    machine_id: &str,
) -> Result<(), String> {
    if machine_id.trim().is_empty() {
        return Err("machine_id is empty".to_string());
    }

    parse_config_server_endpoint(config_server_url_s)
        .map(|_| ())
        .map_err(|error| error.to_string())
}

struct ManagedConfigServerClient {
    client: WebClient,
    hooks: Arc<ManagedConfigServerClientHooks>,
}

pub(crate) struct ManagedConfigServerClientHooks {
    pub(crate) instance_ids: Mutex<HashSet<Uuid>>,
    callback_delivery: Mutex<()>,
    stopping: AtomicBool,
    callback: ConfigServerEventCallback,
    user_data: usize,
}

impl ManagedConfigServerClientHooks {
    pub(crate) fn new(callback: ConfigServerEventCallback, user_data: *mut c_void) -> Self {
        Self {
            instance_ids: Mutex::new(HashSet::new()),
            callback_delivery: Mutex::new(()),
            stopping: AtomicBool::new(false),
            callback,
            user_data: user_data as usize,
        }
    }

    #[cfg(test)]
    pub(crate) fn tracked_instance_ids(&self) -> Vec<Uuid> {
        self.instance_ids
            .lock()
            .map(|guard| guard.iter().copied().collect())
            .unwrap_or_default()
    }

    fn remove_tracked_instance_ids(&self, ids: &[Uuid]) -> Result<Vec<Uuid>, String> {
        let mut guard = self.instance_ids.lock().map_err(|err| err.to_string())?;
        Ok(ids
            .iter()
            .filter_map(|id| guard.remove(id).then_some(*id))
            .collect())
    }

    fn validate_instance_name(&self, inst_name: &str, inst_id: Uuid) -> Result<(), String> {
        if let Some(existing_id) =
            resolve_instance_id_by_name(inst_name).map_err(|error| error.to_string())?
            && existing_id != inst_id
        {
            return Err(format!("instance name {} already exists", inst_name));
        }

        Ok(())
    }

    pub(crate) fn start_stopping(&self) -> Vec<Uuid> {
        let _delivery_guard = if in_config_server_callback() {
            None
        } else {
            self.callback_delivery.lock().ok()
        };
        let mut guard = match self.instance_ids.lock() {
            Ok(guard) => guard,
            Err(_) => return Vec::new(),
        };
        self.stopping.store(true, Ordering::Release);
        guard.drain().collect()
    }

    pub(crate) fn note_callback_error(&self, error: String) {
        log::warn!("config server event callback failed: {}", error);
        if let Ok(mut guard) = LAST_CONFIG_SERVER_CALLBACK_ERROR.lock() {
            *guard = Some(error);
        }
    }

    fn emit_event_with_delivery_locked(
        &self,
        event: &str,
        instance_id: Uuid,
    ) -> Result<(), String> {
        if self.stopping.load(Ordering::Acquire) {
            return Ok(());
        }

        let Some(callback) = self.callback else {
            return Ok(());
        };
        let instance_name = ffi_context()
            .manager
            .instance(instance_id)
            .map(|instance| instance.instance_name().to_owned())
            .unwrap_or_default();
        let network_name = ffi_context()
            .manager
            .config(instance_id)
            .map(|config| config.get_network_identity().network_name)
            .unwrap_or_default();
        let event_json = serde_json::json!({
            "event": event,
            "success": true,
            "instance_id": instance_id.to_string(),
            "instance_name": instance_name,
            "network_name": network_name,
            "error": null,
        })
        .to_string();
        let event_json = CString::new(event_json).map_err(|err| err.to_string())?;
        let _callback_scope = ConfigServerCallbackScope::enter();
        unsafe {
            callback(event_json.as_ptr(), self.user_data as *mut c_void);
        }
        Ok(())
    }

    fn emit_event(&self, event: &str, instance_id: Uuid) -> Result<(), String> {
        let _delivery_guard = self
            .callback_delivery
            .lock()
            .map_err(|err| err.to_string())?;
        self.emit_event_with_delivery_locked(event, instance_id)
    }

    fn wait_for_callback_delivery(&self) {
        if in_config_server_callback() {
            return;
        }

        if let Ok(guard) = self.callback_delivery.lock() {
            drop(guard);
        }
    }
}

#[async_trait::async_trait]
impl WebClientHooks for ManagedConfigServerClientHooks {
    fn manages_remote_config_instances(&self) -> bool {
        true
    }

    async fn pre_run_network_instance(&self, cfg: &TomlConfigLoader) -> Result<(), String> {
        if self.stopping.load(Ordering::Acquire) {
            return Err("config server client is stopping".to_string());
        }

        let inst_name = cfg.get_inst_name();
        let inst_id = cfg.get_id();

        self.validate_instance_name(&inst_name, inst_id)
    }

    async fn post_run_network_instance(&self, id: &Uuid) -> Result<(), String> {
        let _delivery_guard = self
            .callback_delivery
            .lock()
            .map_err(|err| err.to_string())?;
        if self.stopping.load(Ordering::Acquire) {
            return Err("config server client is stopping".to_string());
        }
        let Some(inst_name) = ffi_context()
            .manager
            .instance(*id)
            .map(|instance| instance.instance_name().to_owned())
        else {
            return Err(format!("instance {} not found after start", id));
        };

        self.instance_ids
            .lock()
            .map_err(|err| err.to_string())?
            .insert(*id);
        if let Err(error) = self.validate_instance_name(&inst_name, *id) {
            self.remove_tracked_instance_ids(&[*id])?;
            return Err(error);
        }

        remove_data_plane_sessions_by_instance_ids(&[*id]);

        if let Err(err) = self.emit_event_with_delivery_locked("run_network_instance", *id) {
            self.note_callback_error(err);
        }
        Ok(())
    }

    async fn post_remove_network_instances(&self, ids: &[Uuid]) -> Result<(), String> {
        let removed_ids = self.remove_tracked_instance_ids(ids)?;
        remove_data_plane_sessions_by_instance_ids(&removed_ids);

        for id in removed_ids {
            if let Err(err) = self.emit_event("delete_network_instance", id) {
                self.note_callback_error(err);
            }
        }
        Ok(())
    }
}

pub(crate) fn remove_config_server_tracked_instance_ids(ids: &[Uuid]) {
    if ids.is_empty() {
        return;
    }

    if let Ok(guard) = CONFIG_SERVER_CLIENT.lock()
        && let Some(managed) = guard.as_ref()
        && let Err(err) = managed.hooks.remove_tracked_instance_ids(ids)
    {
        log::warn!("failed to remove config server tracked ids: {}", err);
    }
}

pub(crate) fn wait_for_config_server_delivery() {
    let hooks = CONFIG_SERVER_CLIENT
        .lock()
        .ok()
        .and_then(|guard| guard.as_ref().map(|managed| managed.hooks.clone()));
    if let Some(hooks) = hooks {
        hooks.wait_for_callback_delivery();
    }
}

pub(crate) fn last_callback_error() -> Option<String> {
    LAST_CONFIG_SERVER_CALLBACK_ERROR
        .lock()
        .ok()
        .and_then(|guard| guard.clone())
}

pub(crate) fn clear_last_callback_error() {
    if let Ok(mut guard) = LAST_CONFIG_SERVER_CALLBACK_ERROR.lock() {
        *guard = None;
    }
}

#[cfg(feature = "ffi-dataplane")]
pub(crate) fn is_config_server_active_or_stopping() -> bool {
    CONFIG_SERVER_CLIENT_ACTIVE.load(Ordering::Acquire)
        || CONFIG_SERVER_CLIENT_STOPPING.load(Ordering::Acquire)
}

#[cfg(test)]
pub(crate) fn set_active_for_test(active: bool) {
    CONFIG_SERVER_CLIENT_ACTIVE.store(active, Ordering::Release);
}

fn load_cached_config_files(
    config_dir: &Path,
    hooks: &ManagedConfigServerClientHooks,
) -> Vec<Uuid> {
    let entries = match std::fs::read_dir(config_dir) {
        Ok(entries) => entries,
        Err(err) => {
            log::warn!(
                "failed to read config_dir {}: {}",
                config_dir.display(),
                err
            );
            return Vec::new();
        }
    };

    let mut paths: Vec<PathBuf> = entries
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|path| {
            path.is_file() && path.extension() == Some(std::ffi::OsStr::new("toml"))
        })
        .collect();
    paths.sort();

    let dir_buf = config_dir.to_path_buf();
    let mut started = Vec::new();
    for path in paths {
        let loaded = ffi_context().runtime.block_on(load_config_from_file(
            &path,
            Some(&dir_buf),
            true,
        ));
        let (cfg, control) = match loaded {
            Ok(pair) => pair,
            Err(err) => {
                log::warn!(
                    "skipping unreadable cached config {}: {}",
                    path.display(),
                    err
                );
                continue;
            }
        };

        let inst_id = cfg.get_id();
        let inst_name = cfg.get_inst_name();
        if ffi_context().manager.instance(inst_id).is_some() {
            log::warn!(
                "skipping cached config {} because instance {} already exists",
                path.display(),
                inst_id
            );
            continue;
        }
        if let Err(err) = hooks.validate_instance_name(&inst_name, inst_id) {
            log::warn!("skipping cached config {}: {}", path.display(), err);
            continue;
        }
        if let Err(err) = ffi_context().manager.run_network_instance(cfg, control) {
            log::warn!(
                "failed to start cached config {}: {}",
                path.display(),
                err
            );
            continue;
        }
        if let Ok(mut guard) = hooks.instance_ids.lock() {
            guard.insert(inst_id);
        }
        started.push(inst_id);
    }
    started
}

/// # Safety
/// Start the config server client.
///
/// `config_server_url` must be a valid null-terminated UTF-8 string.
/// `hostname` may be null; if non-null it must be a valid null-terminated UTF-8 string.
/// `machine_id` must be a valid null-terminated UTF-8 string.
/// `event_json` passed to `callback` is valid only during that callback invocation.
pub(crate) unsafe fn start_config_server_client(
    config_server_url: *const c_char,
    hostname: *const c_char,
    machine_id: *const c_char,
    secure_mode: bool,
    callback: ConfigServerEventCallback,
    user_data: *mut c_void,
) -> c_int {
    unsafe {
        start_config_server_client_ex(
            config_server_url,
            hostname,
            machine_id,
            secure_mode,
            std::ptr::null(),
            false,
            callback,
            user_data,
        )
    }
}

/// # Safety
/// Start the config server client with optional persistent `config_dir` and VPN routing mode.
///
/// `config_server_url` and `machine_id` must be valid null-terminated UTF-8 strings.
/// `hostname` and `config_dir` may be null; if non-null they must be valid null-terminated UTF-8 strings.
/// `event_json` passed to `callback` is valid only during that callback invocation.
#[allow(clippy::too_many_arguments)]
pub(crate) unsafe fn start_config_server_client_ex(
    config_server_url: *const c_char,
    hostname: *const c_char,
    machine_id: *const c_char,
    secure_mode: bool,
    config_dir: *const c_char,
    connect_via_vpn: bool,
    callback: ConfigServerEventCallback,
    user_data: *mut c_void,
) -> c_int {
    if in_config_server_callback() {
        set_error_msg("cannot start config server client from config server callback");
        return -1;
    }

    let config_server_url = match unsafe { c_str_to_string(config_server_url, "config_server_url") }
    {
        Ok(value) => value,
        Err(err) => {
            set_error_msg(&err);
            return -1;
        }
    };
    let hostname = match unsafe { optional_c_str_to_string(hostname, "hostname") } {
        Ok(value) => value,
        Err(err) => {
            set_error_msg(&err);
            return -1;
        }
    };
    let machine_id = match unsafe { c_str_to_string(machine_id, "machine_id") } {
        Err(err) => {
            set_error_msg(&err);
            return -1;
        }
        Ok(value) => value,
    };
    let config_dir = match unsafe { optional_c_str_to_string(config_dir, "config_dir") } {
        Ok(value) => value
            .map(|dir| dir.trim().to_owned())
            .filter(|dir| !dir.is_empty())
            .map(PathBuf::from),
        Err(err) => {
            set_error_msg(&err);
            return -1;
        }
    };
    if let Err(err) = validate_config_server_client_options(&config_server_url, &machine_id) {
        set_error_msg(&err);
        return -1;
    }

    let mut guard = match CONFIG_SERVER_CLIENT.lock() {
        Ok(guard) => guard,
        Err(err) => {
            set_error_msg(&format!("failed to lock config server client: {}", err));
            return -1;
        }
    };

    if guard.is_some() {
        set_error_msg("config server client already exists");
        return -1;
    }
    if CONFIG_SERVER_CLIENT_STOPPING.load(Ordering::Acquire) {
        set_error_msg("config server client is stopping");
        return -1;
    }
    clear_last_callback_error();

    if let Some(dir) = config_dir.as_ref()
        && let Err(err) = std::fs::create_dir_all(dir)
    {
        set_error_msg(&format!(
            "failed to create config_dir {}: {}",
            dir.display(),
            err
        ));
        return -1;
    }

    #[cfg(feature = "ffi-dataplane")]
    let data_plane_usage_guard = match crate::data_plane::lock_for_config_server_start() {
        Ok(guard) => guard,
        Err(err) => {
            set_error_msg(&err);
            return -1;
        }
    };

    CONFIG_SERVER_CLIENT_ACTIVE.store(true, Ordering::Release);
    #[cfg(feature = "ffi-dataplane")]
    drop(data_plane_usage_guard);

    ffi_context().manager.set_config_dir(config_dir.clone());

    let hooks = Arc::new(ManagedConfigServerClientHooks::new(callback, user_data));
    let started_cached = config_dir
        .as_deref()
        .map(|dir| load_cached_config_files(dir, &hooks))
        .unwrap_or_default();

    let client = match ffi_context().runtime.block_on(run_web_client_with_options(
        &config_server_url,
        config_server_machine_id_options(machine_id),
        hostname,
        secure_mode,
        ffi_context().manager.clone(),
        Some(hooks.clone()),
        WebClientConnectOptions { connect_via_vpn },
    )) {
        Ok(client) => client,
        Err(err) => {
            if !started_cached.is_empty() {
                let _ = ffi_context()
                    .runtime
                    .block_on(ffi_context().manager.delete_network_instances(started_cached));
            }
            ffi_context().manager.set_config_dir(None);
            CONFIG_SERVER_CLIENT_ACTIVE.store(false, Ordering::Release);
            set_error_msg(&format!("failed to start config server client: {}", err));
            return -1;
        }
    };

    *guard = Some(ManagedConfigServerClient {
        client,
        hooks: hooks.clone(),
    });
    drop(guard);

    for id in started_cached {
        if let Err(err) = hooks.emit_event("run_network_instance", id) {
            hooks.note_callback_error(err);
        }
    }
    0
}

pub(crate) fn stop_config_server_client() -> c_int {
    if in_config_server_callback() {
        set_error_msg("cannot stop config server client from config server callback");
        return -1;
    }

    let guard = match CONFIG_SERVER_CLIENT.lock() {
        Ok(guard) => guard,
        Err(err) => {
            set_error_msg(&format!("failed to lock config server client: {}", err));
            return -1;
        }
    };

    let Some(managed) = guard.as_ref() else {
        CONFIG_SERVER_CLIENT_ACTIVE.store(false, Ordering::Release);
        return 0;
    };
    if CONFIG_SERVER_CLIENT_STOPPING.swap(true, Ordering::AcqRel) {
        set_error_msg("config server client is stopping");
        return -1;
    }
    let hooks = managed.hooks.clone();
    // Keep the client discoverable until the canonical transaction drains its
    // tracking. Earlier removals must still retire IDs from these same hooks.
    drop(guard);

    let delete_result = ffi_context().runtime.block_on(
        ffi_context()
            .process_management
            .delete_owned_network_instances_selected_by(|| hooks.start_stopping()),
    );
    let managed = match CONFIG_SERVER_CLIENT.lock() {
        Ok(mut guard) => guard.take(),
        Err(err) => {
            hooks.wait_for_callback_delivery();
            CONFIG_SERVER_CLIENT_ACTIVE.store(false, Ordering::Release);
            set_error_msg(&format!("failed to lock config server client: {err}"));
            return -1;
        }
    };
    drop(managed);
    ffi_context().manager.set_config_dir(None);
    hooks.wait_for_callback_delivery();
    CONFIG_SERVER_CLIENT_ACTIVE.store(false, Ordering::Release);
    CONFIG_SERVER_CLIENT_STOPPING.store(false, Ordering::Release);

    if let Err(err) = delete_result {
        set_error_msg(&format!(
            "failed to delete config server instances: {}",
            err
        ));
        return -1;
    }
    0
}

pub(crate) fn is_config_server_client_connected() -> c_int {
    CONFIG_SERVER_CLIENT
        .lock()
        .ok()
        .and_then(|guard| guard.as_ref().map(|managed| managed.client.is_connected()))
        .map(i32::from)
        .unwrap_or(0)
}

pub(crate) unsafe fn get_config_server_config_status(out_json: *mut *const c_char) -> c_int {
    if out_json.is_null() {
        set_error_msg("out_json is null");
        return -1;
    }
    unsafe {
        *out_json = std::ptr::null();
    }
    let status = match CONFIG_SERVER_CLIENT.lock() {
        Ok(guard) => guard
            .as_ref()
            .and_then(|managed| managed.client.config_status()),
        Err(err) => {
            set_error_msg(&format!("failed to lock config server client: {}", err));
            return -1;
        }
    };
    let Some(status) = status else {
        return 0;
    };
    let phase = match easytier::proto::web::config_status::Phase::try_from(status.phase) {
        Ok(easytier::proto::web::config_status::Phase::Pending) => "pending",
        Ok(easytier::proto::web::config_status::Phase::Applied) => "applied",
        Ok(easytier::proto::web::config_status::Phase::RolledBack) => "rolled_back",
        Ok(easytier::proto::web::config_status::Phase::Unspecified) | Err(_) => "unknown",
    };
    let json = serde_json::json!({
        "revision": status.revision,
        "phase": phase,
        "reason": status.reason,
        "message": status.message,
        "applied_at": status.applied_at,
    })
    .to_string();
    match CString::new(json) {
        Ok(cstr) => {
            unsafe {
                *out_json = cstr.into_raw();
            }
            0
        }
        Err(err) => {
            set_error_msg(&format!("failed to encode config status json: {}", err));
            -1
        }
    }
}
