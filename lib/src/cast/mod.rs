//! Опциональный cast-приёмник YouTube Music: DIAL/SSDP (Task 3), Lounge/сессия (Task 4),
//! C-0 source/volume/net (Task 5). При cast_enabled=false ничего не открывается.

mod config;
mod dial;
mod ssdp;

#[cfg(test)]
mod tests_config;
#[cfg(test)]
mod tests_dial;
#[cfg(test)]
mod tests_manager;
#[cfg(test)]
mod tests_ssdp;

pub use config::{CastConfig, CastState, CastStore};
pub use dial::{DialContext, DialServer, PairingFn};

use config::{sanitize_text, valid_name};
use serde_json::Value;
use std::{path::PathBuf, sync::{Arc, Mutex}, time::Duration};
use tokio::{sync::watch, task::JoinHandle};

pub fn xml_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(ch),
        }
    }
    out
}

#[cfg(test)]
pub(crate) fn temp_dir(tag: &str) -> PathBuf {
    let suffix = jarvis_home_common::random::<8>()
        .map(hex::encode)
        .unwrap_or_else(|_| std::process::id().to_string());
    let dir = std::env::temp_dir().join(format!(
        "jarvis-yt-cast-{tag}-{}-{suffix}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

pub(crate) fn is_stopped(stop: &watch::Receiver<bool>) -> bool {
    *stop.borrow()
}

pub(crate) async fn wait_stop(stop: &mut watch::Receiver<bool>) -> bool {
    loop {
        if *stop.borrow() {
            return true;
        }
        if stop.changed().await.is_err() {
            return true;
        }
    }
}

struct Running {
    stop: watch::Sender<bool>,
    dial: JoinHandle<()>,
    ssdp: JoinHandle<()>,
}

/// Жизненный цикл cast-серверов, cast.json и общий статус для панели/DIAL.
pub struct CastManager {
    data_dir: PathBuf,
    config: Mutex<CastConfig>,
    state: Arc<CastState>,
    store: Arc<Mutex<CastStore>>,
    pairing: Arc<Mutex<Option<PairingFn>>>,
    running: Mutex<Option<Running>>,
}

impl CastManager {
    /// Ничего не читает с диска и не запускает: безопасно для Youtube::new.
    pub fn new(data_dir: PathBuf) -> Arc<Self> {
        let config = CastConfig::default();
        let state = Arc::new(CastState::new(&config));
        Arc::new(Self {
            data_dir,
            config: Mutex::new(config),
            state,
            store: Arc::new(Mutex::new(CastStore::default())),
            pairing: Arc::new(Mutex::new(None)),
            running: Mutex::new(None),
        })
    }

    pub fn configure(self: &Arc<Self>, cfg: CastConfig) {
        let (prev, running) = {
            let mut current = self.config.lock().unwrap();
            let prev = std::mem::replace(&mut *current, cfg.clone());
            let running = self.running.lock().unwrap().is_some();
            (prev, running)
        };
        self.state.set_enabled(cfg.enabled);
        self.state.set_port(cfg.port);
        self.state.set_name(&cfg.name);
        self.store.lock().unwrap().name = cfg.name.clone();
        if !cfg.enabled {
            self.stop();
            return;
        }
        if !running {
            self.start_inner(&cfg);
            return;
        }
        if prev.port != cfg.port {
            self.stop();
            self.start_inner(&cfg);
        }
        // Смена только имени: DIAL/SSDP читают имя из состояния, перезапуск не нужен.
    }

    pub fn start(self: &Arc<Self>) {
        let cfg = self.config.lock().unwrap().clone();
        if !cfg.enabled {
            return;
        }
        if self.running.lock().unwrap().is_some() {
            return;
        }
        self.start_inner(&cfg);
    }

    pub fn stop(self: &Arc<Self>) {
        if let Some(running) = self.take_running(true) {
            running.dial.abort();
            running.ssdp.abort();
        }
    }

    pub async fn stop_and_wait(self: &Arc<Self>) {
        let Some(mut running) = self.take_running(true) else {
            return;
        };
        let finished = {
            let wait = async {
                let _ = (&mut running.dial).await;
                let _ = (&mut running.ssdp).await;
            };
            tokio::time::timeout(Duration::from_secs(2), wait).await
        };
        if finished.is_err() {
            running.dial.abort();
            running.ssdp.abort();
            let _ = running.dial.await;
            let _ = running.ssdp.await;
        }
    }

    /// Перебиндить DIAL/SSDP (например, после net.changed). Выключенный cast — no-op.
    pub fn rebind(self: &Arc<Self>) {
        let cfg = self.config.lock().unwrap().clone();
        if !cfg.enabled {
            return;
        }
        self.stop();
        self.start_inner(&cfg);
    }

    pub fn status(&self) -> Value {
        self.state.status_json()
    }

    pub fn panel_message(&self) -> String {
        self.state.panel_message()
    }

    pub fn state(&self) -> Arc<CastState> {
        self.state.clone()
    }

    pub fn config(&self) -> CastConfig {
        self.config.lock().unwrap().clone()
    }

    /// Общее хранилище cast.json (для Lounge: screen_id/screen_id_secret).
    pub fn store(&self) -> Arc<Mutex<CastStore>> {
        self.store.clone()
    }

    /// Атомарно сохранить текущее хранилище в cast.json (0600).
    pub fn save_store(&self) -> Result<(), String> {
        let store = self.store.lock().unwrap().clone();
        store.save(&self.data_dir)
    }

    pub fn data_dir(&self) -> PathBuf {
        self.data_dir.clone()
    }

    pub fn set_pairing(&self, callback: PairingFn) {
        *self.pairing.lock().unwrap() = Some(callback);
    }

    fn take_running(&self, clear_error: bool) -> Option<Running> {
        let running = self.running.lock().unwrap().take();
        if let Some(running) = &running {
            let _ = running.stop.send(true);
        }
        self.state.begin_epoch();
        if clear_error {
            self.state.set_error("");
        }
        running
    }

    fn start_inner(self: &Arc<Self>, cfg: &CastConfig) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            log::debug!("YouTube cast: нет tokio runtime, запуск отложен");
            return;
        };
        let name = if valid_name(&cfg.name).is_some() {
            cfg.name.trim().to_string()
        } else {
            config::DEFAULT_NAME.to_string()
        };
        let store = CastStore::load(&self.data_dir, &name);
        if let Err(error) = store.save(&self.data_dir) {
            log::warn!(
                "YouTube cast: не сохранить cast.json: {}",
                sanitize_text(&error, 160)
            );
        }
        *self.store.lock().unwrap() = store.clone();
        self.state.set_enabled(true);
        self.state.set_name(&name);
        self.state.set_port(cfg.port);
        self.state.set_error("");
        let epoch = self.state.begin_epoch();
        let (stop_tx, stop_rx) = watch::channel(false);

        let ctx = DialContext {
            state: self.state.clone(),
            store: self.store.clone(),
            pairing: self.pairing.clone(),
        };
        let dial_state = self.state.clone();
        let mut dial_stop = stop_rx.clone();
        let dial_port = cfg.port;
        let dial_task = handle.spawn(async move {
            let mut attempts = 0u32;
            let server = loop {
                if is_stopped(&dial_stop) {
                    return;
                }
                match DialServer::bind(dial_port).await {
                    Ok(server) => break server,
                    Err(error)
                        if error.kind() == std::io::ErrorKind::AddrInUse && attempts < 8 =>
                    {
                        attempts += 1;
                        tokio::select! {
                            _ = wait_stop(&mut dial_stop) => return,
                            _ = tokio::time::sleep(Duration::from_millis(25)) => {}
                        }
                    }
                    Err(error) => {
                        if dial_state.set_component_error_for(
                            epoch,
                            "DIAL",
                            &format!("DIAL: {error}"),
                        ) {
                            log::warn!("YouTube cast: DIAL не запущен: {error}");
                        }
                        return;
                    }
                }
            };
            if is_stopped(&dial_stop) || !dial_state.set_dial_for(epoch, true) {
                return;
            }
            dial_state.clear_error_prefix_for(epoch, "DIAL:");
            log::info!("YouTube cast: DIAL слушает {}", server.local_addr());
            server.serve(ctx, dial_stop).await;
            dial_state.set_dial_for(epoch, false);
        });

        let ssdp_state = self.state.clone();
        let ssdp_stop = stop_rx;
        let uuid = store.dial_uuid.clone();
        let ssdp_port = cfg.port;
        let ssdp_task = handle.spawn(async move {
            ssdp::serve(ssdp_state, epoch, ssdp_port, uuid, ssdp_stop).await;
        });

        *self.running.lock().unwrap() = Some(Running {
            stop: stop_tx,
            dial: dial_task,
            ssdp: ssdp_task,
        });
    }
}
