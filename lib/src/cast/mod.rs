//! Опциональный cast-приёмник YouTube Music: DIAL/SSDP (Task 3), Lounge/сессия (Task 4),
//! C-0 source/volume/net (Task 5). При cast_enabled=false ничего не открывается.

mod config;
mod dial;
mod lounge;
mod session;
mod ssdp;

#[cfg(test)]
mod tests_config;
#[cfg(test)]
mod tests_dial;
#[cfg(test)]
mod tests_lounge;
#[cfg(test)]
mod tests_manager;
#[cfg(test)]
mod tests_session;
#[cfg(test)]
mod tests_ssdp;
#[cfg(test)]
mod tests_youtube;

pub use config::{CastConfig, CastState, CastStore};
pub use dial::{DialContext, DialServer, PairingFn};
pub use session::{
    CastPhase, CastPlayer, CastPlayerState, CastSession, GetVolumeFn, SetVolumeFn,
};
pub(crate) use session::YoutubePlayer;

use config::{sanitize_text, valid_name};
use jarvis_home_common::Callback;
use lounge::{
    CastMessage, CastOut, LoungeClient, LoungeSessionState, OnMessage, SendError,
};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
};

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

#[derive(Clone)]
struct ActiveLounge {
    client: LoungeClient,
    state: Arc<Mutex<LoungeSessionState>>,
    cancel: watch::Sender<bool>,
}

async fn lounge_http(services: Option<&Callback>) -> reqwest::Client {
    if let Some(callback) = services
        && let Ok(network) = callback("network".into(), json!({})).await
        && let Ok(client) = jarvis_home_common::http_client(&network)
    {
        return client;
    }
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(8))
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new())
}

struct Running {
    stop: watch::Sender<bool>,
    dial: JoinHandle<()>,
    ssdp: JoinHandle<()>,
    session: JoinHandle<()>,
    sender: JoinHandle<()>,
    report: JoinHandle<()>,
}

/// Жизненный цикл cast-серверов, cast.json и общий статус для панели/DIAL.
pub struct CastManager {
    data_dir: PathBuf,
    config: Mutex<CastConfig>,
    state: Arc<CastState>,
    store: Arc<Mutex<CastStore>>,
    pairing: Arc<Mutex<Option<PairingFn>>>,
    session: Arc<CastSession>,
    services: Option<Callback>,
    running: Mutex<Option<Running>>,
}

impl CastManager {
    /// Ничего не читает с диска и не запускает: безопасно для Youtube::new.
    pub fn new(data_dir: PathBuf) -> Arc<Self> {
        Self::build(data_dir, None)
    }

    /// Вариант с host services (для HTTP-клиента Lounge через маршрут ядра).
    pub fn new_with_services(data_dir: PathBuf, services: Callback) -> Arc<Self> {
        Self::build(data_dir, Some(services))
    }

    fn build(data_dir: PathBuf, services: Option<Callback>) -> Arc<Self> {
        let config = CastConfig::default();
        let state = Arc::new(CastState::new(&config));
        let session = CastSession::new(
            Arc::new(session::NullPlayer),
            state.clone(),
            config.grace_sec,
        );
        Arc::new(Self {
            data_dir,
            config: Mutex::new(config),
            state,
            store: Arc::new(Mutex::new(CastStore::default())),
            pairing: Arc::new(Mutex::new(None)),
            session,
            services,
            running: Mutex::new(None),
        })
    }

    pub fn configure(self: &Arc<Self>, cfg: CastConfig) {
        self.session.set_grace_sec(cfg.grace_sec);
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
            running.session.abort();
            running.sender.abort();
            running.report.abort();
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
                let _ = (&mut running.session).await;
                let _ = (&mut running.sender).await;
                let _ = (&mut running.report).await;
            };
            tokio::time::timeout(Duration::from_secs(2), wait).await
        };
        if finished.is_err() {
            running.dial.abort();
            running.ssdp.abort();
            running.session.abort();
            running.sender.abort();
            running.report.abort();
            let _ = running.dial.await;
            let _ = running.ssdp.await;
            let _ = running.session.await;
            let _ = running.sender.await;
            let _ = running.report.await;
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

    pub fn session(&self) -> Arc<CastSession> {
        self.session.clone()
    }

    pub fn set_player(&self, player: Arc<dyn CastPlayer>) {
        self.session.set_player(player);
    }

    /// Порт громкости для C-0/Task 5 (по умолчанию — недоступен).
    pub fn set_volume_port(&self, get: GetVolumeFn, set: SetVolumeFn) {
        self.session.set_volume_port(get, set);
    }

    /// Толкнуть onVolumeChanged отправителям (для volume.changed в Task 5).
    pub fn notify_volume(&self, percent: u8, muted: bool) {
        self.session.notify_volume(percent, muted);
    }

    /// Локальное управление вне cast (голос/панель/обычный YouTube).
    pub fn on_local_command(&self) {
        self.session.on_local_command();
    }

    pub async fn pause_for_preempt(&self) {
        self.session.pause_for_preempt().await;
    }

    pub async fn stop_for_preempt(&self) {
        self.session.stop_for_preempt().await;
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
        if running.is_some() {
            self.session.reset_after_stop();
            self.state.set_senders(0);
            self.state.set_session("stopped");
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
        self.session.set_grace_sec(cfg.grace_sec);
        self.session.reset_for_start();
        self.state.set_session("connecting");
        let epoch = self.state.begin_epoch();
        let (stop_tx, stop_rx) = watch::channel(false);

        let pairing_store = self.store.clone();
        let pairing_services = self.services.clone();
        let pairing: PairingFn = Arc::new(move |code: String| {
            let store = pairing_store.clone();
            let services = pairing_services.clone();
            Box::pin(async move {
                let (screen_id, secret, name, device_id) = {
                    let store = store.lock().unwrap();
                    (
                        store.screen_id.clone().unwrap_or_default(),
                        store.screen_id_secret.clone().unwrap_or_default(),
                        store.name.clone(),
                        store.device_id.clone(),
                    )
                };
                if screen_id.is_empty() || secret.is_empty() {
                    return Err("lounge session not ready".into());
                }
                let http = lounge_http(services.as_ref()).await;
                let client = LoungeClient::new(http);
                client
                    .register_pairing_code(&screen_id, &secret, &name, &device_id, &code)
                    .await
            })
        });
        self.set_pairing(pairing);

        let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Vec<CastOut>>();
        self.session.set_outbox(Arc::new(move |msgs| {
            let _ = out_tx.send(msgs);
        }));
        let active: Arc<Mutex<Option<ActiveLounge>>> = Arc::new(Mutex::new(None));

        let sender_active = active.clone();
        let mut sender_stop = stop_rx.clone();
        let sender = handle.spawn(async move {
            loop {
                tokio::select! {
                    _ = wait_stop(&mut sender_stop) => break,
                    batch = out_rx.recv() => {
                        let Some(msgs) = batch else { break; };
                        let link = sender_active.lock().unwrap().clone();
                        let Some(link) = link else { continue; };
                        match link.client.send(&link.state, &msgs).await {
                            Ok(()) => {}
                            Err(SendError::Reconnect(reason)) => {
                                log::warn!(
                                    "YouTube cast: lounge reconnect: {}",
                                    sanitize_text(&reason, 120)
                                );
                                let _ = link.cancel.send(true);
                            }
                            Err(SendError::Failed(reason)) => {
                                log::debug!(
                                    "YouTube cast: lounge send: {}",
                                    sanitize_text(&reason, 120)
                                );
                            }
                        }
                    }
                }
            }
        });

        let session_arc = self.session.clone();
        let session_state = self.state.clone();
        let session_store = self.store.clone();
        let session_data = self.data_dir.clone();
        let session_services = self.services.clone();
        let session_active = active.clone();
        let mut session_stop = stop_rx.clone();
        let session_task = handle.spawn(async move {
            let http = lounge_http(session_services.as_ref()).await;
            let client = LoungeClient::new(http);
            let mut backoff = Duration::from_secs(5);
            loop {
                if is_stopped(&session_stop) {
                    break;
                }
                let started = Instant::now();
                let lounge_state = Arc::new(Mutex::new(LoungeSessionState::default()));
                let (cancel_tx, cancel_rx) = watch::channel(false);
                *session_active.lock().unwrap() = Some(ActiveLounge {
                    client: client.clone(),
                    state: lounge_state.clone(),
                    cancel: cancel_tx,
                });
                let on_message: OnMessage = {
                    let session = session_arc.clone();
                    Arc::new(move |msg: CastMessage| {
                        let session = session.clone();
                        Box::pin(async move {
                            session.handle(msg).await;
                        })
                    })
                };
                let on_ready = {
                    let session = session_arc.clone();
                    let state = session_state.clone();
                    move || {
                        session.set_ready(true);
                        state.set_session("connected");
                    }
                };
                let result = client
                    .run_lounge_session(
                        lounge_state,
                        session_store.clone(),
                        session_data.clone(),
                        on_message,
                        on_ready,
                        session_stop.clone(),
                        cancel_rx,
                    )
                    .await;
                session_arc.on_session_end();
                *session_active.lock().unwrap() = None;
                if is_stopped(&session_stop) {
                    break;
                }
                let error = result
                    .err()
                    .unwrap_or_else(|| "lounge session ended".to_string());
                session_state.set_session("reconnecting");
                if started.elapsed() > Duration::from_secs(120) {
                    backoff = Duration::from_secs(5);
                }
                log::warn!(
                    "YouTube cast: lounge session ended: {}; retry in {}s",
                    sanitize_text(&error, 120),
                    backoff.as_secs()
                );
                tokio::select! {
                    _ = wait_stop(&mut session_stop) => break,
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(Duration::from_secs(300));
            }
            session_arc.on_session_end();
            *session_active.lock().unwrap() = None;
            session_state.set_senders(0);
            session_state.set_session("stopped");
        });

        let report_session = self.session.clone();
        let report_stop = stop_rx.clone();
        let report_task = handle.spawn(async move {
            report_session
                .report_loop(Duration::from_secs(1), report_stop)
                .await;
        });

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
            session: session_task,
            sender,
            report: report_task,
        });
    }
}
