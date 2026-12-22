//! Serving gateways on the HTTP port of an application (`WsAdapter` of `@nestjs/platform-ws`).

use std::{
    collections::HashMap,
    io,
    sync::{
        Arc, Mutex, OnceLock, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use axum::{
    extract::{FromRequestParts, Request, ws::WebSocketUpgrade},
    http::{Method, StatusCode, request::Parts},
    response::{IntoResponse, Response},
    routing::get,
};
use pravel::{
    App, AppError, AxumAdapter, BoxFuture, CanActivate, CompiledHandler, ConnectedServer,
    ExceptionFilter, GlobalEnhancers, HandlerRegistry, Interceptor, Module, PipeTransform,
    Pipeline, RunningServer, Value,
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::{Instant, timeout_at},
};

use crate::{
    Recovery, WsBroker, WsServer,
    broker::{Cluster, Inbox, Limiter, Link, Pending, Waiting, publish_loop, subscribe_loop},
    connection,
    gateway::WsBinding,
    origin::Origins,
    recovery::{Runtime, refresh_loop},
};

/// How far a shutdown has gone. It only moves forward.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Phase {
    /// Clients are served.
    Open,
    /// No upgrade is accepted; connections finish their handlers and close.
    Closing,
    /// The grace period is over; connections drop their sockets.
    Dead,
    /// Every connection has ended: what is left to publish goes out, and the tasks that serve the broker stop.
    Done,
}

/// Decides whether a handshake is served, beyond the upgrade itself.
type VerifyClient = Arc<dyn Fn(&Parts) -> bool + Send + Sync>;

/// The settings of an adapter, as the connections read them.
pub(crate) struct Config {
    pub(crate) max_payload: usize,
    pub(crate) max_concurrent: usize,
    pub(crate) send_queue: usize,
    pub(crate) heartbeat: Option<Duration>,
    pub(crate) include_cause: bool,
    node_payload: Option<usize>,
    origins: Origins,
    /// Whether the application serves HTTPS itself, as `set_serves_https` told before `start`.
    serves_https: AtomicBool,
    /// Limits the warning about a refused origin.
    origin_warnings: Limiter,
    verify: Option<VerifyClient>,
}

impl Config {
    /// Returns the largest frame an emission may have when it goes to other nodes or to the log.
    pub(crate) fn frame_limit(&self) -> usize {
        self.node_payload.unwrap_or(self.max_payload)
    }

    /// Tells whether the handshake passes the origin check and then the verification function.
    fn allows(&self, handshake: &Parts) -> bool {
        let secure = self.serves_https.load(Ordering::Relaxed);
        self.origins
            .allows(handshake, &self.origin_warnings, secure)
            && self.verify.as_ref().is_none_or(|verify| verify(handshake))
    }
}

/// The handlers of the gateways, found by the connections.
pub(crate) struct Routes {
    pub(crate) messages: HashMap<&'static str, Arc<Pipeline>>,
    pub(crate) connection: Vec<Arc<Pipeline>>,
    pub(crate) disconnection: Vec<Arc<Pipeline>>,
}

impl Routes {
    /// Sorts the compiled handlers. Fails with `InvalidHandler` when two handle the same event.
    fn new(compiled: Vec<CompiledHandler<WsBinding>>) -> Result<Self, AppError> {
        let mut routes = Self {
            messages: HashMap::new(),
            connection: Vec::new(),
            disconnection: Vec::new(),
        };
        for handler in compiled {
            let pipeline = handler.pipeline().clone();
            match handler.binding() {
                WsBinding::Message(event) => {
                    if routes.messages.insert(*event, pipeline).is_some() {
                        let reason = format!("the event `{event}` has another handler");
                        return Err(AppError::invalid_handler(handler.name(), reason));
                    }
                }
                WsBinding::Connection => routes.connection.push(pipeline),
                WsBinding::Disconnection => routes.disconnection.push(pipeline),
            }
        }
        Ok(routes)
    }
}

/// What the upgrade route, the connections and the shutdown share.
pub(crate) struct Shared {
    pub(crate) config: Config,
    pub(crate) server: Arc<WsServer>,
    /// Set by `register`, before any request can arrive.
    pub(crate) routes: OnceLock<Routes>,
    pub(crate) phase: watch::Sender<Phase>,
    /// Cloned by every connection, and taken at shutdown, so that the receiver sees when the last one is gone.
    tracker: Mutex<Option<mpsc::Sender<()>>>,
}

impl Shared {
    /// Lets a client in: returns the token its connection holds while it lives, or `None` when the gateways are not
    /// ready or are shutting down.
    fn admit(&self) -> Option<mpsc::Sender<()>> {
        self.routes.get()?;
        if *self.phase.borrow() != Phase::Open {
            return None;
        }
        let tracker = self.tracker.lock().unwrap_or_else(PoisonError::into_inner);
        tracker.clone()
    }

    /// Stops admitting clients and tells the connections to finish.
    fn close(&self) {
        self.tracker
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        self.phase.send_replace(Phase::Closing);
    }
}

/// Serves gateways on the HTTP port at a path (`@WebSocketGateway({ path })` with `WsAdapter`).
///
/// # Limits and defaults
///
/// | Setting | Default |
/// |---|---|
/// | [`max_payload`](Self::max_payload), per frame and per message | 1 MiB, as in `@nestjs/platform-ws` |
/// | [`max_concurrent_messages`](Self::max_concurrent_messages), per client | 1: messages run in arrival order |
/// | [`max_send_queue`](Self::max_send_queue), bytes waiting for one client | 16 MiB |
/// | [`heartbeat`](Self::heartbeat) | a ping every 30 seconds; two without any frame end the connection |
/// | [`grace_period`](Self::grace_period) | the `set_shutdown_timeout` of the application, 10 seconds by default |
/// | `Origin` | only the server's own origin; see below |
/// | [`verify_client`](Self::verify_client) | every handshake is served |
///
/// # Origin
///
/// Browsers do not apply CORS to WebSockets, so any page can open a socket to your server, with the cookies of
/// the user. By default a handshake that has an `Origin` header is served only when the origin is the server's
/// own: its host and port are those of the `Host` header of the request (the authority of the request where it has
/// no `Host`), compared without regard to case, where the default port of the scheme (80 for http and ws, 443 for
/// https and wss) counts as no port. `Origin: null` and an origin that cannot be parsed are refused with 403 before
/// the upgrade, and the refusal is written to the log at warn, at most once every ten seconds. A handshake without
/// `Origin` is not a browser's and is served.
///
/// - A front end on another origin, such as `http://localhost:5173` against a server on port 3000, needs
///   [`allowed_origins`](Self::allowed_origins). The origin of the server is not allowed next to a list unless it is
///   in the list. Each entry is `scheme://host[:port]` (or `null`); a trailing slash, a path or a wildcard makes
///   [`attach`](Self::attach) fail, because such an entry could never match what a browser sends.
/// - Behind a proxy that rewrites `Host`, the own origin no longer matches what browsers send: list the public
///   origins with [`allowed_origins`](Self::allowed_origins). `X-Forwarded-Host` is not trusted, because any client
///   can set it. A proxy that sets `Host` to its upstream, such as `localhost:3000`, makes the check accept pages
///   from that address too.
/// - When the application serves HTTPS itself (`set_https_options`), the own origin is only an `https` or `wss` one:
///   a page over plain http on the same host is refused. Behind a proxy that ends TLS the **scheme is not
///   compared**, because the application cannot know it: `http://app.example` then passes like `https://app.example`
///   when `Host` is `app.example`. Where cookies marked `Secure` matter, list
///   `allowed_origins(["https://app.example"])`, which closes it.
/// - The check does not stop DNS rebinding: the page and the `Host` carry the same name, the attacker's. A gateway on
///   `localhost` or an internal network without authentication needs [`allowed_origins`](Self::allowed_origins).
/// - [`allow_any_origin`](Self::allow_any_origin) switches the check off, for a gateway that does not use cookies or
///   other ambient credentials and checks the handshake itself.
///
/// [`verify_client`](Self::verify_client) runs after the origin check. With recovery, every reconnection is a new
/// handshake and goes through both again.
pub struct WsAdapter {
    path: &'static str,
    config: Config,
    /// Set by `grace_period`; without it the shutdown timeout of the application is used.
    grace: Option<Option<Duration>>,
    broker: Option<Arc<dyn WsBroker>>,
    recovery: Option<Recovery>,
    broker_queue: usize,
    broker_queue_bytes: usize,
    inherit: bool,
    globals: GlobalEnhancers,
}

impl WsAdapter {
    /// Creates the adapter for `path`, such as `/ws` (`path` of `@WebSocketGateway`).
    pub fn new(path: &'static str) -> Self {
        Self {
            path,
            config: Config {
                max_payload: 1024 * 1024,
                max_concurrent: 1,
                send_queue: 16 * 1024 * 1024,
                heartbeat: Some(Duration::from_secs(30)),
                include_cause: true,
                node_payload: None,
                origins: Origins::Own,
                serves_https: AtomicBool::new(false),
                origin_warnings: Limiter::default(),
                verify: None,
            },
            grace: None,
            broker: None,
            recovery: None,
            broker_queue: 1024,
            broker_queue_bytes: 64 * 1024 * 1024,
            inherit: false,
            globals: GlobalEnhancers::default(),
        }
    }

    /// Delivers emissions to the clients of the other nodes through `broker`. Default: none, local only.
    pub fn broker(mut self, broker: impl WsBroker) -> Self {
        self.broker = Some(Arc::new(broker));
        self
    }

    /// Turns connection recovery on. Default: off. A client then sends `pravel:recover` as its first frame and is
    /// sent `pravel:session`; see [`Recovery`].
    ///
    /// **A client that sends nothing first waits the whole `hello_timeout` (5 seconds by default) before its
    /// connect hook runs**, because the server cannot tell it from a page that is about to send the hello. A page
    /// that does not speak the protocol should send any frame, or `pravel:recover` with two nulls, at once.
    pub fn recovery(mut self, recovery: Recovery) -> Self {
        self.recovery = Some(recovery);
        self
    }

    /// Sets how many emissions wait for the broker, the one being published included, before new ones are dropped
    /// and counted in a warning. Default 1,024.
    pub fn broker_queue(mut self, emissions: usize) -> Self {
        self.broker_queue = emissions;
        self
    }

    /// Sets how many bytes of emissions wait for the broker, with the same effect when it is exceeded. Default
    /// 64 MiB.
    pub fn broker_queue_bytes(mut self, bytes: usize) -> Self {
        self.broker_queue_bytes = bytes;
        self
    }

    /// Sets the largest frame, in bytes before escaping, that an emission may have when it goes to other nodes or to
    /// the log (default: [`max_payload`](Self::max_payload)). Larger ones fail with
    /// [`WsSendError::TooLarge`](crate::WsSendError::TooLarge) before anything is delivered. The frame is counted with the
    /// `offset` field that recovery adds, at its longest (53 bytes). An envelope or a log
    /// entry may weigh twice that, plus 64 KiB, because the frame is text inside JSON. Set the same value on every
    /// node.
    pub fn max_node_payload(mut self, bytes: usize) -> Self {
        self.config.node_payload = Some(bytes);
        self
    }

    /// Uses the application's global components for messages, as `inherit_app_config` does for microservices.
    /// Default: `false`.
    pub fn inherit_app_config(mut self, inherit: bool) -> Self {
        self.inherit = inherit;
        self
    }

    /// Adds a global guard for gateway messages only.
    pub fn use_global_guards<G: CanActivate>(mut self, guard: G) -> Self {
        self.globals.use_guards(guard);
        self
    }

    /// Adds a global interceptor for gateway messages only.
    pub fn use_global_interceptors<I: Interceptor>(mut self, interceptor: I) -> Self {
        self.globals.use_interceptors(interceptor);
        self
    }

    /// Adds a global pipe for gateway messages only.
    pub fn use_global_pipes<P: PipeTransform<Value, Output = Value>>(mut self, pipe: P) -> Self {
        self.globals.use_pipes(pipe);
        self
    }

    /// Adds a global exception filter for gateway messages only. It is tried before those added earlier.
    pub fn use_global_filters<F: ExceptionFilter>(mut self, filter: F) -> Self {
        self.globals.use_filters(filter);
        self
    }

    /// Sets the largest frame and message, in bytes (`maxPayload`). A client that sends more is closed with code
    /// 1009. Without a limit `ws` takes 100 MB, and axum 64 MB.
    pub fn max_payload(mut self, bytes: usize) -> Self {
        self.config.max_payload = bytes;
        self
    }

    /// Sets how many messages of one client run at the same time (`maxConcurrentMessages`). While that many run, the
    /// client is not read, and the rest waits in the socket. With 1, replies come in the order of the messages.
    /// A value of 0 counts as 1.
    pub fn max_concurrent_messages(mut self, count: usize) -> Self {
        self.config.max_concurrent = count.max(1);
        self
    }

    /// Sets how many bytes may wait to be sent to one client (`maxSendBufferSize`). A client over the limit is
    /// disconnected, so a client that does not read cannot make the server keep what a broadcast sends. A frame
    /// larger than the limit cannot be sent. What a connect hook sends to its own client, which waits until the hooks
    /// accept it, counts against the whole limit; a replay has a quarter of it.
    pub fn max_send_queue(mut self, bytes: usize) -> Self {
        self.config.send_queue = bytes;
        self
    }

    /// Sets the heartbeat: a ping every `period`, and a connection that sent no frame, not even an answer, for two
    /// periods is dropped. `None` turns it off. Browsers answer pings by themselves.
    pub fn heartbeat(mut self, period: Option<Duration>) -> Self {
        self.config.heartbeat = period.filter(|period| !period.is_zero());
        self
    }

    /// Sets whether the `exception` event carries the event and data that caused it as `cause`, as
    /// `BaseWsExceptionFilter` does. Default: `true`. Turn it off when the data may be large or private.
    pub fn include_cause(mut self, include: bool) -> Self {
        self.config.include_cause = include;
        self
    }

    /// Sets how long shutdown waits for running handlers before it drops the sockets (`gracePeriod`); `None` waits
    /// for ever. Default: the `set_shutdown_timeout` of the application (10 seconds unless it was changed), which is
    /// when the application stops waiting anyway; a longer value here has no effect.
    pub fn grace_period(mut self, period: Option<Duration>) -> Self {
        self.grace = Some(period);
        self
    }

    /// Serves only handshakes whose `Origin` is in the list, such as `"http://localhost:5173"`, compared without
    /// regard to case, and answers the others with 403 (`origin` of `ws`). The origin of the server itself is no
    /// longer allowed unless it is in the list. A handshake without `Origin` is served. Replaces an earlier call of
    /// this or of [`allow_any_origin`](Self::allow_any_origin).
    pub fn allowed_origins<I, S>(mut self, origins: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.config.origins = Origins::List(origins.into_iter().map(Into::into).collect());
        self
    }

    /// Switches the origin check off: a handshake is served whatever its `Origin`. Without it, only the origin of
    /// the server itself is (see the section Origin of [`WsAdapter`]). Replaces an earlier call of this or of
    /// [`allowed_origins`](Self::allowed_origins). Only for a gateway that has no cookies or other ambient
    /// credentials to protect, or that checks the handshake itself with [`verify_client`](Self::verify_client).
    pub fn allow_any_origin(mut self) -> Self {
        self.config.origins = Origins::Any;
        self
    }

    /// Serves only handshakes for which `verify` returns `true`, and answers the others with 403 (`verifyClient`).
    /// It runs before the upgrade and cannot wait: for a check that needs a database, use a guard on `on_connection`.
    pub fn verify_client(
        mut self,
        verify: impl Fn(&Parts) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.config.verify = Some(Arc::new(verify));
        self
    }

    /// Mounts the upgrade route on the adapter and connects the server to the application, so that it starts and
    /// stops with it. Call it before `init` or `listen`. Fails when `init` has run, when `server` is attached
    /// already, or when the path is not a plain path.
    ///
    /// An application that serves no HTTP has nowhere to mount the route, so it does not compile (`WS-X3`):
    ///
    /// ```compile_fail,E0308
    /// use std::sync::Arc;
    /// use pravel::{AppError, Factory, Module, NoHttp, Result};
    /// use pravel_websockets::{WsAdapter, WsServer};
    ///
    /// struct Root;
    ///
    /// impl Module for Root {
    ///     type Imports = ();
    ///     async fn create((): ()) -> Result<Self> { Ok(Self) }
    /// }
    ///
    /// async fn attach() -> Result<(), AppError> {
    ///     let mut app = Factory::create_with_adapter::<Root, NoHttp>(NoHttp).await?;
    ///     WsAdapter::new("/ws").attach(&mut app, Arc::new(WsServer::new()))
    /// }
    /// ```
    ///
    /// The route is `GET <path>`, and the path is the full path: the global prefix of the application does not apply
    /// to it, as `setGlobalPrefix` does not apply to the gateways of `@nestjs/platform-ws`. A route of the
    /// application with the same path and method, or a second gateway on the path, makes `init` fail with
    /// `InvalidRoute`; other methods on the path, and a wildcard route that covers it, are served as usual.
    pub fn attach<M: Module>(
        self,
        app: &mut App<M, AxumAdapter>,
        server: Arc<WsServer>,
    ) -> Result<(), AppError> {
        self.config.origins.validate()?;
        let path = self.path;
        if !path.starts_with('/') || path.contains(['{', '}', '*']) {
            let reason = "the path of a gateway starts with `/` and has no parameters";
            return Err(AppError::invalid_route(path, reason));
        }
        let adapter = app
            .get_http_adapter_mut()
            .ok_or(AppError::Internal("a gateway is attached before `init`"))?;
        if !server.claim() {
            return Err(AppError::Internal("this WsServer is attached already"));
        }
        let (link, queue) = match self.broker {
            Some(broker) => {
                let (link, receiver, waiting) =
                    Link::new(self.broker_queue, self.broker_queue_bytes);
                (Some(link), Some((broker, receiver, waiting)))
            }
            None => (None, None),
        };
        let cluster = Cluster {
            link,
            recovery: self
                .recovery
                .map(|recovery| Arc::new(Runtime::new(recovery))),
            frame_limit: self.config.frame_limit(),
        };
        if server.cluster.set(cluster).is_err() {
            return Err(AppError::Internal("this WsServer is attached already"));
        }
        let (tracker, alive) = mpsc::channel(1);
        let shared = Arc::new(Shared {
            config: self.config,
            server,
            routes: OnceLock::new(),
            phase: watch::channel(Phase::Open).0,
            tracker: Mutex::new(Some(tracker)),
        });
        let route = shared.clone();
        let upgrade = move |request: Request| upgrade(route.clone(), request);
        adapter.add_route(path, Method::GET, get(upgrade));
        app.connect(Connected {
            shared,
            globals: self.globals,
            inherit: self.inherit,
            alive,
            queue,
            grace: self.grace,
            app_timeout: Some(Duration::from_secs(10)),
        });
        Ok(())
    }
}

/// Answers a handshake: refuses it, or upgrades the connection and hands the socket to a connection task.
async fn upgrade(shared: Arc<Shared>, request: Request) -> Response {
    let (mut parts, _body) = request.into_parts();
    let Some(alive) = shared.admit() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    if !shared.config.allows(&parts) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let upgrade = match WebSocketUpgrade::from_request_parts(&mut parts, &()).await {
        Ok(upgrade) => upgrade,
        Err(rejection) => return rejection.into_response(),
    };
    let limit = shared.config.max_payload;
    upgrade
        .max_message_size(limit)
        .max_frame_size(limit)
        .on_upgrade(move |socket| connection::run(socket, shared, parts, alive))
}

/// The gateways as a server of the application.
struct Connected {
    shared: Arc<Shared>,
    globals: GlobalEnhancers,
    inherit: bool,
    /// Resolves to `None` when every connection has ended and shutdown has begun.
    alive: mpsc::Receiver<()>,
    /// The broker and the queue in front of it, when the adapter has one.
    queue: Option<BrokerQueue>,
    /// What `grace_period` set, if it was called.
    grace: Option<Option<Duration>>,
    /// The shutdown timeout of the application, as told before `start`.
    app_timeout: Option<Duration>,
}

/// The broker, the queue in front of it and the count of what waits in it.
type BrokerQueue = (
    Arc<dyn WsBroker>,
    mpsc::UnboundedReceiver<Pending>,
    Arc<Waiting>,
);

impl ConnectedServer for Connected {
    /// Compiles the handlers of every gateway. Fails with `InvalidHandler` for an event with two handlers or an
    /// argument that does not fit a gateway.
    fn register(&mut self, handlers: &HandlerRegistry<'_>) -> Result<(), AppError> {
        let compiled = handlers.compile::<WsBinding>(&self.globals, self.inherit)?;
        let routes = Routes::new(compiled)?;
        let set = self.shared.routes.set(routes);
        set.map_err(|_| AppError::Internal("the gateways were registered twice"))
    }

    /// Remembers that the application serves HTTPS, so that its own origin is an https or wss one.
    fn set_serves_https(&mut self, https: bool) {
        self.shared
            .config
            .serves_https
            .store(https, Ordering::Relaxed);
    }

    /// Remembers the shutdown timeout of the application, which is the default grace period.
    fn set_shutdown_timeout(&mut self, timeout: Option<Duration>) {
        self.app_timeout = timeout;
    }

    /// Starts serving: the upgrade route is mounted already, so this only prepares the shutdown.
    fn start(
        self: Box<Self>,
        shutdown: BoxFuture<'static, ()>,
    ) -> BoxFuture<'static, Result<RunningServer, AppError>> {
        Box::pin(async move {
            let Self {
                shared,
                alive,
                queue,
                grace,
                app_timeout,
                ..
            } = *self;
            let grace = grace.unwrap_or(app_timeout);
            let frame_limit = shared.config.frame_limit();
            let mut publisher = None;
            if let Some((broker, receiver, waiting)) = queue {
                let node = shared.server.node();
                let phase = shared.phase.subscribe();
                let task = tokio::spawn(publish_loop(
                    broker.clone(),
                    receiver,
                    waiting.clone(),
                    node,
                    phase.clone(),
                ));
                publisher = Some((task, waiting));
                let inbox = Arc::new(Inbox::new(shared.server.clone(), frame_limit));
                tokio::spawn(subscribe_loop(broker, inbox, phase));
            }
            if shared.server.recovery().is_some() {
                tokio::spawn(refresh_loop(
                    shared.server.clone(),
                    shared.phase.subscribe(),
                ));
            }
            let running: RunningServer =
                Box::pin(serve_until(shutdown, shared, alive, grace, publisher));
            Ok(running)
        })
    }
}

/// Waits for the shutdown, then lets every connection finish its handlers and close, and what they emitted go to
/// the broker, for the grace period at most.
async fn serve_until(
    shutdown: BoxFuture<'static, ()>,
    shared: Arc<Shared>,
    mut alive: mpsc::Receiver<()>,
    grace: Option<Duration>,
    publisher: Option<(JoinHandle<()>, Arc<Waiting>)>,
) -> io::Result<()> {
    shutdown.await;
    shared.close();
    let deadline = grace.map(|grace| Instant::now() + grace);
    match deadline {
        None => {
            alive.recv().await;
        }
        Some(deadline) => {
            if timeout_at(deadline, alive.recv()).await.is_err() {
                tracing::warn!(
                    "WebSocket clients still connected after the grace period; dropping them"
                );
                shared.phase.send_replace(Phase::Dead);
                alive.recv().await;
            }
        }
    }
    shared.phase.send_replace(Phase::Done);
    if let Some((mut task, waiting)) = publisher {
        let finished = match deadline {
            None => (&mut task).await.is_ok(),
            Some(deadline) => timeout_at(deadline, &mut task).await.is_ok(),
        };
        if !finished {
            task.abort();
            tracing::warn!(
                "{} emissions were not published to the broker before the grace period ended",
                waiting.count()
            );
        }
    }
    Ok(())
}
