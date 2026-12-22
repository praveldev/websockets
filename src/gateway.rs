//! Declaring gateways: handlers, arguments, replies and the error type.

use std::fmt;

use pravel::{
    ArgumentMetadata, ContextType, DeserializePipe, Exception, ExceptionBody, ExecutionContext,
    Identity, ParamSource, ParamType, PipeTransform, Reply, Result, RouteBuilder, RoutePipes,
    TransportTrigger, Value, custom_typed,
};
use serde::{Serialize, de::DeserializeOwned};

use crate::WsClient;

/// The context type of every gateway handler (`switchToWs`).
pub(crate) const WS: ContextType = ContextType::Custom("ws");

/// What a handler listens to. Found again by the adapter with `HandlerRegistry::compile::<WsBinding>`.
#[derive(Debug)]
pub(crate) enum WsBinding {
    /// Messages of one event.
    Message(&'static str),
    /// A client that has connected.
    Connection,
    /// A client that has left.
    Disconnection,
}

/// Starts a handler for messages with this event name (`@SubscribeMessage('events')`).
///
/// The result is a route like those of HTTP: add arguments with `params`, enhancers with `use_guards` and the
/// like, and finish with `handler`. A handler may return a value, which is sent to the client as JSON, a
/// [`WsResponse`], which names its event, or `()`, which sends nothing.
pub fn subscribe_message(event: &'static str) -> RouteBuilder<(), TransportTrigger> {
    RouteBuilder::for_transport(WS, WsBinding::Message(event))
}

/// Starts the handler called when a client connects (`handleConnection`). Unlike in NestJS its guards run, and an
/// error closes the connection. Its `message_body` is `null`.
pub fn on_connection() -> RouteBuilder<(), TransportTrigger> {
    RouteBuilder::for_transport(WS, WsBinding::Connection)
}

/// Starts the handler called when a client is gone (`handleDisconnect`). Its `message_body` is `null`, and what
/// it returns or fails with cannot reach the client.
pub fn on_disconnect() -> RouteBuilder<(), TransportTrigger> {
    RouteBuilder::for_transport(WS, WsBinding::Disconnection)
}

/// The arguments of a message (`switchToWs()`), read with `host.switch_to_custom::<WsArgs>()`.
pub struct WsArgs {
    client: WsClient,
    event: String,
    data: Value,
}

impl WsArgs {
    /// Describes one message, or a connection event with `null` data.
    pub(crate) fn new(client: WsClient, event: impl Into<String>, data: Value) -> Self {
        Self {
            client,
            event: event.into(),
            data,
        }
    }

    /// Returns the data of the message (`getData`).
    pub fn get_data(&self) -> &Value {
        &self.data
    }

    /// Returns the client that sent it (`getClient`).
    pub fn get_client(&self) -> &WsClient {
        &self.client
    }

    /// Returns the event name (`getPattern`).
    pub fn get_pattern(&self) -> &str {
        &self.event
    }
}

/// Two pipes run one after the other.
pub struct Then<P, Q> {
    first: P,
    second: Q,
}

impl<P: PipeTransform<Value>, Q: PipeTransform<P::Output>> PipeTransform for Then<P, Q> {
    type Output = Q::Output;

    /// Runs the first pipe, then the second on its result. Fails with the first error.
    async fn transform(&self, value: Value, metadata: &ArgumentMetadata) -> Result<Q::Output> {
        let value = self.first.transform(value, metadata).await?;
        self.second.transform(value, metadata).await
    }
}

/// The data of a message or one of its fields, followed by the pipes of the argument. Created by
/// [`message_body`] and [`message_body_field`].
pub struct WsArg<P = Identity> {
    metadata: ArgumentMetadata,
    pipe: P,
}

/// Reads the data of the message (`@MessageBody()`). The route-level pipes apply. The handler gets a [`Value`];
/// `.to::<T>()` decodes it into `T`, and answers 400 when it does not fit.
pub fn message_body() -> WsArg {
    WsArg {
        metadata: ArgumentMetadata::new(ParamType::Body, None),
        pipe: Identity,
    }
}

/// Reads one field of the data; `null` when it is missing or the data is not an object (`@MessageBody('id')`).
pub fn message_body_field(name: &'static str) -> WsArg {
    WsArg {
        metadata: ArgumentMetadata::new(ParamType::Body, Some(name.into())),
        pipe: Identity,
    }
}

impl<P: PipeTransform<Value>> WsArg<P> {
    /// Appends a pipe for this argument only (`@MessageBody(ParseIntPipe)`).
    pub fn pipe<Q: PipeTransform<P::Output>>(self, pipe: Q) -> WsArg<Then<P, Q>> {
        WsArg {
            metadata: self.metadata,
            pipe: Then {
                first: self.pipe,
                second: pipe,
            },
        }
    }
}

impl<P: PipeTransform<Value, Output = Value>> WsArg<P> {
    /// Decodes the value into `T`, like a DTO-typed argument with `ValidationPipe`. Fails with 400 when it does
    /// not fit.
    pub fn to<T: DeserializeOwned + Send + 'static>(self) -> WsArg<Then<P, DeserializePipe<T>>> {
        self.pipe(DeserializePipe::new())
    }
}

impl<P: PipeTransform<Value>> ParamSource for WsArg<P> {
    type Output = P::Output;

    /// Reads the data, runs the route-level pipes, then the pipes of the argument.
    async fn resolve(&self, ctx: &ExecutionContext, pipes: RoutePipes<'_>) -> Result<P::Output> {
        let args = ctx.switch_to_custom::<WsArgs>()?;
        let value = match self.metadata.data.as_deref() {
            None => args.data.clone(),
            Some(name) => args.data.get(name).cloned().unwrap_or_default(),
        };
        let value = pipes.apply(value, &self.metadata).await?;
        self.pipe.transform(value, &self.metadata).await
    }

    /// Reads a gateway context.
    fn context_type(&self) -> Option<ContextType> {
        Some(WS)
    }
}

/// Passes the client that sent the message to the handler (`@ConnectedSocket()`). No pipe applies.
pub fn connected_socket() -> impl ParamSource<Output = WsClient> {
    custom_typed(|ctx: &ExecutionContext| {
        Ok(ctx.switch_to_custom::<WsArgs>()?.get_client().clone())
    })
}

/// A reply that names its event (`WsResponse`). It is sent as `{ "event": .., "data": .. }`. Being `Serialize`,
/// it is a reply like any other value.
#[derive(Debug, Clone, Serialize)]
pub struct WsResponse<T> {
    /// The event the client listens to.
    pub event: String,
    /// What it carries.
    pub data: T,
}

impl<T> WsResponse<T> {
    /// Creates a reply for `event`.
    pub fn new(event: impl Into<String>, data: T) -> Self {
        Self {
            event: event.into(),
            data,
        }
    }
}

/// The error of a gateway (`WsException`): sent to the client as the `exception` event.
#[derive(Debug, Clone)]
pub struct WsException {
    error: ExceptionBody,
}

impl WsException {
    /// Creates the error with a message, or JSON for an object (`new WsException(error)`). A JSON object or array is
    /// sent as it is; a message becomes `{ "status": "error", "message": .. }`.
    pub fn new(error: impl Into<ExceptionBody>) -> Self {
        Self {
            error: error.into(),
        }
    }

    /// Returns the message or JSON as given (`getError`).
    pub fn get_error(&self) -> &ExceptionBody {
        &self.error
    }
}

impl fmt::Display for WsException {
    /// Writes the message, the string field `message` of a JSON object, or "Ws Exception".
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match &self.error {
            ExceptionBody::Message(message) => Some(message.as_str()),
            ExceptionBody::Json(body) => body.get("message").and_then(Value::as_str),
        };
        f.write_str(message.unwrap_or("Ws Exception"))
    }
}

impl std::error::Error for WsException {}

/// Creates the error of a refused guard: a `WsException`, as in NestJS.
pub(crate) fn forbidden(message: &'static str) -> Exception {
    WsException::new(message).into()
}

/// Returns the reply of a handler as the frame to send, or `None` when it sends nothing (`null`, `()`, `None`).
/// Fails when the reply cannot be turned into JSON.
pub(crate) fn reply_value(reply: Reply) -> Result<Option<Value>> {
    Ok(match reply.into_value()? {
        Value::Null => None,
        value => Some(value),
    })
}
