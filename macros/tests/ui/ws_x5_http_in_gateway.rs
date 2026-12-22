//! WS-X5: attributes of HTTP routes and of microservices in a gateway.

#![allow(unused_variables)]

use pravel::prelude::*;
use pravel_websockets_macros::gateway;

/// Gateway with other routes.
#[injectable]
struct Chat;

#[gateway]
#[version("1")]
impl Chat {
    /// Is an HTTP route; its parameter needs no error of its own.
    #[get("cats/:id")]
    async fn find(&self, #[param("id")] id: i64) {}

    /// Is a handler of a microservice.
    #[message_pattern("sum")]
    async fn sum(&self, #[payload] numbers: Vec<i64>) {}

    /// Is a handler and an HTTP route.
    #[subscribe_message("both")]
    #[pravel::post]
    async fn both(&self) {}

    /// Reads parts of an HTTP request, and has a status.
    #[subscribe_message("parts")]
    #[http_code(StatusCode::OK)]
    async fn parts(
        &self,
        #[body] dto: String,
        #[query("page")] page: i64,
        #[header("x-role")] role: String,
        #[ctx] ctx: String,
    ) {
    }
}

/// Never runs.
fn main() {}
