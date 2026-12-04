mod bootstrap;
#[allow(unused)]
pub mod config;
mod error;
mod event;
pub(crate) mod handler;
mod identity;
#[cfg(feature = "log-pipeline")]
mod log;
#[allow(unused)]
mod models;
mod presence;
pub mod svc;
pub mod types;

pub use bootstrap::register;
pub use error::{Error, Result};
pub(crate) use handler::handle_client_message;
pub use identity::{
    AvatarUrlError, AvatarUrlProvider, SessionAuthenticator, UserDirectory,
};
pub use types::client::ChatClient;
pub use types::server::ChatServer;

/// Chat on an instance: the owner of `chat.yaml`, the chat server and its web
/// service, and with the `quic` feature the QUIC service. It is defined in
/// every process; serving starts only where that file declares an ingress.
pub struct Chat;

impl claviron::Feature for Chat {
    fn define(
        definition: &mut claviron::Definition<'_>
    ) -> claviron::registry::Result<()> {
        register(definition.undeclared())
    }
}
