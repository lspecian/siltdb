//! Client authentication: none when no users are configured, otherwise
//! SCRAM-SHA-256 against the configured accounts.

use std::collections::HashMap;
use std::fmt::{self, Debug};
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;

use anyhow::{Result, bail};
use async_trait::async_trait;
use futures::Sink;
use pgwire::api::auth::noop::NoopStartupHandler;
use pgwire::api::auth::sasl::SASLAuthStartupHandler;
use pgwire::api::auth::sasl::scram::{SCRAM_ITERATIONS, ScramAuth, gen_salted_password};
use pgwire::api::auth::{
    AuthSource, DefaultServerParameterProvider, LoginInfo, Password, StartupHandler,
};
use pgwire::api::{ClientInfo, METADATA_USER};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage};

use crate::config::UserConfig;

const SALT_LEN: usize = 16;
/// Length of a SCRAM-SHA-256 salted password.
const SALTED_PASSWORD_LEN: usize = 32;

/// The connection startup sequence, with or without authentication.
pub struct Startup {
    mode: Mode,
    /// Refuse clients that did not negotiate TLS.
    require_tls: bool,
}

enum Mode {
    Trust(Trust),
    Scram {
        plain: Box<ScramHandler>,
        /// For TLS connections, when the server certificate allows channel
        /// binding.
        channel_bound: Option<Box<ScramHandler>>,
    },
}

type ScramHandler = SASLAuthStartupHandler<DefaultServerParameterProvider>;

/// Accepts every client without authentication.
pub struct Trust;

impl NoopStartupHandler for Trust {}

impl Startup {
    /// `certificate_pem` is the server's TLS certificate, if it has one. It
    /// lets SCRAM bind the exchange to the TLS channel (SCRAM-SHA-256-PLUS),
    /// which defeats a man in the middle relaying the handshake.
    pub fn new(
        users: &[UserConfig],
        certificate_pem: Option<&[u8]>,
        require_tls: bool,
    ) -> Result<Self> {
        let mode = Mode::new(users, certificate_pem)?;
        Ok(Self { mode, require_tls })
    }

    pub fn requires_password(&self) -> bool {
        matches!(self.mode, Mode::Scram { .. })
    }

    pub fn requires_tls(&self) -> bool {
        self.require_tls
    }
}

impl Mode {
    fn new(users: &[UserConfig], certificate_pem: Option<&[u8]>) -> Result<Self> {
        if users.is_empty() {
            return Ok(Self::Trust(Trust));
        }
        let mut scram = ScramAuth::new(Arc::new(Accounts::new(users)?));
        scram.set_iterations(SCRAM_ITERATIONS);
        let handler = |scram: ScramAuth| {
            let parameters = Arc::new(DefaultServerParameterProvider::default());
            Box::new(SASLAuthStartupHandler::new(parameters).with_scram(scram))
        };

        let plain = handler(scram.clone());
        // Channel binding gets a handler of its own because the mechanism
        // list is fixed per handler, and libpq aborts when it is offered
        // SCRAM-SHA-256-PLUS on a connection that is not encrypted.
        let channel_bound = certificate_pem.and_then(|pem| {
            match scram.configure_certificate(pem) {
                Ok(()) => Some(handler(scram)),
                Err(error) => {
                    // An extra, not a requirement: SCRAM-SHA-256 still works.
                    eprintln!("SCRAM channel binding disabled: {error}");
                    None
                }
            }
        });
        Ok(Self::Scram {
            plain,
            channel_bound,
        })
    }
}

#[async_trait]
impl StartupHandler for Startup {
    async fn on_startup<C>(
        &self,
        client: &mut C,
        message: PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if self.require_tls && !client.is_secure() {
            // Before any credentials are exchanged in the clear.
            return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                "FATAL".to_string(),
                "28000".to_string(), // invalid_authorization_specification
                "this server requires TLS; connect with sslmode=require".to_string(),
            ))));
        }
        match &self.mode {
            Mode::Trust(handler) => handler.on_startup(client, message).await,
            Mode::Scram {
                plain,
                channel_bound,
            } => {
                let handler = match channel_bound {
                    Some(channel_bound) if client.is_secure() => channel_bound,
                    _ => plain,
                };
                match handler.on_startup(client, message).await {
                    // The SCRAM exchange names the user from its own
                    // messages, where PostgreSQL clients leave it blank;
                    // report the user the connection was opened as.
                    Err(PgWireError::InvalidPassword(_)) => {
                        let user = client.metadata().get(METADATA_USER);
                        Err(PgWireError::InvalidPassword(
                            user.cloned().unwrap_or_default(),
                        ))
                    }
                    result => result,
                }
            }
        }
    }
}

/// The configured accounts, holding each password only in its salted SCRAM
/// form.
struct Accounts {
    passwords: HashMap<String, Password>,
    /// Keys the made-up credentials served for unknown users.
    decoy: RandomState,
}

impl Accounts {
    fn new(users: &[UserConfig]) -> Result<Self> {
        let mut passwords = HashMap::with_capacity(users.len());
        for user in users {
            if user.name.is_empty() {
                bail!("server user with an empty name");
            }
            let salt = random_bytes::<SALT_LEN>(&RandomState::new(), "");
            let salted = gen_salted_password(&user.password, &salt, SCRAM_ITERATIONS);
            let password = Password::new(Some(salt.to_vec()), salted);
            if passwords.insert(user.name.clone(), password).is_some() {
                bail!("server user {} is configured twice", user.name);
            }
        }
        Ok(Self {
            passwords,
            decoy: RandomState::new(),
        })
    }
}

// The trait requires Debug; keep credentials out of it.
impl Debug for Accounts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Accounts")
            .field("users", &self.passwords.keys())
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl AuthSource for Accounts {
    async fn get_password(&self, login: &LoginInfo) -> PgWireResult<Password> {
        let user = login.user().unwrap_or_default();
        if let Some(password) = self.passwords.get(user) {
            return Ok(password.clone());
        }
        // An unknown user gets a stable, unguessable credential rather than
        // an immediate refusal, so the exchange runs its course and fails
        // exactly like a wrong password. Otherwise the handshake would
        // reveal which user names exist.
        Ok(Password::new(
            Some(random_bytes::<SALT_LEN>(&self.decoy, user).to_vec()),
            random_bytes::<SALTED_PASSWORD_LEN>(&self.decoy, user).to_vec(),
        ))
    }
}

/// `N` bytes derived from `state`'s random keys and `seed`: the same for the
/// same pair, unpredictable without the keys.
///
/// The standard library keys each `RandomState` from OS randomness, which is
/// all a salt needs (it is public, it only has to be unique) and saves a
/// dependency on a random number generator.
fn random_bytes<const N: usize>(state: &RandomState, seed: &str) -> [u8; N] {
    let mut bytes = [0; N];
    for (index, chunk) in bytes.chunks_mut(8).enumerate() {
        let word = state.hash_one((N, index, seed)).to_be_bytes();
        chunk.copy_from_slice(&word[..chunk.len()]);
    }
    bytes
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user(name: &str, password: &str) -> UserConfig {
        UserConfig {
            name: name.to_string(),
            password: password.to_string(),
            read_only: false,
        }
    }

    async fn password_for(accounts: &Accounts, name: &str) -> Password {
        let login = LoginInfo::new(Some(name), None, "127.0.0.1".to_string());
        accounts.get_password(&login).await.unwrap()
    }

    #[test]
    fn no_users_means_no_authentication() {
        assert!(!Startup::new(&[], None, false).unwrap().requires_password());
        assert!(
            Startup::new(&[user("silt", "secret")], None, false)
                .unwrap()
                .requires_password()
        );
    }

    #[test]
    fn rejects_duplicate_and_unnamed_users() {
        assert!(Accounts::new(&[user("a", "x"), user("a", "y")]).is_err());
        assert!(Accounts::new(&[user("", "x")]).is_err());
    }

    #[tokio::test]
    async fn known_users_get_their_salted_password() {
        let accounts = Accounts::new(&[user("silt", "secret")]).unwrap();
        let password = password_for(&accounts, "silt").await;

        let salt = password.salt().unwrap();
        assert_eq!(
            password.password(),
            gen_salted_password("secret", salt, SCRAM_ITERATIONS)
        );
    }

    #[tokio::test]
    async fn unknown_users_get_a_stable_decoy() {
        let accounts = Accounts::new(&[user("silt", "secret")]).unwrap();
        let first = password_for(&accounts, "ghost").await;
        let second = password_for(&accounts, "ghost").await;
        let other = password_for(&accounts, "phantom").await;

        // Stable per name, so repeated attempts look like a real account.
        assert_eq!(first.salt(), second.salt());
        assert_eq!(first.password(), second.password());
        assert_ne!(first.salt(), other.salt());
        assert_eq!(first.salt().unwrap().len(), SALT_LEN);
        assert_eq!(first.password().len(), SALTED_PASSWORD_LEN);
    }

    #[test]
    fn debug_output_omits_credentials() {
        let accounts = Accounts::new(&[user("silt", "secret")]).unwrap();
        let debug = format!("{accounts:?}");
        assert!(debug.contains("silt"));
        assert!(!debug.contains("secret"));
        assert!(!debug.contains("salt"));
    }
}
