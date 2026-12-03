//! Client authentication: none when no users are configured, otherwise
//! SCRAM-SHA-256 against the configured accounts.

use std::collections::HashMap;
use std::fmt::{self, Debug};
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use futures::Sink;
use pgwire::api::auth::sasl::SASLAuthStartupHandler;
use pgwire::api::auth::sasl::scram::{
    SCRAM_ITERATIONS, ScramAuth, ScramSecret, gen_salted_password,
};
use pgwire::api::auth::{
    AuthSource, DefaultServerParameterProvider, LoginInfo, Password, StartupHandler,
    finish_authentication, protocol_negotiation, save_startup_parameters_to_metadata,
};
use pgwire::api::{ClientInfo, METADATA_USER, PidSecretKeyGenerator, RandomPidSecretKeyGenerator};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage};

use crate::config::UserConfig;

const SALT_LEN: usize = 16;
/// Length of a SCRAM-SHA-256 key.
const KEY_LEN: usize = 32;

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
pub struct Trust {
    pids: RandomPidSecretKeyGenerator,
}

/// The parameters reported to every client after it has logged in.
///
/// pgwire reports its own version in `server_version`
/// (`16.6-pgwire-...`); clients that read the version as a number, as
/// some drivers and tools do, expect PostgreSQL's plain form.
pub fn server_parameters() -> DefaultServerParameterProvider {
    let mut parameters = DefaultServerParameterProvider::default();
    parameters.server_version = SERVER_VERSION.to_string();
    parameters
}

/// The PostgreSQL version siltdb presents itself as.
pub const SERVER_VERSION: &str = "16.6";

#[async_trait]
impl StartupHandler for Trust {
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
        // As pgwire's handler for no authentication does, with siltdb's
        // parameters.
        if let PgWireFrontendMessage::Startup(startup) = &message {
            protocol_negotiation(client, startup).await?;
            save_startup_parameters_to_metadata(client, startup);
            let (pid, secret_key) = self.pids.generate(client);
            client.set_pid_and_secret_key(pid, secret_key);
            finish_authentication(client, &server_parameters()).await?;
        }
        Ok(())
    }
}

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
            return Ok(Self::Trust(Trust {
                pids: RandomPidSecretKeyGenerator::default(),
            }));
        }
        let mut scram = ScramAuth::new(Arc::new(Accounts::new(users)?));
        scram.set_iterations(SCRAM_ITERATIONS);
        let handler = |scram: ScramAuth| {
            let parameters = Arc::new(server_parameters());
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

/// The configured accounts, holding each password only as a SCRAM verifier:
/// what PostgreSQL stores, from which the password cannot be recovered.
struct Accounts {
    verifiers: HashMap<String, Verifier>,
    /// Keys the made-up credentials served for unknown users.
    decoy: RandomState,
}

/// A SCRAM-SHA-256 verifier.
#[derive(Clone, PartialEq, Eq)]
pub struct Verifier {
    salt: Vec<u8>,
    iterations: usize,
    stored_key: Vec<u8>,
    server_key: Vec<u8>,
}

impl Verifier {
    const PREFIX: &str = "SCRAM-SHA-256$";

    /// Derives the verifier of `password` with a new random salt.
    pub fn of_password(password: &str) -> Self {
        let salt = random_bytes::<SALT_LEN>(&RandomState::new(), "").to_vec();
        let salted = gen_salted_password(password, &salt, SCRAM_ITERATIONS);
        Self::from(ScramSecret::verifier_from_salted_password(
            salt,
            salted,
            SCRAM_ITERATIONS,
        ))
    }

    /// Reads PostgreSQL's form of a verifier:
    /// `SCRAM-SHA-256$<iterations>:<salt>$<StoredKey>:<ServerKey>`, with the
    /// salt and keys in base64.
    pub fn parse(text: &str) -> Result<Self> {
        let malformed = || {
            anyhow!(
                "a password hash must look like \
                 SCRAM-SHA-256$<iterations>:<salt>$<StoredKey>:<ServerKey>"
            )
        };
        let rest = text
            .trim()
            .strip_prefix(Self::PREFIX)
            .ok_or_else(malformed)?;
        let (parameters, keys) = rest.split_once('$').ok_or_else(malformed)?;
        let (iterations, salt) = parameters.split_once(':').ok_or_else(malformed)?;
        let (stored_key, server_key) = keys.split_once(':').ok_or_else(malformed)?;
        let decode = |part: &str| STANDARD.decode(part).map_err(|_| malformed());
        let verifier = Self {
            iterations: iterations.parse().map_err(|_| malformed())?,
            salt: decode(salt)?,
            stored_key: decode(stored_key)?,
            server_key: decode(server_key)?,
        };
        let key_lengths = [verifier.stored_key.len(), verifier.server_key.len()];
        if verifier.iterations == 0 || verifier.salt.is_empty() || key_lengths != [32, 32] {
            return Err(malformed());
        }
        Ok(verifier)
    }

    fn secret(&self) -> ScramSecret {
        ScramSecret::Verifier {
            salt: self.salt.clone(),
            iterations: self.iterations,
            stored_key: self.stored_key.clone(),
            server_key: self.server_key.clone(),
        }
    }
}

impl From<ScramSecret> for Verifier {
    fn from(secret: ScramSecret) -> Self {
        match secret {
            ScramSecret::Verifier {
                salt,
                iterations,
                stored_key,
                server_key,
            } => Self {
                salt,
                iterations,
                stored_key,
                server_key,
            },
            ScramSecret::SaltedPassword {
                salt,
                salted_password,
            } => Self::from(ScramSecret::verifier_from_salted_password(
                salt,
                salted_password,
                SCRAM_ITERATIONS,
            )),
        }
    }
}

impl fmt::Display for Verifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}{}:{}${}:{}",
            Self::PREFIX,
            self.iterations,
            STANDARD.encode(&self.salt),
            STANDARD.encode(&self.stored_key),
            STANDARD.encode(&self.server_key)
        )
    }
}

impl Accounts {
    fn new(users: &[UserConfig]) -> Result<Self> {
        let mut verifiers = HashMap::with_capacity(users.len());
        for user in users {
            if user.name.is_empty() {
                bail!("server user with an empty name");
            }
            let verifier = match (&user.password, &user.password_hash) {
                (Some(password), None) => Verifier::of_password(password),
                (None, Some(hash)) => {
                    Verifier::parse(hash).with_context(|| format!("server user {}", user.name))?
                }
                _ => bail!(
                    "server user {} needs exactly one of password and password_hash",
                    user.name
                ),
            };
            if verifiers.insert(user.name.clone(), verifier).is_some() {
                bail!("server user {} is configured twice", user.name);
            }
        }
        Ok(Self {
            verifiers,
            decoy: RandomState::new(),
        })
    }

    fn verifier(&self, user: &str) -> Verifier {
        if let Some(verifier) = self.verifiers.get(user) {
            return verifier.clone();
        }
        // An unknown user gets a stable, unguessable credential rather than
        // an immediate refusal, so the exchange runs its course and fails
        // exactly like a wrong password. Otherwise the handshake would
        // reveal which user names exist.
        Verifier {
            salt: random_bytes::<SALT_LEN>(&self.decoy, user).to_vec(),
            iterations: SCRAM_ITERATIONS,
            stored_key: random_bytes::<KEY_LEN>(&self.decoy, &format!("stored {user}")).to_vec(),
            server_key: random_bytes::<KEY_LEN>(&self.decoy, &format!("server {user}")).to_vec(),
        }
    }
}

// The trait requires Debug; keep credentials out of it.
impl Debug for Accounts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Accounts")
            .field("users", &self.verifiers.keys())
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl AuthSource for Accounts {
    /// Only SCRAM is offered, which asks for [`Self::get_scram_secret`];
    /// no password is kept to hand out.
    async fn get_password(&self, login: &LoginInfo) -> PgWireResult<Password> {
        Err(PgWireError::InvalidPassword(
            login.user().unwrap_or_default().to_owned(),
        ))
    }

    async fn get_scram_secret(&self, login: &LoginInfo) -> PgWireResult<(ScramSecret, Option<()>)> {
        let user = login.user().unwrap_or_default();
        Ok((self.verifier(user).secret(), None))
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

    /// The verifier of the password "pencil" with the salt of RFC 7677's
    /// example, computed independently of this code.
    const PENCIL: &str = "SCRAM-SHA-256$4096:W22ZaJ0SNY7soEsUEjb6gQ==$\
                          WG5d8oPm3OtcPnkdi4Uo7BkeZkBFzpcXkuLmtbsT4qY=:\
                          wfPLwcE6nTWhTAmQ7tl2KeoiWGPlZqQxSrmfPwDl2dU=";

    fn user(name: &str, password: &str) -> UserConfig {
        UserConfig {
            name: name.to_string(),
            password: Some(password.to_string()),
            password_hash: None,
            read_only: false,
        }
    }

    fn hashed_user(name: &str, hash: &str) -> UserConfig {
        UserConfig {
            password: None,
            password_hash: Some(hash.to_string()),
            ..user(name, "")
        }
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
    fn rejects_duplicate_unnamed_and_ambiguous_users() {
        assert!(Accounts::new(&[user("a", "x"), user("a", "y")]).is_err());
        assert!(Accounts::new(&[user("", "x")]).is_err());
        let both = UserConfig {
            password_hash: Some(PENCIL.to_string()),
            ..user("a", "x")
        };
        let neither = UserConfig {
            password: None,
            ..user("a", "x")
        };
        assert!(Accounts::new(&[both]).is_err());
        assert!(Accounts::new(&[neither]).is_err());
    }

    #[test]
    fn postgres_verifiers_are_read_and_written_back_unchanged() {
        let verifier = Verifier::parse(PENCIL).unwrap();
        assert_eq!(verifier.iterations, 4096);
        assert_eq!(verifier.to_string(), PENCIL);

        // A password configured in plain text ends up as the same verifier.
        let salted = gen_salted_password("pencil", &verifier.salt, 4096);
        let derived = Verifier::from(ScramSecret::verifier_from_salted_password(
            verifier.salt.clone(),
            salted,
            4096,
        ));
        assert!(derived == verifier);
    }

    #[test]
    fn malformed_verifiers_are_refused() {
        for text in [
            "",
            "pencil",
            "md5abcdef",
            "SCRAM-SHA-256$4096:c2FsdA==",
            "SCRAM-SHA-256$0:c2FsdA==$AAAA:AAAA",
            "SCRAM-SHA-256$4096:c2FsdA==$not base64:AAAA",
            // Keys that are not 32 bytes.
            "SCRAM-SHA-256$4096:c2FsdA==$AAAA:AAAA",
        ] {
            assert!(Verifier::parse(text).is_err(), "{text}");
        }
        let error = Accounts::new(&[hashed_user("etl", "md5abc")])
            .err()
            .unwrap();
        assert!(format!("{error:#}").contains("etl"), "{error:#}");
    }

    #[test]
    fn unknown_users_get_a_stable_decoy() {
        let accounts = Accounts::new(&[hashed_user("silt", PENCIL)]).unwrap();
        let first = accounts.verifier("ghost");
        let second = accounts.verifier("ghost");
        let other = accounts.verifier("phantom");

        // Stable per name, so repeated attempts look like a real account.
        assert!(first == second);
        assert!(first != other);
        assert_eq!(first.salt.len(), SALT_LEN);
        assert_eq!(first.stored_key.len(), KEY_LEN);
        assert!(accounts.verifier("silt") == Verifier::parse(PENCIL).unwrap());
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
