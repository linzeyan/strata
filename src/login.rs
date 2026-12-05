//! How a client proves which role it is (D79). STRATA_AUTH names one method for every connection,
//! as a pg_hba.conf of one line would: trust, scram-sha-256 or cert.

use std::fmt::Debug;
use std::str::FromStr;
use std::sync::Arc;

use anyhow::{Result, bail};
use async_trait::async_trait;
use aws_lc_rs::hmac;
use aws_lc_rs::rand::{SecureRandom, SystemRandom};
use pgwire::api::auth::sasl::scram::{SCRAM_ITERATIONS, ScramAuth};
use pgwire::api::auth::sasl::{SASLState, SCRAM_SHA_256_METHOD, SCRAM_SHA_256_PLUS_METHOD};
use pgwire::api::auth::{AuthSource, LoginInfo, Password, ScramKeys};
use pgwire::api::{ClientInfo, METADATA_DATABASE, METADATA_USER};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::startup::{Authentication, PasswordMessageFamily};
use x509_certificate::X509Certificate;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Method {
    Trust,
    Scram,
    Cert,
}

impl FromStr for Method {
    type Err = std::io::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "trust" => Ok(Method::Trust),
            "scram-sha-256" => Ok(Method::Scram),
            "cert" => Ok(Method::Cert),
            _ => Err(std::io::Error::other(
                "expected trust, scram-sha-256 or cert",
            )),
        }
    }
}

/// What a connection does after its startup message.
pub enum Start {
    /// It is logged in.
    Trusted,
    /// A SASL exchange of one of these mechanisms follows.
    Sasl(Vec<String>),
}

pub struct Login {
    method: Method,
    /// Plaintext connections are refused, as by a pg_hba.conf of hostssl lines only.
    tls_required: bool,
    scram: ScramAuth,
    /// The server has a certificate, which SCRAM-SHA-256-PLUS binds a TLS connection's exchange to.
    plus: bool,
}

impl Login {
    /// `certificate`: the PEM file TLS serves, if any.
    pub fn new(method: Method, tls_required: bool, certificate: Option<&[u8]>) -> Result<Self> {
        let mut mock = [0u8; 32];
        SystemRandom::new()
            .fill(&mut mock)
            .map_err(|_| anyhow::anyhow!("no randomness"))?;
        let mut scram = ScramAuth::new(Arc::new(Verifiers {
            mock: hmac::Key::new(hmac::HMAC_SHA256, &mock),
        }));
        if let Some(pem) = certificate
            && let Err(e) = scram.configure_certificate(pem)
        {
            bail!("STRATA_TLS_CERT: {e}");
        }
        Ok(Self {
            method,
            tls_required,
            scram,
            plus: certificate.is_some(),
        })
    }

    pub fn method(&self) -> Method {
        self.method
    }

    /// Refuses the connection, or says how it authenticates.
    pub fn start<C: ClientInfo>(&self, client: &C) -> PgWireResult<Start> {
        let user = user(client);
        if self.tls_required && !client.is_secure() {
            let db = client.metadata().get(METADATA_DATABASE).unwrap_or(&user);
            return Err(fatal(
                "28000",
                format!(
                    "no pg_hba.conf entry for host \"{}\", user \"{user}\", database \"{db}\", \
                     no encryption",
                    client.socket_addr().ip()
                ),
            ));
        }
        match self.method {
            Method::Trust => Ok(Start::Trusted),
            Method::Cert => {
                // rustls verified it against STRATA_TLS_CA in the handshake.
                let Some(certificate) = client.client_certificates().and_then(|c| c.first()) else {
                    return Err(fatal(
                        "28000",
                        "connection requires a valid client certificate".to_owned(),
                    ));
                };
                // As Postgres's cert method: the certificate's CN is the role.
                let name = X509Certificate::from_der(certificate.as_ref())
                    .ok()
                    .and_then(|c| c.subject_common_name());
                match name {
                    None => Err(fatal(
                        "28000",
                        format!(
                            "certificate authentication failed for user \"{user}\": client \
                             certificate contains no user name"
                        ),
                    )),
                    Some(name) if name != user => Err(fatal(
                        "28000",
                        format!("certificate authentication failed for user \"{user}\""),
                    )),
                    Some(_) => Ok(Start::Trusted),
                }
            }
            Method::Scram => Ok(Start::Sasl(self.mechanisms(client))),
        }
    }

    /// As Postgres: channel binding only where there is a channel to bind to.
    fn mechanisms<C: ClientInfo>(&self, client: &C) -> Vec<String> {
        let mut mechanisms = vec![];
        if self.plus && client.is_secure() {
            mechanisms.push(SCRAM_SHA_256_PLUS_METHOD.to_owned());
        }
        mechanisms.push(SCRAM_SHA_256_METHOD.to_owned());
        mechanisms
    }

    /// One message of the SASL exchange: the answer, and whether the client is now logged in.
    pub async fn exchange<C>(
        &self,
        client: &C,
        message: PasswordMessageFamily,
        state: &mut SASLState,
    ) -> PgWireResult<(Authentication, bool)>
    where
        C: ClientInfo + Unpin + Send,
    {
        let message = if matches!(state, SASLState::Initial) {
            let initial = message.into_sasl_initial_response()?;
            let mechanisms = self.mechanisms(client);
            if !mechanisms.contains(&initial.auth_method) {
                return Err(fatal(
                    "08P01",
                    "client selected an invalid SASL authentication mechanism".to_owned(),
                ));
            }
            // The client could have bound the channel but saw no PLUS offered: something between
            // removed it, as Postgres refuses.
            let bindable = initial
                .data
                .as_deref()
                .is_some_and(|d| d.starts_with(b"y,"));
            if bindable && mechanisms.len() > 1 {
                return Err(fatal(
                    "08P01",
                    "SCRAM channel binding negotiation error".to_owned(),
                ));
            }
            *state = SASLState::ScramClientFirstReceived;
            PasswordMessageFamily::SASLInitialResponse(initial)
        } else {
            PasswordMessageFamily::SASLResponse(message.into_sasl_response()?)
        };
        let (answer, next) = self
            .scram
            .process_scram_message(client, message, state)
            .await
            .map_err(|e| match e {
                // pgwire names SCRAM's user, which libpq leaves empty.
                PgWireError::InvalidPassword(_) => fatal(
                    "28P01",
                    format!(
                        "password authentication failed for user \"{}\"",
                        user(client)
                    ),
                ),
                e => e,
            })?;
        *state = next;
        Ok((answer, matches!(state, SASLState::Finished)))
    }
}

fn user<C: ClientInfo>(client: &C) -> String {
    client
        .metadata()
        .get(METADATA_USER)
        .cloned()
        .unwrap_or_default()
}

fn fatal(code: &str, message: String) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "FATAL".to_owned(),
        code.to_owned(),
        message,
    )))
}

/// The roles' SCRAM verifiers (roles.rs).
struct Verifiers {
    /// Makes the salt of a role without a verifier.
    mock: hmac::Key,
}

impl Debug for Verifiers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Verifiers")
    }
}

#[async_trait]
impl AuthSource for Verifiers {
    async fn get_password(&self, login: &LoginInfo) -> PgWireResult<Password> {
        let user = login.user().unwrap_or_default();
        let (salt, keys) = match crate::roles::login_verifier(&crate::roles::current(), user) {
            Some(scram) => (
                scram.salt,
                ScramKeys {
                    iterations: scram.iterations,
                    stored_key: scram.stored_key,
                    server_key: scram.server_key,
                },
            ),
            // As Postgres's mock authentication: the exchange goes on with a salt that is the
            // same for the name each time, and fails at its end, so a client cannot tell a
            // missing role, or one without a password, from a wrong password. No proof hashes to
            // an empty StoredKey.
            None => (
                hmac::sign(&self.mock, user.as_bytes()).as_ref()[..16].to_vec(),
                ScramKeys {
                    iterations: SCRAM_ITERATIONS,
                    stored_key: vec![],
                    server_key: vec![],
                },
            ),
        };
        Ok(Password::new(Some(salt), vec![]).with_scram_keys(keys))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use pgwire::api::DefaultClient;
    use pgwire::messages::startup::SASLInitialResponse;

    fn client(secure: bool) -> DefaultClient<()> {
        let mut client = DefaultClient::new("127.0.0.1:5000".parse().unwrap(), secure);
        client
            .metadata_mut()
            .insert(METADATA_USER.to_owned(), "u".to_owned());
        client
    }

    async fn first(login: &Login, secure: bool, mechanism: &str, data: &'static [u8]) -> String {
        let message = PasswordMessageFamily::SASLInitialResponse(SASLInitialResponse::new(
            mechanism.to_owned(),
            Some(Bytes::from_static(data)),
        ));
        match login
            .exchange(&client(secure), message, &mut SASLState::Initial)
            .await
        {
            Ok(_) => "ok".to_owned(),
            Err(PgWireError::UserError(e)) => format!("{} {}", e.code, e.message),
            Err(e) => format!("? {e}"),
        }
    }

    /// The suite's clients cannot strip PLUS from the offer (verify-auth.sh): a client that could
    /// bind but saw no PLUS offered is refused where the server offered it, as Postgres refuses.
    #[tokio::test]
    async fn channel_binding_is_offered_over_tls_and_cannot_be_stripped() {
        let login = Login {
            plus: true,
            ..Login::new(Method::Scram, false, None).unwrap()
        };
        assert_eq!(login.mechanisms(&client(false)), [SCRAM_SHA_256_METHOD]);
        assert_eq!(
            login.mechanisms(&client(true)),
            [SCRAM_SHA_256_PLUS_METHOD, SCRAM_SHA_256_METHOD]
        );
        assert_eq!(
            first(&login, true, SCRAM_SHA_256_METHOD, b"y,,n=,r=abc").await,
            "08P01 SCRAM channel binding negotiation error"
        );
        // Over plaintext nothing was stripped: the exchange goes on.
        assert_eq!(
            first(&login, false, SCRAM_SHA_256_METHOD, b"y,,n=,r=abc").await,
            "ok"
        );
        assert_eq!(
            first(
                &login,
                false,
                SCRAM_SHA_256_PLUS_METHOD,
                b"p=tls-server-end-point,,n=,r=abc"
            )
            .await,
            "08P01 client selected an invalid SASL authentication mechanism"
        );
    }
}
