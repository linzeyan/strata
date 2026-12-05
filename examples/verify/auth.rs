//! Logins by STRATA_AUTH (design.md D79), with Postgres's answers: SCRAM-SHA-256 from the roles'
//! verifiers, with channel binding over TLS; client certificates whose CN is the role; plaintext
//! refused. scripts/verify-auth.sh restarts the aggregator in each mode and makes the certificates.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};

use anyhow::{Context, Result, ensure};
use aws_lc_rs::digest;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_postgres::config::{ChannelBinding, SslMode};
use tokio_postgres::tls::{self, TlsConnect};
use tokio_postgres::{NoTls, SimpleQueryMessage};
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::crypto::aws_lc_rs::default_provider;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio_rustls::rustls::{ClientConfig, RootCertStore};

use crate::common::{Report, aggregator, connect, listen};

const ROLES: &str = "au_pw, au_nopw, au_expired, au_md5, au_nologin, au_cert, au_imported";

/// The verifier of `secret` with 8192 iterations, as a Postgres with scram_iterations = 8192 keeps
/// it: SCRAM must ask the client for the count it was made with, not the 4096 of the others.
const IMPORTED: &str = "SCRAM-SHA-256$8192:c3RyYXRhLWF1dGgtc2FsdA==$\
    lgMLMk/MEk1P5z0zmZ7qybN9N4TmJIzkSWZanXvpjTQ=:GU3iDK5bLEi6coWhMLsuJaIEQSKBXHQPzWmcByeQTAA=";

/// Made while the aggregator trusts every client: one role for each way a password login fails.
pub async fn setup() -> Result<()> {
    let client = connect(&aggregator()?).await?;
    client
        .batch_execute(&format!(
            "DROP ROLE IF EXISTS {ROLES};
             CREATE ROLE au_pw LOGIN PASSWORD 'secret';
             CREATE ROLE au_nopw LOGIN;
             CREATE ROLE au_expired LOGIN PASSWORD 'secret' VALID UNTIL '2000-01-01';
             CREATE ROLE au_md5 LOGIN PASSWORD 'md5a3556571e93b0d20722ba62be61e8c2d';
             CREATE ROLE au_nologin PASSWORD 'secret';
             CREATE ROLE au_cert LOGIN;
             CREATE ROLE au_imported LOGIN PASSWORD '{IMPORTED}';"
        ))
        .await?;
    Ok(())
}

/// STRATA_AUTH=scram-sha-256, with TLS offered. The answers are Postgres 17's to the same roles
/// behind a scram-sha-256 line of pg_hba.conf.
pub async fn scram(out: &str) -> Result<()> {
    let mut report = Report::default();
    let tls = Tls::new(out, None)?;
    let failed = |user: &str| format!("28P01 password authentication failed for user \"{user}\"");
    let cases = [
        ("au_pw", "secret", None, "ok au_pw".to_owned()),
        ("au_pw", "wrong", None, failed("au_pw")),
        ("au_imported", "secret", None, "ok au_imported".to_owned()),
        // Mock authentication: no role, no password, an expired one, or an md5 one SCRAM cannot
        // use all fail as a wrong password does.
        ("au_nosuch", "secret", None, failed("au_nosuch")),
        ("au_nopw", "secret", None, failed("au_nopw")),
        ("au_expired", "secret", None, failed("au_expired")),
        ("au_md5", "secret", None, failed("au_md5")),
        (
            "au_nologin",
            "secret",
            None,
            "28000 role \"au_nologin\" is not permitted to log in".to_owned(),
        ),
        // SCRAM-SHA-256-PLUS, bound to the server's certificate.
        ("au_pw", "secret", Some(&tls), "ok au_pw".to_owned()),
        ("au_pw", "wrong", Some(&tls), failed("au_pw")),
    ];
    for (user, password, tls, expected) in cases {
        let binding = match tls {
            Some(_) => ChannelBinding::Require,
            None => ChannelBinding::Disable,
        };
        let got = login(user, Some(password), tls.cloned(), binding).await;
        let how = if tls.is_some() { "TLS" } else { "plaintext" };
        report.check(
            &format!("scram {user} {password} over {how}"),
            same(&got, &expected),
        );
    }
    report.finish()
}

/// STRATA_AUTH=cert: TLS with a certificate STRATA_TLS_CA signed, whose CN is the role.
pub async fn cert(out: &str) -> Result<()> {
    let mut report = Report::default();
    let plain = login("au_cert", None, None, ChannelBinding::Disable).await;
    report.check("cert refuses plaintext", no_hba_entry(&plain, "au_cert"));
    let cases = [
        (
            "au_cert",
            None,
            "28000 connection requires a valid client certificate",
        ),
        ("au_cert", Some("au_cert"), "ok au_cert"),
        (
            "au_pw",
            Some("au_cert"),
            "28000 certificate authentication failed for user \"au_pw\"",
        ),
        (
            "au_cert",
            Some("nocn"),
            "28000 certificate authentication failed for user \"au_cert\": client certificate \
             contains no user name",
        ),
    ];
    for (user, certificate, expected) in cases {
        let got = login(
            user,
            None,
            Some(Tls::new(out, certificate)?),
            ChannelBinding::Disable,
        )
        .await;
        let name = format!(
            "cert {user} with {}",
            certificate.unwrap_or("no certificate")
        );
        report.check(&name, same(&got, expected));
    }
    // Signed by no CA the server trusts: the handshake fails, before any role is asked about.
    let rogue = login(
        "au_cert",
        None,
        Some(Tls::new(out, Some("rogue"))?),
        ChannelBinding::Disable,
    )
    .await;
    // rustls's alert for a chain to no root it has.
    report.check(
        "cert refuses a certificate of another CA",
        if rogue.starts_with("? ") && rogue.contains("UnknownCA") {
            Ok(())
        } else {
            Err(anyhow::anyhow!("not refused by the handshake: {rogue}"))
        },
    );
    report.finish()
}

/// STRATA_AUTH=trust with STRATA_TLS_REQUIRED; drops the roles at the end.
pub async fn tls_required(out: &str) -> Result<()> {
    let mut report = Report::default();
    let plain = login("au_pw", None, None, ChannelBinding::Disable).await;
    report.check(
        "tls-required refuses plaintext",
        no_hba_entry(&plain, "au_pw"),
    );
    let tls = Tls::new(out, None)?;
    let secure = login("au_pw", None, Some(tls.clone()), ChannelBinding::Disable).await;
    report.check("tls-required serves TLS", same(&secure, "ok au_pw"));
    let dropped = async {
        let (client, connection) = config("postgres")?
            .connect_raw(socket().await?, tls)
            .await?;
        tokio::spawn(connection);
        client
            .batch_execute(&format!("DROP ROLE {ROLES}"))
            .await
            .context("drop the roles")
    }
    .await;
    report.check("drop the roles", dropped);
    report.finish()
}

fn same(got: &str, expected: &str) -> Result<()> {
    ensure!(got == expected, "got `{got}`, expected `{expected}`");
    Ok(())
}

/// Postgres's answer where only hostssl lines match: the client's address is the server's to say.
fn no_hba_entry(got: &str, user: &str) -> Result<()> {
    let db = database();
    let tail = format!("\", user \"{user}\", database \"{db}\", no encryption");
    ensure!(
        got.starts_with("28000 no pg_hba.conf entry for host \"") && got.ends_with(&tail),
        "got `{got}`"
    );
    Ok(())
}

fn database() -> String {
    std::env::var("STRATA_DATABASE").unwrap_or_else(|_| "postgres".to_owned())
}

fn config(user: &str) -> Result<tokio_postgres::Config> {
    let (host, port) = listen()?;
    let mut config = tokio_postgres::Config::new();
    config
        .host(&host)
        .port(port.parse()?)
        .user(user)
        .dbname(database());
    Ok(config)
}

async fn socket() -> Result<TcpStream> {
    let (host, port) = listen()?;
    Ok(TcpStream::connect(format!("{host}:{port}")).await?)
}

/// `ok <current_user>`, or the server's `<code> <message>`, or `? <error>` the client saw.
async fn login(
    user: &str,
    password: Option<&str>,
    tls: Option<Tls>,
    binding: ChannelBinding,
) -> String {
    let attempt = async {
        let mut config = config(user)?;
        config.channel_binding(binding);
        if let Some(password) = password {
            config.password(password);
        }
        let socket = socket().await?;
        let client = match tls {
            Some(tls) => {
                config.ssl_mode(SslMode::Require);
                let (client, connection) = config.connect_raw(socket, tls).await?;
                tokio::spawn(connection);
                client
            }
            None => {
                config.ssl_mode(SslMode::Disable);
                let (client, connection) = config.connect_raw(socket, NoTls).await?;
                tokio::spawn(connection);
                client
            }
        };
        let rows = client.simple_query("SELECT current_user").await?;
        let user = rows.iter().find_map(|m| match m {
            SimpleQueryMessage::Row(r) => r.get(0).map(str::to_owned),
            _ => None,
        });
        Ok::<_, anyhow::Error>(format!("ok {}", user.unwrap_or_default()))
    };
    match attempt.await {
        Ok(answer) => answer,
        Err(e) => match e
            .downcast_ref::<tokio_postgres::Error>()
            .and_then(|e| e.as_db_error())
        {
            Some(db) => format!("{} {}", db.code().code(), db.message()),
            None => format!("? {e:#}"),
        },
    }
}

/// TLS for tokio-postgres through rustls, which verifies the server by the suite's CA and presents
/// `client-<name>.pem` when given a name.
#[derive(Clone)]
struct Tls {
    config: Arc<ClientConfig>,
}

impl Tls {
    fn new(out: &str, client: Option<&str>) -> Result<Self> {
        let mut roots = RootCertStore::empty();
        for cert in CertificateDer::pem_file_iter(format!("{out}/ca.pem"))? {
            roots.add(cert?)?;
        }
        let builder = ClientConfig::builder_with_provider(Arc::new(default_provider()))
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots);
        let config = match client {
            Some(name) => {
                let chain = CertificateDer::pem_file_iter(format!("{out}/client-{name}.pem"))?
                    .collect::<Result<Vec<_>, _>>()?;
                let key = PrivateKeyDer::from_pem_file(format!("{out}/client-{name}-key.pem"))?;
                builder.with_client_auth_cert(chain, key)?
            }
            None => builder.with_no_client_auth(),
        };
        Ok(Self {
            config: Arc::new(config),
        })
    }
}

impl TlsConnect<TcpStream> for Tls {
    type Stream = Stream;
    type Error = std::io::Error;
    type Future = Pin<Box<dyn Future<Output = std::io::Result<Stream>> + Send>>;

    fn connect(self, stream: TcpStream) -> Self::Future {
        Box::pin(async move {
            let (host, _) = listen().map_err(std::io::Error::other)?;
            let name = ServerName::try_from(host).map_err(std::io::Error::other)?;
            let tls = TlsConnector::from(self.config)
                .connect(name, stream)
                .await?;
            Ok(Stream(tls))
        })
    }
}

struct Stream(tokio_rustls::client::TlsStream<TcpStream>);

impl tls::TlsStream for Stream {
    /// tls-server-end-point (RFC 5929): the hash of the server's certificate, SHA-256 for the
    /// ECDSA with SHA-256 one verify-auth.sh makes.
    fn channel_binding(&self) -> tls::ChannelBinding {
        match self
            .0
            .get_ref()
            .1
            .peer_certificates()
            .and_then(|c| c.first())
        {
            Some(cert) => tls::ChannelBinding::tls_server_end_point(
                digest::digest(&digest::SHA256, cert.as_ref())
                    .as_ref()
                    .to_vec(),
            ),
            None => tls::ChannelBinding::none(),
        }
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}
