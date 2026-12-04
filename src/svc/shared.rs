use std::time::Duration;

use claviron::edge::{Host, VhostResolver};
use claviron::runtime::AppState;
use claviron::runtime::registry::Error;
use claviron::tls::CertResolver;
use claviron::tls::auth::{
    ClientAuth, ClientTrust, create_client_auth_config,
    derive_resolver_for_hosts,
};
use claviron::tls::revocation::Revocations;
use tracing::{error, warn};

/// Raw QUIC borrows server certificates and the existing hostname mTLS policy.
/// A single Quinn endpoint has one client verifier, so all selected server
/// names must have the same trust policy; never merge different CA authorities.
pub(crate) fn prepare_chat_tls(
    state: &AppState,
    hosts: &[Host],
) -> claviron::runtime::registry::Result<rustls::ServerConfig> {
    let resolver =
        state.registry_ref().resolve::<CertResolver>().ok_or_else(|| {
            Error::msg("Chat service requires a CustomCertResolver")
        })?;

    let vhosts =
        state.registry_ref().resolve::<VhostResolver>().ok_or_else(|| {
            Error::msg(
                "Raw chat QUIC requires the prepared TLS hostname policy",
            )
        })?;
    let snapshot = vhosts.snapshot();
    let mut selected: Option<ClientAuth> = None;
    for hostname in hosts {
        let (_, host) = snapshot.resolve_exact(hostname).ok_or_else(|| {
            Error::msg(format!("Raw chat QUIC TLS hostname '{hostname}' has no configured TLS policy"))
        })?;
        if !resolver.contains(&hostname.to_string()) {
            return Err(Error::msg(format!(
                "Raw chat QUIC TLS hostname '{hostname}' has no loaded certificate"
            )));
        }
        let policy = host.tls_policy();
        let auth = required_client_auth(policy.client_auth.as_ref())?;
        if let Some(previous) = &selected {
            if previous != auth {
                return Err(Error::msg(
                    "Raw chat QUIC listener hosts must share the same client-auth CA and subject policy",
                ));
            }
        } else {
            selected = Some(auth.clone());
        }
    }
    let auth = selected.ok_or_else(|| {
        Error::msg("Raw chat QUIC listener requires TLS hostnames")
    })?;
    // The snapshot every listener's verifier consults, so a revoked client
    // certificate is refused here as it is on the Edge.
    let revocations =
        state.registry_ref().resolve::<Revocations>().ok_or_else(|| {
            Error::msg("Raw chat QUIC requires the TLS revocation snapshot")
        })?;
    let cert_names = hosts.iter().map(String::from).collect::<Vec<_>>();
    let scoped = derive_resolver_for_hosts(&cert_names, &resolver)?;
    Ok(create_client_auth_config(
        &auth,
        None,
        scoped,
        vec![super::quic::ALPN.to_vec()],
        revocations,
    )?)
}

/// The client-certificate requirement of one raw chat QUIC hostname. The
/// host must require a client certificate, and name its CA with `ca_bundle`:
/// a store authority is prepared with a listener's publication, which this
/// endpoint takes no part in.
fn required_client_auth(
    auth: Option<&ClientAuth>
) -> claviron::runtime::registry::Result<&ClientAuth> {
    let auth = auth.ok_or_else(|| {
        Error::msg(
            "Raw chat QUIC requires tls.client_auth on its TLS hostnames",
        )
    })?;
    match auth.trust() {
        ClientTrust::Bundle(path) if !path.as_os_str().is_empty() => Ok(auth),
        ClientTrust::Bundle(_) => Err(Error::msg(
            "Raw chat QUIC TLS hostname has no configured client-auth CA",
        )),
        ClientTrust::Authority(_) => Err(Error::msg(
            "Raw chat QUIC TLS hostname must name its client-auth CA with ca_bundle",
        )),
    }
}

use crate::svc::{
    MIN_IDLE_TIMEOUT_MULTIPLIER, RECOMMENDED_IDLE_TIMEOUT_MULTIPLIER,
};
pub(crate) fn validate_idle_timeout(
    mode: &'static str,
    interval_name: &'static str,
    interval: Duration,
    idle_timeout: Duration,
) -> claviron::runtime::registry::Result<()> {
    let min_allowed = interval * MIN_IDLE_TIMEOUT_MULTIPLIER;
    let recommended = interval * RECOMMENDED_IDLE_TIMEOUT_MULTIPLIER;

    if idle_timeout <= min_allowed {
        error!(
            mode,
            interval_name,
            ?interval,
            ?idle_timeout,
            ?min_allowed,
            "❌ FATAL: idle_timeout must be greater than interval"
        );
        return Err(Error::msg(format!(
            "{mode} config error: idle_timeout ({idle_timeout:?}) must be greater than {interval_name} ({interval:?})"
        )));
    }

    if idle_timeout < recommended {
        warn!(
            mode,
            interval_name,
            ?interval,
            ?idle_timeout,
            ?recommended,
            "⚠️ idle_timeout is below recommended threshold ({}x interval); connection stability may be affected",
            RECOMMENDED_IDLE_TIMEOUT_MULTIPLIER
        );
    }

    Ok(())
}

#[cfg(test)]
#[path = "../../tests/quic_tls.rs"]
mod tests;
