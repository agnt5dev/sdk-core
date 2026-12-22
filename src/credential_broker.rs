//! How a worker AGNT5 runs reaches the credential broker.
//!
//! The broker adds a project's own key to a request, such as WhatsApp's
//! token, so the worker never holds one. The worker shows the broker its
//! short-lived credentials token instead. A language SDK asks for both here
//! before each request, so a refreshed token is always the one it sends.

use crate::error::Result;
use crate::hosted_worker_identity::{self, HostedWorkloadIdentity};
use crate::lm::key_source::CREDENTIAL_BROKER_URL_ENV;

/// The broker's address and the token this worker shows it.
///
/// The token must go to the broker only. A language SDK keeps it out of the
/// developer's code.
#[derive(Clone, PartialEq, Eq)]
pub struct BrokerAccess {
    /// The broker's base URL, with no trailing slash. A connected account is
    /// at `{base_url}/c/{label}`.
    pub base_url: String,
    /// The worker's credentials token, without the `Bearer` prefix.
    pub token: String,
}

// Hand-written so the token never reaches a log through `{:?}`.
impl std::fmt::Debug for BrokerAccess {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BrokerAccess")
            .field("base_url", &self.base_url)
            .field("token", &"<redacted>")
            .finish()
    }
}

/// The broker's address and this worker's current token.
///
/// `None` means this process has no worker credential: it isn't a deployed
/// worker AGNT5 runs, or its project can't use the broker. That doesn't change
/// while the process runs. An error means the token isn't available yet, and
/// asking again can succeed.
pub async fn access() -> Result<Option<BrokerAccess>> {
    access_from_lookup(|name| std::env::var(name).ok()).await
}

/// The broker's address alone, for a caller that only builds a URL. `None`
/// where [`access`] answers `None`.
pub fn base_url() -> Option<String> {
    configured(|name| std::env::var(name).ok()).map(|(base_url, _)| base_url)
}

async fn access_from_lookup(
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<Option<BrokerAccess>> {
    let Some((base_url, identity)) = configured(lookup) else {
        return Ok(None);
    };
    let token = hosted_worker_identity::credentials_token(identity).await?;
    Ok(Some(BrokerAccess { base_url, token }))
}

/// `AGNT5_MODEL_KEYS` isn't read: it says where model keys come from, and a
/// project can use the broker for its own services alone.
fn configured(lookup: impl Fn(&str) -> Option<String>) -> Option<(String, HostedWorkloadIdentity)> {
    let base_url = lookup(CREDENTIAL_BROKER_URL_ENV)?;
    let base_url = base_url.trim().trim_end_matches('/');
    if base_url.is_empty() {
        return None;
    }
    let identity = HostedWorkloadIdentity::from_lookup(lookup)?;
    Some((base_url.to_string(), identity))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hosted_worker_identity::{WORKLOAD_BROKER_URL_ENV, WORKLOAD_TOKEN_FILE_ENV};

    fn env(pairs: &'static [(&'static str, &'static str)]) -> impl Fn(&str) -> Option<String> {
        move |name| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.to_string())
        }
    }

    #[test]
    fn a_hosted_worker_told_of_the_broker_can_reach_it_without_brokered_model_keys() {
        let (base_url, identity) = configured(env(&[
            (
                CREDENTIAL_BROKER_URL_ENV,
                " https://credentials.agnt5.test/ ",
            ),
            (WORKLOAD_BROKER_URL_ENV, "http://broker:34189"),
            (WORKLOAD_TOKEN_FILE_ENV, "/run/agnt5-workload/token"),
        ]))
        .unwrap();
        assert_eq!(base_url, "https://credentials.agnt5.test");
        assert_eq!(identity.broker_url, "http://broker:34189");
    }

    #[tokio::test]
    async fn a_process_without_the_broker_or_an_identity_has_no_access() {
        for pairs in [
            &[][..],
            &[(CREDENTIAL_BROKER_URL_ENV, "https://credentials.agnt5.test")][..],
            &[
                (CREDENTIAL_BROKER_URL_ENV, "  "),
                (WORKLOAD_BROKER_URL_ENV, "http://broker:34189"),
                (WORKLOAD_TOKEN_FILE_ENV, "/run/agnt5-workload/token"),
            ][..],
            &[
                (WORKLOAD_BROKER_URL_ENV, "http://broker:34189"),
                (WORKLOAD_TOKEN_FILE_ENV, "/run/agnt5-workload/token"),
            ][..],
        ] {
            assert_eq!(access_from_lookup(env(pairs)).await.unwrap(), None);
        }
    }

    #[test]
    fn debug_output_never_holds_the_token() {
        let access = BrokerAccess {
            base_url: "https://credentials.agnt5.test".into(),
            token: "worker-jwt".into(),
        };
        let shown = format!("{access:?}");
        assert!(shown.contains("credentials.agnt5.test"), "{shown}");
        assert!(!shown.contains("worker-jwt"), "{shown}");
    }
}
