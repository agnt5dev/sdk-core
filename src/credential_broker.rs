//! How a worker AGNT5 runs reaches the credential broker.
//!
//! The broker adds a project's own key to a request, such as WhatsApp's
//! token, so the worker never holds one. The worker shows the broker its
//! short-lived credentials token instead. A language SDK asks for both here
//! before each request, so a refreshed token is always the one it sends.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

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

/// The signed proof for each run this worker holds now, by run id.
static RUN_LEASES: Mutex<Option<HashMap<String, HeldRunLease>>> = Mutex::new(None);

struct HeldRunLease {
    /// The assignment it came with. A run can come back to this worker while
    /// its earlier attempt is still ending.
    lease_id: String,
    proof: String,
}

fn with_run_leases<T>(change: impl FnOnce(&mut HashMap<String, HeldRunLease>) -> T) -> T {
    let mut leases = RUN_LEASES.lock().unwrap_or_else(PoisonError::into_inner);
    change(leases.get_or_insert_default())
}

/// The newest signed proof that this worker holds the run, which the broker
/// needs before it uses the account of the person the run acts for.
///
/// `None` for a run that acts for nobody, for one this worker doesn't hold,
/// and from a runtime that signs none. The proof must go to the broker only: a
/// language SDK keeps it out of the developer's code.
pub fn run_lease(run_id: &str) -> Option<String> {
    with_run_leases(|leases| leases.get(run_id).map(|held| held.proof.clone()))
        .filter(|proof| !proof.is_empty())
}

/// Keeps a run's proof until dropped, when the run has ended.
pub(crate) struct RunLeaseGuard {
    run_id: String,
    lease_id: String,
}

/// Keep the proof an assignment came with. One that came with none is held too:
/// a runtime upgraded during the run brings the first proof with a renewal.
pub(crate) fn hold_run_lease(run_id: &str, lease_id: &str, proof: String) -> RunLeaseGuard {
    with_run_leases(|leases| {
        let lease_id = lease_id.to_string();
        leases.insert(run_id.to_string(), HeldRunLease { lease_id, proof });
    });
    RunLeaseGuard {
        run_id: run_id.to_string(),
        lease_id: lease_id.to_string(),
    }
}

/// Replace the proof with the one a renewal brought. One that brought none
/// leaves the old, which works until its own end. A run that has ended keeps
/// nothing.
pub(crate) fn renew_run_lease(run_id: &str, lease_id: &str, proof: String) {
    if proof.is_empty() {
        return;
    }
    with_run_leases(|leases| {
        if let Some(held) = leases
            .get_mut(run_id)
            .filter(|held| held.lease_id == lease_id)
        {
            held.proof = proof;
        }
    });
}

impl Drop for RunLeaseGuard {
    fn drop(&mut self) {
        with_run_leases(|leases| {
            if leases
                .get(&self.run_id)
                .is_some_and(|held| held.lease_id == self.lease_id)
            {
                leases.remove(&self.run_id);
            }
        });
    }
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
    fn a_renewal_brings_the_first_proof_of_a_run_that_started_without_one() {
        let held = hold_run_lease("upgraded", "lease-1", String::new());
        assert_eq!(run_lease("upgraded"), None);
        renew_run_lease("upgraded", "lease-1", "proof-1".into());
        assert_eq!(run_lease("upgraded").as_deref(), Some("proof-1"));
        drop(held);
        assert_eq!(run_lease("upgraded"), None);
    }

    // The map is the process's, so each test uses run ids of its own.
    #[test]
    fn a_run_keeps_its_newest_proof_until_it_ends() {
        let one = hold_run_lease("keeps-1", "lease-1", "proof-1".into());
        let _two = hold_run_lease("keeps-2", "lease-2", "proof-2".into());
        renew_run_lease("keeps-1", "lease-1", "proof-1b".into());
        assert_eq!(run_lease("keeps-1").as_deref(), Some("proof-1b"));
        assert_eq!(run_lease("keeps-2").as_deref(), Some("proof-2"));

        // An older runtime's renewal brings none.
        renew_run_lease("keeps-1", "lease-1", String::new());
        assert_eq!(run_lease("keeps-1").as_deref(), Some("proof-1b"));

        drop(one);
        assert_eq!(run_lease("keeps-1"), None);
        // A renewal that was on its way doesn't bring it back.
        renew_run_lease("keeps-1", "lease-1", "proof-1c".into());
        assert_eq!(run_lease("keeps-1"), None);
        assert_eq!(run_lease("keeps-2").as_deref(), Some("proof-2"));
    }

    #[test]
    fn a_run_that_comes_back_has_only_its_new_assignments_proof() {
        let first = hold_run_lease("back", "lease-1", "proof-1".into());
        let second = hold_run_lease("back", "lease-2", "proof-2".into());
        renew_run_lease("back", "lease-1", "late".into());
        drop(first);
        assert_eq!(run_lease("back").as_deref(), Some("proof-2"));
        drop(second);

        let _first = hold_run_lease("back", "lease-3", "proof-3".into());
        let _second = hold_run_lease("back", "lease-4", String::new());
        assert_eq!(
            run_lease("back"),
            None,
            "the new assignment acts for nobody"
        );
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
