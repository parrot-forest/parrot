// SPDX-License-Identifier: AGPL-3.0-only
use super::{Admission, Error, Operations, Receipt, Submission};
use sqlx::PgPool;

/// Only returned after the outer transaction committed. Replay may contain
/// a pending, unresolved or terminal operation from an earlier attempt.
#[derive(Debug, PartialEq, Eq)]
pub enum DurableAdmission {
    Accepted(Receipt),
    Replay(Receipt),
}

/// Why this attempt did not admit new work. Earlier attempts may still exist.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Rejection {
    Capacity,
    Expired,
    Conflict,
    Invalid,
    Forbidden,
    Precondition,
    Contended,
    Unavailable,
    Storage,
}

#[derive(Debug, PartialEq, Eq)]
pub enum AdmissionFailure {
    Rejected(Rejection),
    /// Confirmation lost. Consult lookup under the same caller and operation.
    Unknown,
}

fn rejected(error: &Error) -> AdmissionFailure {
    use Rejection::*;
    let code = error.as_database_error().and_then(|e| e.code());
    AdmissionFailure::Rejected(match code.as_deref() {
        Some("53000") => Capacity,
        Some("PR001") => Expired,
        Some("P0003") => Conflict,
        Some("22023" | "22003" | "23514") => Invalid,
        Some("42501") => Forbidden,
        Some("55000") => Precondition,
        Some("40001" | "40P01" | "55P03") => Contended,
        None if matches!(
            error,
            Error::PoolClosed | Error::PoolTimedOut | Error::Io(_)
        ) =>
        {
            Unavailable
        }
        _ => Storage,
    })
}

fn commit_result(
    result: Result<(), Error>,
    admission: Admission,
) -> Result<DurableAdmission, AdmissionFailure> {
    result.map_err(|_| AdmissionFailure::Unknown)?;
    Ok(match admission {
        Admission::Inserted(receipt) => DurableAdmission::Accepted(receipt),
        Admission::Replay(receipt) => DurableAdmission::Replay(receipt),
    })
}

impl Operations<'_> {
    /// For a trusted preauthorized host. Takes a pool so that a nested savepoint
    /// can never be mistaken for durable admission. Use accept for additional
    /// authorization or business checks within a caller-owned transaction.
    /// Dropping this future during commit also requires reconciliation.
    pub async fn accept_and_commit(
        &self,
        pool: &PgPool,
        input: Submission<'_>,
    ) -> Result<DurableAdmission, AdmissionFailure> {
        let mut tx = pool.begin().await.map_err(|e| rejected(&e))?;
        let admission = match self.accept(&mut tx, input).await {
            Ok(result) => result,
            Err(e) => {
                // COMMIT was never submitted. No rollback result can turn
                // this attempt into a durable acceptance.
                let _ = tx.rollback().await;
                return Err(rejected(&e));
            }
        };
        commit_result(tx.commit().await, admission)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn commit_disconnect_requires_lookup_even_after_successful_insertion() {
        let pending = Receipt {
            sequence: 1,
            status: super::super::Status::Pending,
            result: None,
        };
        let lost = Error::Io(std::io::ErrorKind::UnexpectedEof.into());
        assert_eq!(
            commit_result(Err(lost), Admission::Inserted(pending)),
            Err(AdmissionFailure::Unknown)
        );
    }
}
