/// Retry a TOCTOU operation only for the specified error pattern; propagate every other result.
/// The operation may await and use `?`. Exhaustion after 32 attempts converts a mutation error
/// into the operation's error type.
/// An optional recovery block runs after the failed attempt has dropped its locals and before
/// the next attempt. It may bind the matched error's fields, await, and fail with `?`.
macro_rules! retry_on {
    ($error:pat, $operation:block) => {{
        $crate::util::retry::retry_on!($error, $operation, recover {})
    }};
    ($error:pat, $operation:block, recover $recover:block) => {{
        let mut attempts = 0;
        loop {
            match (async $operation).await {
                Err($error) => {
                    attempts += 1;
                    if attempts == 32 {
                        break Err($crate::error::MutationError::TOCTOUAttemptsExhausted.into());
                    }
                    if let Err(error) = (async { $recover; Ok(()) }).await {
                        break Err(error);
                    }
                }
                result => break result,
            }
        }
    }};
}

pub(crate) use retry_on;

#[cfg(test)]
mod tests {
    use crate::error::MutationError;
    use crate::storage;
    use crate::transaction::TransactionError;

    #[tokio::test]
    async fn recovery_receives_the_observed_state_after_the_attempt_releases_its_lock() -> Result<(), TransactionError> {
        use ankurah_proto::{Attested, EntityId, EntityState, State};

        let id = EntityId::from_bytes([1; 32]);
        let stored: Attested<EntityState> = EntityState { entity_id: id, state: State::default() }.into();
        let lock = tokio::sync::Mutex::new(());
        let mut recovered = None;
        let mut attempts = 0;
        retry_on!(TransactionError::Storage(storage::TransactionError::Conflict { observed }), {
            let _guard = lock.lock().await;
            attempts += 1;
            if recovered.is_none() {
                return Err(storage::TransactionError::Conflict { observed: [(id, Some(stored.clone()))].into() }.into());
            }
            assert_eq!(recovered.as_ref(), Some(&stored));
            Ok(())
        }, recover {
            assert!(lock.try_lock().is_ok(), "recovery must run after the attempt drops its guard");
            tokio::task::yield_now().await;
            recovered = observed.into_values().next().flatten();
        })?;
        assert_eq!(attempts, 2);
        Ok(())
    }

    #[tokio::test]
    async fn recovery_failure_stops_before_another_attempt() {
        let mut attempts = 0;
        let result: Result<(), _> = retry_on!(MutationError::WriteConflict, {
            attempts += 1;
            Err(MutationError::WriteConflict)
        }, recover {
            Err::<(), _>(MutationError::InvalidUpdate("recovery failed"))?;
        });
        assert!(matches!(result, Err(MutationError::InvalidUpdate("recovery failed"))));
        assert_eq!(attempts, 1);
    }

    #[tokio::test]
    async fn retries_only_the_selected_error_and_bounds_attempts() {
        let mut attempts = 0;
        let result = retry_on!(MutationError::WriteConflict, {
            attempts += 1;
            if attempts == 1 {
                Err(MutationError::WriteConflict)
            } else {
                Ok(7)
            }
        });
        assert_eq!(result.unwrap(), 7);
        assert_eq!(attempts, 2);

        let result: Result<(), _> = retry_on!(MutationError::WriteConflict, { Err(MutationError::InvalidUpdate("fixture")) });
        assert!(matches!(result, Err(MutationError::InvalidUpdate("fixture"))));

        attempts = 0;
        let mut recoveries = 0;
        let result: Result<(), _> = retry_on!(MutationError::WriteConflict, {
            attempts += 1;
            Err(MutationError::WriteConflict)
        }, recover {
            recoveries += 1;
        });
        assert!(matches!(result, Err(MutationError::TOCTOUAttemptsExhausted)));
        assert_eq!(attempts, 32);
        assert_eq!(recoveries, 31);
    }
}
