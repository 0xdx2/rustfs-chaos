use std::time::Duration;
use tokio::time::sleep;

/// Retry `f` up to `max_attempts` times with exponential back-off starting at
/// `base_delay`.  The delay doubles each attempt and is capped at 32×base.
/// Returns the first `Ok` value, or the last `Err` after all attempts fail.
#[allow(dead_code)]
pub async fn retry_with_backoff<F, Fut, T, E>(
    mut f: F,
    max_attempts: u32,
    base_delay: Duration,
) -> Result<T, E>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
{
    assert!(max_attempts > 0, "max_attempts must be > 0");
    let mut last_err: Option<E> = None;

    for attempt in 0..max_attempts {
        match f().await {
            Ok(v) => return Ok(v),
            Err(e) => {
                if attempt + 1 < max_attempts {
                    let factor = 2u32.pow(attempt.min(5)); // cap exponent at 5 → 32×
                    sleep(base_delay * factor).await;
                }
                last_err = Some(e);
            }
        }
    }

    Err(last_err.unwrap())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;

    #[tokio::test]
    async fn succeeds_on_second_attempt() {
        let calls = Arc::new(AtomicU32::new(0));
        let calls2 = calls.clone();
        let result = retry_with_backoff(
            move || {
                let c = calls2.clone();
                async move {
                    let n = c.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        Err("first try fails")
                    } else {
                        Ok("ok")
                    }
                }
            },
            3,
            Duration::from_millis(1),
        )
        .await;
        assert_eq!(result, Ok("ok"));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}
