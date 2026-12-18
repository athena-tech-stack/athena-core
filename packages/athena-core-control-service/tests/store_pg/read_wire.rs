use super::*;

// Measures real PostgreSQL response bytes and ReadyForQuery boundaries. This local-only
// proxy lets the comparison include round trips, not an estimate from JSON response size.
pub(super) struct WireCounter {
    bytes: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    rounds: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    selects: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    accept: tokio::task::JoinHandle<()>,
}
impl WireCounter {
    pub(super) async fn connect() -> (Self, PgCoreControlStore) {
        use sqlx::postgres::{PgConnectOptions, PgSslMode};
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let options =
            PgConnectOptions::from_str(&env::var("ATHENA_TEST_DATABASE_URL").unwrap()).unwrap();
        assert!(
            matches!(options.get_host(), "127.0.0.1" | "localhost"),
            "wire benchmark requires disposable localhost PostgreSQL"
        );
        let target = format!("{}:{}", options.get_host(), options.get_port());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let bytes = Arc::new(AtomicUsize::new(0));
        let rounds = Arc::new(AtomicUsize::new(0));
        let selects = Arc::new(AtomicUsize::new(0));
        let (b, r, s) = (bytes.clone(), rounds.clone(), selects.clone());
        let accept = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let server = tokio::net::TcpStream::connect(&target).await.unwrap();
                let (mut cr, mut cw) = client.into_split();
                let (mut sr, mut sw) = server.into_split();
                let (b, r, s) = (b.clone(), r.clone(), s.clone());
                tokio::spawn(async move {
                    let upstream = async {
                        let _ = tokio::io::copy(&mut cr, &mut sw).await;
                    };
                    let downstream = async {
                        let mut buf = vec![0u8; 65536];
                        let mut frames = Vec::<u8>::new();
                        while let Ok(n) = sr.read(&mut buf).await {
                            if n == 0 {
                                break;
                            }
                            b.fetch_add(n, Ordering::Relaxed);
                            frames.extend_from_slice(&buf[..n]);
                            let mut consumed = 0;
                            while frames.len() - consumed >= 5 {
                                let size = u32::from_be_bytes(
                                    frames[consumed + 1..consumed + 5].try_into().unwrap(),
                                ) as usize
                                    + 1;
                                if frames.len() - consumed < size {
                                    break;
                                }
                                if frames[consumed] == b'Z' {
                                    r.fetch_add(1, Ordering::Relaxed);
                                }
                                // ReadyForQuery also counts SQLx pool health checks.
                                if frames[consumed] == b'C'
                                    && frames[consumed + 5..consumed + size].starts_with(b"SELECT ")
                                {
                                    s.fetch_add(1, Ordering::Relaxed);
                                }
                                consumed += size;
                            }
                            frames.drain(..consumed);
                            if cw.write_all(&buf[..n]).await.is_err() {
                                break;
                            }
                        }
                    };
                    tokio::join!(upstream, downstream);
                });
            }
        });
        let pool = PgPoolOptions::new()
            .max_connections(1)
            // Compare warmed reads on the same connection across long fixture loads.
            .idle_timeout(None)
            .max_lifetime(None)
            .connect_with(
                options
                    .host("127.0.0.1")
                    .port(port)
                    .options([("plan_cache_mode", "force_generic_plan")])
                    .ssl_mode(PgSslMode::Disable),
            )
            .await
            .unwrap();
        (
            Self {
                bytes,
                rounds,
                selects,
                accept,
            },
            PgCoreControlStore::new(pool),
        )
    }
    pub(super) fn take_selects(&self) -> usize {
        self.selects.swap(0, std::sync::atomic::Ordering::SeqCst)
    }

    pub(super) fn take(&self) -> (usize, usize) {
        use std::sync::atomic::Ordering;
        (
            self.bytes.swap(0, Ordering::SeqCst),
            self.rounds.swap(0, Ordering::SeqCst),
        )
    }
}
impl Drop for WireCounter {
    fn drop(&mut self) {
        self.accept.abort();
    }
}
