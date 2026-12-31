#![cfg_attr(target_os = "linux", allow(unsafe_code))]

use std::time::Duration;

use tokio::sync::{mpsc, oneshot};

type SoupReply = Result<(u16, String), String>;
type SoupReq = (String, Option<CancelToken>, oneshot::Sender<SoupReply>);

const WORKER_QUEUE_CAPACITY: usize = 8;

#[derive(Clone)]
pub struct SoupWorker {
    tx: mpsc::Sender<SoupReq>,
    timeout_secs: u32,
}

struct CancelOnDrop(Option<CancelToken>);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(tok) = &self.0 {
            tok.cancel();
        }
    }
}

impl SoupWorker {
    pub fn spawn(timeout_secs: u32, proxy_url: Option<&str>) -> Self {
        let timeout_secs = timeout_secs.max(1);
        let (tx, rx) = mpsc::channel(WORKER_QUEUE_CAPACITY);
        let proxy = proxy_url
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let _ = std::thread::Builder::new()
            .name("gate-soup".to_string())
            .spawn(move || run_worker_thread(timeout_secs, proxy.as_deref(), rx));
        Self { tx, timeout_secs }
    }

    pub async fn get(&self, url: &str) -> SoupReply {
        let token = CancelToken::new();
        let mut guard = CancelOnDrop(token.clone());
        let (reply_tx, reply_rx) = oneshot::channel();
        let wait = Duration::from_secs(u64::from(self.timeout_secs));
        let fut = async {
            self.tx
                .send((url.to_owned(), token, reply_tx))
                .await
                .map_err(|_| "gate libsoup worker stopped".to_string())?;
            reply_rx
                .await
                .map_err(|_| "gate libsoup worker dropped reply".to_string())?
        };
        let res = tokio::time::timeout(wait, fut).await.map_err(|_| {
            format!(
                "gate request timed out after {}s ({url})",
                self.timeout_secs
            )
        })?;
        guard.0 = None;
        res
    }
}

#[cfg(not(target_os = "linux"))]
#[derive(Clone)]
struct CancelToken;
#[cfg(not(target_os = "linux"))]
impl CancelToken {
    fn new() -> Option<Self> {
        None
    }
    fn cancel(&self) {}
}
#[cfg(not(target_os = "linux"))]
fn run_worker_thread(_t: u32, _p: Option<&str>, mut rx: mpsc::Receiver<SoupReq>) {
    while let Some((_url, _cancel, reply_tx)) = rx.blocking_recv() {
        let _ = reply_tx.send(Err("gate libsoup transport requires Linux".to_string()));
    }
}

#[cfg(target_os = "linux")]
use linux_ffi::CancelToken;

#[cfg(target_os = "linux")]
mod linux_ffi {
    use std::ffi::{CStr, CString, c_char, c_void};
    use std::ptr;

    use super::{SoupReply, SoupReq, mpsc};

    type Ptr = *mut c_void;
    const NO_REDIRECT: u32 = 2;
    const MAX_BODY_BYTES: usize = 4_000_000;
    const READ_CHUNK_BYTES: usize = 16_384;

    #[repr(C)]
    struct GError {
        domain: u32,
        code: i32,
        message: *const c_char,
    }

    #[link(name = "libsoup-3.0.so.0", kind = "dylib", modifiers = "+verbatim")]
    unsafe extern "C" {
        fn soup_session_new() -> Ptr;
        fn soup_session_set_timeout(s: Ptr, secs: u32);
        fn soup_session_set_user_agent(s: Ptr, ua: *const c_char);
        fn soup_session_set_proxy_resolver(s: Ptr, resolver: Ptr);
        fn soup_message_new(method: *const c_char, url: *const c_char) -> Ptr;
        fn soup_message_set_flags(msg: Ptr, flags: u32);
        fn soup_message_get_request_headers(msg: Ptr) -> Ptr;
        fn soup_message_headers_replace(hdrs: Ptr, k: *const c_char, v: *const c_char);
        fn soup_session_send(s: Ptr, msg: Ptr, cancel: Ptr, err: *mut *mut GError) -> Ptr;
        fn soup_message_get_status(msg: Ptr) -> u32;
    }

    #[link(name = "libgio-2.0.so.0", kind = "dylib", modifiers = "+verbatim")]
    unsafe extern "C" {
        fn g_simple_proxy_resolver_new(proxy: *const c_char, ignore: *mut *mut c_char) -> Ptr;
        fn g_cancellable_new() -> Ptr;
        fn g_cancellable_cancel(cancel: Ptr);
        fn g_input_stream_read(s: Ptr, b: *mut u8, n: usize, c: Ptr, e: *mut *mut GError) -> isize;
        fn g_input_stream_close(s: Ptr, c: Ptr, e: *mut *mut GError) -> i32;
    }

    #[link(name = "libgobject-2.0.so.0", kind = "dylib", modifiers = "+verbatim")]
    unsafe extern "C" {
        fn g_object_ref(obj: Ptr) -> Ptr;
        fn g_object_unref(obj: Ptr);
    }

    #[link(name = "libglib-2.0.so.0", kind = "dylib", modifiers = "+verbatim")]
    unsafe extern "C" {
        fn g_uri_is_valid(uri: *const c_char, flags: u32, err: *mut *mut GError) -> i32;
        fn g_error_free(err: *mut GError);
    }

    pub(super) struct CancelToken(usize);
    impl CancelToken {
        pub(super) fn new() -> Option<Self> {
            let raw = unsafe { g_cancellable_new() };
            (!raw.is_null()).then_some(Self(raw as usize))
        }
        pub(super) fn cancel(&self) {
            unsafe { g_cancellable_cancel(self.0 as Ptr) };
        }
        fn as_ptr(&self) -> Ptr {
            self.0 as Ptr
        }
    }
    impl Clone for CancelToken {
        fn clone(&self) -> Self {
            Self(unsafe { g_object_ref(self.0 as Ptr) } as usize)
        }
    }
    impl Drop for CancelToken {
        fn drop(&mut self) {
            unsafe { g_object_unref(self.0 as Ptr) };
        }
    }

    struct GObj(Ptr);
    impl Drop for GObj {
        fn drop(&mut self) {
            unsafe { g_object_unref(self.0) };
        }
    }

    struct StreamGuard(Ptr);
    impl Drop for StreamGuard {
        fn drop(&mut self) {
            unsafe {
                let _ = g_input_stream_close(self.0, ptr::null_mut(), ptr::null_mut());
                g_object_unref(self.0);
            }
        }
    }

    fn validate_proxy_uri(proxy: &str) -> Result<CString, String> {
        let Some((scheme, rest)) = proxy.split_once("://") else {
            return Err(format!("invalid proxy URL {proxy:?}: missing scheme"));
        };
        let ok_scheme = matches!(
            scheme.to_ascii_lowercase().as_str(),
            "http" | "https" | "socks5" | "socks5h" | "socks4" | "socks4a"
        );
        if !ok_scheme || rest.trim().is_empty() {
            return Err(format!("unsupported proxy URL {proxy:?}"));
        }
        let c_proxy = CString::new(proxy).map_err(|_| "proxy URL contains NUL".to_string())?;
        let mut err: *mut GError = ptr::null_mut();
        // SAFETY: c_proxy is a valid NUL-terminated string; err is freed on failure.
        let valid = unsafe { g_uri_is_valid(c_proxy.as_ptr(), 0, &mut err) };
        if valid == 0 {
            return Err(unsafe { take_gerror(err, proxy) });
        }
        Ok(c_proxy)
    }

    struct LinuxSoupSession {
        session: GObj,
    }

    impl LinuxSoupSession {
        fn new(timeout_secs: u32, proxy_url: Option<&str>) -> Result<Self, String> {
            // SAFETY: soup_session_new returns an owned GObject reference or null.
            unsafe {
                let raw_session = soup_session_new();
                if raw_session.is_null() {
                    return Err("cannot create libsoup HTTPS session".to_string());
                }
                let session = GObj(raw_session);
                soup_session_set_timeout(session.0, timeout_secs.max(1));
                soup_session_set_user_agent(
                    session.0,
                    c"gate-pool/0.1.0 (Rust; public rates)".as_ptr(),
                );
                if let Some(proxy) = proxy_url {
                    let c_proxy = validate_proxy_uri(proxy)?;
                    let raw_res = g_simple_proxy_resolver_new(c_proxy.as_ptr(), ptr::null_mut());
                    if raw_res.is_null() {
                        return Err("cannot create libsoup proxy resolver".to_string());
                    }
                    let resolver = GObj(raw_res);
                    soup_session_set_proxy_resolver(session.0, resolver.0);
                }
                Ok(Self { session })
            }
        }

        fn get(&self, url: &str, cancel: Option<&CancelToken>) -> SoupReply {
            let c_url = CString::new(url).map_err(|_| "invalid Gate URL".to_string())?;
            let cancel_ptr = cancel.map_or(ptr::null_mut(), CancelToken::as_ptr);
            // SAFETY: session, message, and cancel_ptr stay alive throughout synchronous send & read.
            unsafe {
                let raw_msg = soup_message_new(c"GET".as_ptr(), c_url.as_ptr());
                if raw_msg.is_null() {
                    return Err(format!("libsoup rejected URL: {url}"));
                }
                let msg = GObj(raw_msg);
                soup_message_set_flags(msg.0, NO_REDIRECT);
                soup_message_headers_replace(
                    soup_message_get_request_headers(msg.0),
                    c"Accept".as_ptr(),
                    c"application/json".as_ptr(),
                );
                let mut err: *mut GError = ptr::null_mut();
                let raw_stream = soup_session_send(self.session.0, msg.0, cancel_ptr, &mut err);
                if raw_stream.is_null() {
                    return Err(take_gerror(err, url));
                }
                let stream = StreamGuard(raw_stream);
                let status = u16::try_from(soup_message_get_status(msg.0))
                    .map_err(|_| "invalid HTTP status from libsoup".to_string())?;
                read_stream_bounded(stream.0, cancel_ptr, status, url)
            }
        }
    }

    unsafe fn take_gerror(err: *mut GError, ctx: &str) -> String {
        if err.is_null() {
            return format!("gate request failed ({ctx})");
        }
        // SAFETY: err is a valid GLib GError freed immediately below.
        unsafe {
            let detail = if (*err).message.is_null() {
                "transport error".to_string()
            } else {
                CStr::from_ptr((*err).message)
                    .to_string_lossy()
                    .into_owned()
            };
            g_error_free(err);
            format!("gate request failed ({ctx}): {detail}")
        }
    }

    unsafe fn read_stream_bounded(
        stream: Ptr,
        cancel_ptr: Ptr,
        status: u16,
        url: &str,
    ) -> SoupReply {
        let mut out = Vec::new();
        let mut chunk = [0u8; READ_CHUNK_BYTES];
        loop {
            let mut err: *mut GError = ptr::null_mut();
            // SAFETY: stream is valid and chunk buffer has READ_CHUNK_BYTES writable capacity.
            let n = unsafe {
                g_input_stream_read(
                    stream,
                    chunk.as_mut_ptr(),
                    chunk.len(),
                    cancel_ptr,
                    &mut err,
                )
            };
            if n < 0 {
                return Err(unsafe { take_gerror(err, url) });
            }
            if n == 0 {
                break;
            }
            let count = usize::try_from(n).unwrap_or(0);
            if out.len().saturating_add(count) > MAX_BODY_BYTES {
                return Err(format!(
                    "gate response exceeded {MAX_BODY_BYTES} bytes ({url})"
                ));
            }
            out.extend_from_slice(&chunk[..count]);
        }
        if (200..300).contains(&status) {
            String::from_utf8(out)
                .map(|s| (status, s))
                .map_err(|_| "gate response invalid UTF-8".to_string())
        } else {
            Ok((status, String::from_utf8_lossy(&out).into_owned()))
        }
    }

    pub(super) fn run(timeout_secs: u32, proxy_url: Option<&str>, mut rx: mpsc::Receiver<SoupReq>) {
        let session_res = LinuxSoupSession::new(timeout_secs, proxy_url);
        while let Some((url, cancel, reply_tx)) = rx.blocking_recv() {
            let res = match &session_res {
                Ok(session) => session.get(&url, cancel.as_ref()),
                Err(init_err) => Err(init_err.clone()),
            };
            let _ = reply_tx.send(res);
        }
    }
}

#[cfg(target_os = "linux")]
fn run_worker_thread(timeout_secs: u32, proxy_url: Option<&str>, rx: mpsc::Receiver<SoupReq>) {
    linux_ffi::run(timeout_secs, proxy_url, rx);
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::get;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    #[cfg(target_os = "linux")]
    async fn spawn_slow_trickle_server() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/trickle", listener.local_addr().unwrap());
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut req_buf = [0u8; 512];
                let _ = sock.read(&mut req_buf).await;
                let hdr = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n";
                if sock.write_all(hdr).await.is_err() {
                    return;
                }
                for _ in 0..10 {
                    tokio::time::sleep(Duration::from_millis(350)).await;
                    if sock.write_all(b"1\r\na\r\n").await.is_err() {
                        break;
                    }
                }
            }
        });
        url
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn soup_worker_handles_200_429_slow_trickle_cancel_and_bad_proxy() {
        let app = Router::new()
            .route(
                "/ok",
                get(|headers: HeaderMap| async move {
                    let ua = headers
                        .get("user-agent")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default();
                    let accept = headers
                        .get("accept")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default();
                    assert!(ua.starts_with("gate-pool/"));
                    assert_eq!(accept, "application/json");
                    (StatusCode::OK, r#"{"code":200}"#)
                }),
            )
            .route(
                "/rl",
                get(|| async { (StatusCode::TOO_MANY_REQUESTS, "slow down") }),
            )
            .route("/huge", get(|| async { vec![b'x'; 4_100_000] }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let worker = SoupWorker::spawn(1, None);
        assert_eq!(
            worker.get(&format!("{base}/ok")).await.unwrap(),
            (200, r#"{"code":200}"#.to_string())
        );
        assert_eq!(
            worker.get(&format!("{base}/rl")).await.unwrap(),
            (429, "slow down".to_string())
        );

        let trickle_url = spawn_slow_trickle_server().await;
        let trickle_err = worker.get(&trickle_url).await.unwrap_err();
        assert!(trickle_err.contains("timed out"), "{trickle_err}");
        assert_eq!(worker.get(&format!("{base}/ok")).await.unwrap().0, 200);

        let huge_err = worker.get(&format!("{base}/huge")).await.unwrap_err();
        assert!(huge_err.contains("exceeded"), "{huge_err}");

        for bad_proxy in ["127.0.0.1:7890", "://bad", "ftp://127.0.0.1:21"] {
            let bad_worker = SoupWorker::spawn(2, Some(bad_proxy));
            assert!(bad_worker.get(&format!("{base}/ok")).await.is_err());
        }
    }
}
