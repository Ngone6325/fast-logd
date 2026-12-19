use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use crossbeam_channel::{Sender, TrySendError};
use fast_logd_protocol::{
    decode_header, encode_header, RegisterSinkSpec, DEFAULT_SINK_ID, FRAME_BATCH,
    FRAME_REGISTER_SINK, FRAME_SYNC_ACK, FRAME_SYNC_REQ, HEADER_LEN,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinSet;

use crate::manager::SinkManager;
use crate::writer::WriterMsg;

/// Bind a Unix Domain Socket, safely removing stale socket files without touching live daemons.
///
/// Sets file permissions to `mode` (defaults to `0o600` when `None`) so only authorized users
/// on the host can submit logs.
#[cfg(unix)]
pub fn bind_unix_listener(
    path: &std::path::Path,
    mode: Option<u32>,
) -> io::Result<tokio::net::UnixListener> {
    use std::fs;
    use std::os::unix::fs::{FileTypeExt, PermissionsExt};
    use std::os::unix::net::UnixStream as StdUnixStream;

    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }

    if let Ok(meta) = fs::symlink_metadata(path) {
        if !meta.file_type().is_socket() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!(
                    "refusing to replace non-socket path '{}' with unix listener",
                    path.display()
                ),
            ));
        }
        match StdUnixStream::connect(path) {
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    format!(
                        "another fast-logd instance is already listening on '{}'",
                        path.display()
                    ),
                ));
            }
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::ConnectionRefused | io::ErrorKind::NotFound
                ) =>
            {
                fs::remove_file(path)?;
            }
            Err(err) => {
                return Err(io::Error::new(
                    err.kind(),
                    format!(
                        "failed to probe existing socket '{}': {err}",
                        path.display()
                    ),
                ));
            }
        }
    }

    let listener = tokio::net::UnixListener::bind(path)?;
    let perm = mode.unwrap_or(0o600);
    fs::set_permissions(path, fs::Permissions::from_mode(perm))?;
    Ok(listener)
}

/// Accept worker TCP connections and route framed batches to their dedicated single writers.
pub async fn run_server(
    listener: TcpListener,
    manager: Arc<SinkManager>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> io::Result<()> {
    let active_conns = Arc::new(AtomicUsize::new(0));
    let mut tasks = JoinSet::new();

    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        tokio::select! {
            accept_res = listener.accept() => {
                let (stream, peer_addr) = match accept_res {
                    Ok(v) => v,
                    Err(err) => {
                        eprintln!("[fast-logd] accept error: {err}");
                        continue;
                    }
                };
                let _ = stream.set_nodelay(true);
                let mgr = Arc::clone(&manager);
                let conn_shutdown = shutdown_rx.clone();
                let active = Arc::clone(&active_conns);

                tasks.spawn(async move {
                    active.fetch_add(1, Ordering::Relaxed);
                    if let Err(err) = handle_connection(stream, mgr, conn_shutdown).await {
                        if !is_expected_disconnect(&err) {
                            eprintln!("[fast-logd] connection {peer_addr} error: {err}");
                        }
                    }
                    active.fetch_sub(1, Ordering::Relaxed);
                });

                while tasks.try_join_next().is_some() {}
            }
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
        }
    }

    while tasks.join_next().await.is_some() {}
    Ok(())
}

/// Accept worker Unix Domain Socket connections and route framed batches to single writers.
#[cfg(unix)]
pub async fn run_unix_server(
    listener: tokio::net::UnixListener,
    manager: Arc<SinkManager>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> io::Result<()> {
    let active_conns = Arc::new(AtomicUsize::new(0));
    let mut tasks = JoinSet::new();

    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        tokio::select! {
            accept_res = listener.accept() => {
                let (stream, _peer_addr) = match accept_res {
                    Ok(v) => v,
                    Err(err) => {
                        eprintln!("[fast-logd] unix accept error: {err}");
                        continue;
                    }
                };
                let mgr = Arc::clone(&manager);
                let conn_shutdown = shutdown_rx.clone();
                let active = Arc::clone(&active_conns);

                tasks.spawn(async move {
                    active.fetch_add(1, Ordering::Relaxed);
                    if let Err(err) = handle_connection(stream, mgr, conn_shutdown).await {
                        if !is_expected_disconnect(&err) {
                            eprintln!("[fast-logd] unix connection error: {err}");
                        }
                    }
                    active.fetch_sub(1, Ordering::Relaxed);
                });

                while tasks.try_join_next().is_some() {}
            }
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
        }
    }

    while tasks.join_next().await.is_some() {}
    Ok(())
}

async fn handle_connection<S>(
    mut stream: S,
    manager: Arc<SinkManager>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut header = [0u8; HEADER_LEN];
    let mut conn_sinks: HashMap<u16, Sender<WriterMsg>> = HashMap::new();
    conn_sinks.insert(DEFAULT_SINK_ID, manager.default_sender());

    loop {
        if *shutdown_rx.borrow() {
            return Ok(());
        }

        let n = tokio::select! {
            res = stream.read(&mut header[..1]) => res?,
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    return Ok(());
                }
                continue;
            }
        };
        if n == 0 {
            return Ok(());
        }

        stream.read_exact(&mut header[1..]).await?;
        let (frame_type, payload_len) = decode_header(header)?;

        match frame_type {
            FRAME_REGISTER_SINK => {
                let mut payload = vec![0u8; payload_len];
                if payload_len > 0 {
                    stream.read_exact(&mut payload).await?;
                }
                let spec: RegisterSinkSpec = serde_json::from_slice(&payload)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                let tx = manager.get_or_create_sink(&spec)?;
                conn_sinks.insert(spec.sink_id, tx);
            }
            FRAME_BATCH => {
                let mut sink_buf = [0u8; 2];
                stream.read_exact(&mut sink_buf).await?;
                let sink_id = u16::from_be_bytes(sink_buf);
                let batch_len = payload_len - 2;

                let mut payload = vec![0u8; batch_len];
                if batch_len > 0 {
                    stream.read_exact(&mut payload).await?;
                    let tx = conn_sinks
                        .get(&sink_id)
                        .or_else(|| conn_sinks.get(&DEFAULT_SINK_ID))
                        .expect("default sink always exists");
                    send_to_writer(tx, WriterMsg::Batch(payload)).await?;
                }
            }
            FRAME_SYNC_REQ => {
                for tx in conn_sinks.values() {
                    let (ack_tx, ack_rx) = oneshot::channel();
                    send_to_writer(tx, WriterMsg::Sync(ack_tx)).await?;
                    match ack_rx.await {
                        Ok(Ok(())) => {}
                        Ok(Err(err)) => return Err(err),
                        Err(_) => {
                            return Err(io::Error::new(
                                io::ErrorKind::BrokenPipe,
                                "writer thread terminated before sync ack",
                            ));
                        }
                    }
                }
                let ack_header = encode_header(FRAME_SYNC_ACK, 0)?;
                stream.write_all(&ack_header).await?;
                stream.flush().await?;
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unexpected frame type from client: 0x{frame_type:02x}"),
                ));
            }
        }
    }
}

async fn send_to_writer(tx: &Sender<WriterMsg>, msg: WriterMsg) -> io::Result<()> {
    match tx.try_send(msg) {
        Ok(()) => Ok(()),
        Err(TrySendError::Full(msg)) => {
            let tx_clone = tx.clone();
            tokio::task::spawn_blocking(move || tx_clone.send(msg))
                .await
                .map_err(io::Error::other)?
                .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "writer channel closed"))
        }
        Err(TrySendError::Disconnected(_)) => Err(io::Error::new(
            io::ErrorKind::BrokenPipe,
            "writer channel closed",
        )),
    }
}

fn is_expected_disconnect(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::UnexpectedEof
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::writer::WriterConfig;
    use fast_logd_protocol::{
        read_frame, write_batch_frame, write_frame, write_register_sink_frame,
    };
    use std::fs;
    use std::net::TcpStream as StdTcpStream;
    use std::time::Duration;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn multi_client_multi_sink_batches_route_cleanly_without_corruption() {
        let dir =
            std::env::temp_dir().join(format!("fast_logd_multisink_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let default_path = dir.join("default.log");
        let app_path = dir.join("app.log");
        let err_path = dir.join("error.log");

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let manager = Arc::new(
            SinkManager::new(
                WriterConfig {
                    path: default_path,
                    max_file_size: 0,
                    rotate_daily: false,
                    rotate_at: None,
                    max_backups: 3,
                    retention_days: 0,
                    backup_naming: crate::writer::BackupNaming::Date,
                    compression: crate::compress::CompressionKind::None,
                    flush_bytes: 4096,
                    flush_interval: Duration::from_millis(20),
                },
                1024,
                Vec::new(),
            )
            .unwrap(),
        );

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let server_task = tokio::spawn(run_server(listener, Arc::clone(&manager), shutdown_rx));

        let mut client_handles = Vec::new();
        for worker_id in 0..4usize {
            let app_str = app_path.to_string_lossy().to_string();
            let err_str = err_path.to_string_lossy().to_string();
            client_handles.push(std::thread::spawn(move || {
                let mut conn = StdTcpStream::connect(addr).unwrap();
                conn.set_nodelay(true).unwrap();

                write_register_sink_frame(
                    &mut conn,
                    &RegisterSinkSpec {
                        sink_id: 1,
                        path: app_str,
                        max_file_size: 0,
                        rotate_daily: false,
                        rotate_at: None,
                        max_backups: 3,
                        retention_days: 0,
                        backup_naming: "date".to_string(),
                        compression: String::new(),
                    },
                )
                .unwrap();
                write_register_sink_frame(
                    &mut conn,
                    &RegisterSinkSpec {
                        sink_id: 2,
                        path: err_str,
                        max_file_size: 0,
                        rotate_daily: false,
                        rotate_at: None,
                        max_backups: 3,
                        retention_days: 0,
                        backup_naming: "date".to_string(),
                        compression: String::new(),
                    },
                )
                .unwrap();

                for batch_idx in 0..15usize {
                    let mut app_buf = Vec::new();
                    let mut err_buf = Vec::new();
                    for i in 0..10usize {
                        app_buf.extend_from_slice(
                            format!("{{\"sink\":\"app\",\"worker\":{worker_id},\"b\":{batch_idx},\"i\":{i}}}\n").as_bytes(),
                        );
                    }
                    err_buf.extend_from_slice(
                        format!("{{\"sink\":\"err\",\"worker\":{worker_id},\"b\":{batch_idx}}}\n").as_bytes(),
                    );
                    write_batch_frame(&mut conn, 1, &app_buf).unwrap();
                    write_batch_frame(&mut conn, 2, &err_buf).unwrap();
                }

                write_frame(&mut conn, FRAME_SYNC_REQ, &[]).unwrap();
                let (ft, _) = read_frame(&mut conn).unwrap().unwrap();
                assert_eq!(ft, FRAME_SYNC_ACK);
            }));
        }

        for h in client_handles {
            h.join().unwrap();
        }

        let _ = shutdown_tx.send(true);
        server_task.await.unwrap().unwrap();
        let stats = manager.shutdown_all();
        assert_eq!(stats.sink_count, 3);

        let app_lines: Vec<String> = fs::read_to_string(&app_path)
            .unwrap()
            .lines()
            .map(String::from)
            .collect();
        let err_lines: Vec<String> = fs::read_to_string(&err_path)
            .unwrap()
            .lines()
            .map(String::from)
            .collect();

        assert_eq!(app_lines.len(), 600);
        assert_eq!(err_lines.len(), 60);
        for line in &app_lines {
            assert!(line.starts_with("{\"sink\":\"app\"") && line.ends_with('}'));
        }
        for line in &err_lines {
            assert!(line.starts_with("{\"sink\":\"err\"") && line.ends_with('}'));
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn default_sink_works_and_bad_client_does_not_affect_healthy_client() {
        let dir =
            std::env::temp_dir().join(format!("fast_logd_resilience_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let default_path = dir.join("default.log");

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let manager = Arc::new(
            SinkManager::new(
                WriterConfig {
                    path: default_path.clone(),
                    max_file_size: 0,
                    rotate_daily: false,
                    rotate_at: None,
                    max_backups: 3,
                    retention_days: 0,
                    backup_naming: crate::writer::BackupNaming::Date,
                    compression: crate::compress::CompressionKind::None,
                    flush_bytes: 1024,
                    flush_interval: Duration::from_millis(20),
                },
                128,
                Vec::new(),
            )
            .unwrap(),
        );

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let server_task = tokio::spawn(run_server(listener, Arc::clone(&manager), shutdown_rx));

        // 1. Misbehaving client sends an invalid frame type and disconnects.
        std::thread::spawn(move || {
            use std::io::Write;
            let mut bad = StdTcpStream::connect(addr).unwrap();
            let _ = bad.write_all(&[0xEE, 0, 0, 0, 0]);
        })
        .join()
        .unwrap();

        // 2. Healthy client sends directly to DEFAULT_SINK_ID without registering any sink.
        std::thread::spawn(move || {
            let mut ok_conn = StdTcpStream::connect(addr).unwrap();
            write_batch_frame(&mut ok_conn, DEFAULT_SINK_ID, b"default-sink-line\n").unwrap();
            write_frame(&mut ok_conn, FRAME_SYNC_REQ, &[]).unwrap();
            let (ft, _) = read_frame(&mut ok_conn).unwrap().unwrap();
            assert_eq!(ft, FRAME_SYNC_ACK);
        })
        .join()
        .unwrap();

        let _ = shutdown_tx.send(true);
        server_task.await.unwrap().unwrap();
        manager.shutdown_all();

        assert_eq!(
            fs::read_to_string(&default_path).unwrap(),
            "default-sink-line\n"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unix_socket_bind_stale_cleanup_permissions_and_batch_delivery() {
        use std::os::unix::fs::PermissionsExt;
        use std::os::unix::net::UnixStream as StdUnixStream;

        let dir = std::env::temp_dir().join(format!("fast_logd_uds_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let default_path = dir.join("default.log");
        let sock_path = dir.join("logd.sock");

        // Refuse to overwrite a regular file.
        let regular_file = dir.join("not_a_socket");
        fs::write(&regular_file, b"keep").unwrap();
        assert_eq!(
            bind_unix_listener(&regular_file, None).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert!(regular_file.exists());

        // Bind socket with restrictive default 0600 permissions.
        let listener = bind_unix_listener(&sock_path, None).unwrap();
        let mode = fs::metadata(&sock_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        // Live listener must refuse duplicate bind with AddrInUse.
        assert_eq!(
            bind_unix_listener(&sock_path, None).unwrap_err().kind(),
            io::ErrorKind::AddrInUse
        );

        let manager = Arc::new(
            SinkManager::new(
                WriterConfig {
                    path: default_path.clone(),
                    max_file_size: 0,
                    rotate_daily: false,
                    rotate_at: None,
                    max_backups: 3,
                    retention_days: 0,
                    backup_naming: crate::writer::BackupNaming::Date,
                    compression: crate::compress::CompressionKind::None,
                    flush_bytes: 1024,
                    flush_interval: Duration::from_millis(20),
                },
                128,
                Vec::new(),
            )
            .unwrap(),
        );

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let server_task =
            tokio::spawn(run_unix_server(listener, Arc::clone(&manager), shutdown_rx));

        let sp = sock_path.clone();
        std::thread::spawn(move || {
            let mut conn = StdUnixStream::connect(&sp).unwrap();
            write_batch_frame(&mut conn, DEFAULT_SINK_ID, b"uds-hello-line\n").unwrap();
            write_frame(&mut conn, FRAME_SYNC_REQ, &[]).unwrap();
            let (ft, _) = read_frame(&mut conn).unwrap().unwrap();
            assert_eq!(ft, FRAME_SYNC_ACK);
        })
        .join()
        .unwrap();

        let _ = shutdown_tx.send(true);
        server_task.await.unwrap().unwrap();
        manager.shutdown_all();

        assert_eq!(
            fs::read_to_string(&default_path).unwrap(),
            "uds-hello-line\n"
        );

        // Stale socket left after simulated crash must be replaced cleanly.
        let listener2 = bind_unix_listener(&sock_path, Some(0o660)).unwrap();
        let mode2 = fs::metadata(&sock_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode2, 0o660);
        drop(listener2);

        let _ = fs::remove_dir_all(&dir);
    }
}
