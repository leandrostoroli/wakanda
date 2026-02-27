use std::sync::Arc;

use tokio::io;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

use wakanda_agent::dispatch;
use wakanda_agent::mcp_router::{McpNotification, McpRouter};
use wakanda_agent::protocol::types::{JsonRpcMessage, JsonRpcNotification};
use wakanda_agent::protocol::{methods, McpDataNotification, McpExitedNotification};
use wakanda_agent::transport::Transport;

/// Well-known vsock port the agent listens on.
#[cfg(target_os = "linux")]
const VSOCK_PORT: u32 = 1024;

/// AF_VSOCK address family (Linux).
#[cfg(target_os = "linux")]
const AF_VSOCK: i32 = 40;

/// VMADDR_CID_ANY — accept connections from any CID.
#[cfg(target_os = "linux")]
const VMADDR_CID_ANY: u32 = u32::MAX; // -1U

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .init();

    dispatch::record_start_time();

    info!("wakanda-agent starting");

    // Determine transport mode: vsock on Linux, stdio for development/testing.
    let use_vsock = cfg!(target_os = "linux") && std::env::var("WAKANDA_AGENT_STDIO").is_err();

    if use_vsock {
        #[cfg(target_os = "linux")]
        {
            run_vsock().await;
        }
    } else {
        info!("using stdio transport (development mode)");
        run_stdio().await;
    }
}

/// Run the agent with stdio transport (development/testing).
async fn run_stdio() {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let transport = Transport::new(stdin, stdout);
    let (reader, writer) = transport.split();

    info!("wakanda-agent ready, listening on stdio");
    serve(reader, writer).await;
}

/// Run the agent listening on vsock (production, inside Firecracker VM).
#[cfg(target_os = "linux")]
async fn run_vsock() {
    use std::os::unix::io::OwnedFd;

    info!(port = VSOCK_PORT, "binding vsock listener");

    // Create AF_VSOCK socket
    let fd = match create_vsock_listener(VSOCK_PORT) {
        Ok(fd) => fd,
        Err(e) => {
            error!(error = %e, "failed to create vsock listener");
            std::process::exit(1);
        }
    };

    // Convert to tokio TcpListener via std (vsock fds are compatible with
    // the generic socket API, so we can use UnixListener as a wrapper).
    // Actually, we need to use the raw fd with tokio's AsyncFd or accept
    // connections manually. We'll use a simple blocking accept in a
    // spawn_blocking since vsock accept is straightforward.
    let listener_fd = fd;

    info!(port = VSOCK_PORT, "wakanda-agent ready, listening on vsock");

    loop {
        // Accept one connection at a time (single-client model for Firecracker).
        let stream = match accept_vsock(listener_fd.as_fd()).await {
            Ok(stream) => stream,
            Err(e) => {
                error!(error = %e, "vsock accept failed");
                continue;
            }
        };

        info!("vsock connection accepted");

        let (read_half, write_half) = io::split(stream);
        let reader = wakanda_agent::transport::MessageReader::new(read_half);
        let writer = wakanda_agent::transport::MessageWriter::new(write_half);

        serve(reader, writer).await;

        info!("vsock connection closed, waiting for reconnect");
    }
}

/// Create and bind a vsock listener socket.
#[cfg(target_os = "linux")]
fn create_vsock_listener(port: u32) -> std::io::Result<std::os::unix::io::OwnedFd> {
    use std::os::unix::io::OwnedFd;

    // Create AF_VSOCK SOCK_STREAM socket
    let fd = unsafe {
        let raw = libc::socket(AF_VSOCK, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0);
        if raw < 0 {
            return Err(std::io::Error::last_os_error());
        }
        OwnedFd::from_raw_fd(raw)
    };

    // Bind to VMADDR_CID_ANY:port
    let addr = libc::sockaddr_vm {
        svm_family: AF_VSOCK as libc::sa_family_t,
        svm_reserved1: 0,
        svm_port: port,
        svm_cid: VMADDR_CID_ANY,
        svm_flags: 0,
        svm_zero: [0u8; 4],
    };

    unsafe {
        let ret = libc::bind(
            std::os::unix::io::AsRawFd::as_raw_fd(&fd),
            &addr as *const libc::sockaddr_vm as *const libc::sockaddr,
            std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t,
        );
        if ret < 0 {
            return Err(std::io::Error::last_os_error());
        }

        let ret = libc::listen(std::os::unix::io::AsRawFd::as_raw_fd(&fd), 1);
        if ret < 0 {
            return Err(std::io::Error::last_os_error());
        }
    }

    Ok(fd)
}

/// Accept a vsock connection, returning a tokio-compatible async stream.
#[cfg(target_os = "linux")]
async fn accept_vsock(
    listener: std::os::unix::io::BorrowedFd<'_>,
) -> std::io::Result<tokio::net::TcpStream> {
    use std::os::unix::io::{AsRawFd, BorrowedFd};

    let raw_fd = listener.as_raw_fd();

    // Use spawn_blocking for the blocking accept syscall
    let conn_fd = tokio::task::spawn_blocking(move || -> std::io::Result<i32> {
        let mut addr: libc::sockaddr_vm = unsafe { std::mem::zeroed() };
        let mut addr_len = std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t;

        let fd = unsafe {
            libc::accept4(
                raw_fd,
                &mut addr as *mut libc::sockaddr_vm as *mut libc::sockaddr,
                &mut addr_len,
                libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
            )
        };

        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }

        Ok(fd)
    })
    .await
    .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))??;

    // Wrap in a std TcpStream (vsock fds behave like stream sockets),
    // then convert to tokio. We use from_raw_fd which is unsafe but
    // the fd is valid and non-blocking from accept4.
    let std_stream = unsafe { std::net::TcpStream::from_raw_fd(conn_fd) };
    std_stream.set_nonblocking(true)?;
    tokio::net::TcpStream::from_std(std_stream)
}

/// Create an MCP router wired to send notifications through the given writer.
fn create_mcp_router<W>(writer: &wakanda_agent::transport::MessageWriter<W>) -> Arc<McpRouter>
where
    W: tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let notify_writer = writer.clone();
    McpRouter::new(Arc::new(move |notification| {
        let w = notify_writer.clone();
        Box::pin(async move {
            match notification {
                McpNotification::Data {
                    mcp_session_id,
                    data,
                } => {
                    let params = McpDataNotification {
                        mcp_session_id,
                        data,
                    };
                    let notif = JsonRpcNotification::new(
                        methods::MCP_DATA,
                        Some(serde_json::to_value(&params).unwrap()),
                    );
                    if let Err(e) = w.send_notification(&notif).await {
                        warn!(error = %e, "failed to send mcp.data notification");
                    }
                }
                McpNotification::Exited {
                    mcp_session_id,
                    name,
                    exit_code,
                } => {
                    let params = McpExitedNotification {
                        mcp_session_id,
                        name,
                        exit_code,
                    };
                    let notif = JsonRpcNotification::new(
                        methods::MCP_EXITED,
                        Some(serde_json::to_value(&params).unwrap()),
                    );
                    if let Err(e) = w.send_notification(&notif).await {
                        warn!(error = %e, "failed to send mcp.exited notification");
                    }
                }
            }
        })
    }))
}

/// Main serve loop: read messages and dispatch requests.
async fn serve<R, W>(mut reader: wakanda_agent::transport::MessageReader<R>, writer: wakanda_agent::transport::MessageWriter<W>)
where
    R: tokio::io::AsyncRead + Unpin + Send,
    W: tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let router = create_mcp_router(&writer);

    loop {
        match reader.next_message().await {
            Ok(Some(msg)) => match msg {
                JsonRpcMessage::Request(req) => {
                    let w = writer.clone();
                    let r = Arc::clone(&router);
                    tokio::spawn(async move {
                        dispatch::dispatch_request(req, w, r).await;
                    });
                }
                JsonRpcMessage::Notification(notif) => {
                    // Handle host-to-agent mcp.data notifications by forwarding
                    // to the target MCP server's stdin.
                    if notif.method == methods::MCP_DATA {
                        if let Some(params) = notif.params {
                            match serde_json::from_value::<McpDataNotification>(params) {
                                Ok(data) => {
                                    if let Err(e) = router
                                        .send_to_server(&data.mcp_session_id, &data.data)
                                        .await
                                    {
                                        warn!(error = %e, "failed to forward mcp.data to server");
                                    }
                                }
                                Err(e) => {
                                    warn!(error = %e, "invalid mcp.data notification params");
                                }
                            }
                        }
                    }
                }
                JsonRpcMessage::Response(_) | JsonRpcMessage::ErrorResponse(_) => {
                    // We don't expect responses from the host in this direction.
                }
            },
            Ok(None) => {
                info!("transport closed, shutting down");
                break;
            }
            Err(e) => {
                error!(error = %e, "transport error");
                break;
            }
        }
    }
}
