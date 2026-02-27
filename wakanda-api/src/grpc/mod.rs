use std::sync::Arc;

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use tracing::warn;

use wakanda_core::error::WakandaError;
use wakanda_core::exec::{ExecEvent as CoreExecEvent, OutputStream as CoreOutputStream};
use wakanda_core::SessionManager;

pub mod pb {
    tonic::include_proto!("wakanda");
}

use pb::exec_service_server::ExecService;
use pb::sandbox_service_server::SandboxService;

// Re-export the generated server types for main.rs wiring.
pub use pb::exec_service_server::ExecServiceServer;
pub use pb::sandbox_service_server::SandboxServiceServer;

/// Shared state for gRPC service implementations.
pub struct GrpcState {
    pub session_manager: Arc<SessionManager>,
}

// ─── Conversions: WakandaError → tonic::Status ─────────────────────

fn to_status(err: WakandaError) -> Status {
    match err {
        WakandaError::SessionNotFound(ref id) => {
            Status::not_found(format!("session not found: {id}"))
        }
        WakandaError::SandboxNotFound(ref id) => {
            Status::not_found(format!("sandbox not found: {id}"))
        }
        WakandaError::SessionAlreadyExists(ref id) => {
            Status::already_exists(format!("session already exists: {id}"))
        }
        WakandaError::PoolExhausted => {
            Status::unavailable("no pre-warmed containers available")
        }
        WakandaError::ExecFailed(ref msg) => {
            Status::internal(format!("exec failed: {msg}"))
        }
        WakandaError::ExecTimeout(secs) => {
            Status::deadline_exceeded(format!("command timed out after {secs} seconds"))
        }
        WakandaError::PackageInstallFailed(ref msg) => {
            Status::internal(format!("package install failed: {msg}"))
        }
        _ => {
            warn!(error = %err, "gRPC internal error");
            Status::internal(err.to_string())
        }
    }
}

// ─── Conversions: domain ↔ protobuf ────────────────────────────────

fn sandbox_status_to_proto(status: &wakanda_core::model::SandboxStatus) -> i32 {
    match status {
        wakanda_core::model::SandboxStatus::Creating => pb::SandboxStatus::Creating.into(),
        wakanda_core::model::SandboxStatus::Running => pb::SandboxStatus::Running.into(),
        wakanda_core::model::SandboxStatus::Stopping => pb::SandboxStatus::Stopping.into(),
        wakanda_core::model::SandboxStatus::Destroyed => pb::SandboxStatus::Destroyed.into(),
        wakanda_core::model::SandboxStatus::Error => pb::SandboxStatus::Error.into(),
    }
}

fn sandbox_info_to_proto(info: &wakanda_core::model::SandboxInfo) -> pb::SessionInfo {
    pb::SessionInfo {
        sandbox_id: info.sandbox_id.clone(),
        session_id: info.session_id.clone(),
        status: sandbox_status_to_proto(&info.status),
        created_at: Some(prost_types::Timestamp {
            seconds: info.created_at.timestamp(),
            nanos: info.created_at.timestamp_subsec_nanos() as i32,
        }),
        last_activity: Some(prost_types::Timestamp {
            seconds: info.last_activity.timestamp(),
            nanos: info.last_activity.timestamp_subsec_nanos() as i32,
        }),
        inactivity_timeout_secs: info.inactivity_timeout_secs,
        container_id: info.container_id.clone().unwrap_or_default(),
        network_id: info.network_id.clone().unwrap_or_default(),
        ports: info.ports.iter().map(|(&k, &v)| (k as u32, v as u32)).collect(),
        mcp_servers: info
            .mcp_servers
            .iter()
            .map(|s| pb::McpServerInfo {
                name: s.name.clone(),
                pid: s.pid.unwrap_or(0),
                command: s.command.clone(),
                running: s.running,
            })
            .collect(),
    }
}

fn proto_to_network_mode(nm: i32) -> wakanda_core::model::NetworkMode {
    match pb::NetworkMode::try_from(nm) {
        Ok(pb::NetworkMode::None) => wakanda_core::model::NetworkMode::None,
        Ok(pb::NetworkMode::Host) => wakanda_core::model::NetworkMode::Host,
        _ => wakanda_core::model::NetworkMode::Bridge,
    }
}

fn proto_to_package_manager(pm: i32) -> Result<wakanda_core::model::PackageManager, Status> {
    match pb::PackageManager::try_from(pm) {
        Ok(pb::PackageManager::Apt) => Ok(wakanda_core::model::PackageManager::Apt),
        Ok(pb::PackageManager::Pip) => Ok(wakanda_core::model::PackageManager::Pip),
        Ok(pb::PackageManager::Npm) => Ok(wakanda_core::model::PackageManager::Npm),
        _ => Err(Status::invalid_argument("invalid or unspecified package manager")),
    }
}

/// Convert a core `ExecEvent` to its protobuf representation.
fn core_event_to_proto(event: CoreExecEvent) -> pb::ExecEvent {
    match event {
        CoreExecEvent::Output(chunk) => pb::ExecEvent {
            event: Some(pb::exec_event::Event::Output(pb::OutputChunk {
                stream: match chunk.stream {
                    CoreOutputStream::Stdout => pb::OutputStream::Stdout.into(),
                    CoreOutputStream::Stderr => pb::OutputStream::Stderr.into(),
                },
                data: chunk.data,
            })),
        },
        CoreExecEvent::Completed(completion) => pb::ExecEvent {
            event: Some(pb::exec_event::Event::Completed(pb::ExecCompleted {
                exit_code: completion.exit_code,
            })),
        },
        CoreExecEvent::Error { message } => pb::ExecEvent {
            event: Some(pb::exec_event::Event::Error(pb::ExecError { message })),
        },
    }
}

/// Spawn a task that forwards `ExecEvent`s from an `ExecStream` into a
/// gRPC-compatible `mpsc::Sender`.
fn spawn_stream_forwarder(
    mut stream: wakanda_core::exec::ExecStream,
    tx: mpsc::Sender<Result<pb::ExecEvent, Status>>,
) {
    tokio::spawn(async move {
        while let Some(event) = stream.rx.recv().await {
            let proto_event = core_event_to_proto(event);
            if tx.send(Ok(proto_event)).await.is_err() {
                break; // client disconnected
            }
        }
    });
}

// ─── SandboxService Implementation ─────────────────────────────────

pub struct SandboxServiceImpl {
    pub state: Arc<GrpcState>,
}

#[tonic::async_trait]
impl SandboxService for SandboxServiceImpl {
    async fn create_session(
        &self,
        request: Request<pb::CreateSessionRequest>,
    ) -> Result<Response<pb::SessionResponse>, Status> {
        let req = request.into_inner();

        let config = req.config.map(|c| wakanda_core::model::SandboxConfig {
            image: if c.image.is_empty() {
                "wakanda-base:latest".to_string()
            } else {
                c.image
            },
            cpu_limit: if c.cpu_limit == 0.0 { Some(1.0) } else { Some(c.cpu_limit) },
            memory_limit: if c.memory_limit == 0 {
                Some(512 * 1024 * 1024)
            } else {
                Some(c.memory_limit)
            },
            inactivity_timeout_secs: if c.inactivity_timeout_secs == 0 {
                600
            } else {
                c.inactivity_timeout_secs
            },
            env: c.env,
            bind_mounts: c
                .bind_mounts
                .into_iter()
                .map(|bm| wakanda_core::model::BindMount {
                    host_path: bm.host_path,
                    container_path: bm.container_path,
                    read_only: bm.read_only,
                })
                .collect(),
            network_mode: proto_to_network_mode(c.network_mode),
        });

        let domain_req = wakanda_core::model::CreateSessionRequest {
            session_id: req.session_id,
            config,
        };

        let info = self
            .state
            .session_manager
            .create_session(domain_req)
            .await
            .map_err(to_status)?;

        Ok(Response::new(pb::SessionResponse {
            session: Some(sandbox_info_to_proto(&info)),
        }))
    }

    async fn destroy_session(
        &self,
        request: Request<pb::DestroySessionRequest>,
    ) -> Result<Response<pb::DestroySessionResponse>, Status> {
        let req = request.into_inner();
        self.state
            .session_manager
            .destroy_session(&req.session_id)
            .await
            .map_err(to_status)?;
        Ok(Response::new(pb::DestroySessionResponse {}))
    }

    async fn list_sessions(
        &self,
        _request: Request<pb::ListSessionsRequest>,
    ) -> Result<Response<pb::ListSessionsResponse>, Status> {
        let sessions = self.state.session_manager.list_sessions();
        Ok(Response::new(pb::ListSessionsResponse {
            sessions: sessions.iter().map(sandbox_info_to_proto).collect(),
        }))
    }

    async fn get_session(
        &self,
        request: Request<pb::GetSessionRequest>,
    ) -> Result<Response<pb::SessionResponse>, Status> {
        let req = request.into_inner();
        let info = self
            .state
            .session_manager
            .get_session(&req.session_id)
            .map_err(to_status)?;
        Ok(Response::new(pb::SessionResponse {
            session: Some(sandbox_info_to_proto(&info)),
        }))
    }
}

// ─── ExecService Implementation ────────────────────────────────────

pub struct ExecServiceImpl {
    pub state: Arc<GrpcState>,
}

#[tonic::async_trait]
impl ExecService for ExecServiceImpl {
    async fn run_command(
        &self,
        request: Request<pb::RunCommandRequest>,
    ) -> Result<Response<pb::ExecResponse>, Status> {
        let req = request.into_inner();

        let exec_req = wakanda_core::model::ExecRequest {
            command: req.command,
            args: req.args,
            working_dir: req.working_dir,
            env: req.env,
            timeout_secs: req.timeout_secs,
        };

        let result = self
            .state
            .session_manager
            .exec_command(&req.session_id, &exec_req)
            .await
            .map_err(to_status)?;

        Ok(Response::new(pb::ExecResponse {
            exit_code: result.exit_code,
            stdout: result.stdout,
            stderr: result.stderr,
        }))
    }

    type RunCommandStreamStream = ReceiverStream<Result<pb::ExecEvent, Status>>;

    async fn run_command_stream(
        &self,
        request: Request<pb::RunCommandRequest>,
    ) -> Result<Response<Self::RunCommandStreamStream>, Status> {
        let req = request.into_inner();

        let exec_req = wakanda_core::model::ExecRequest {
            command: req.command,
            args: req.args,
            working_dir: req.working_dir,
            env: req.env,
            timeout_secs: req.timeout_secs,
        };

        let exec_stream = self
            .state
            .session_manager
            .exec_command_stream(&req.session_id, &exec_req)
            .await
            .map_err(to_status)?;

        let (tx, rx) = mpsc::channel(64);
        spawn_stream_forwarder(exec_stream, tx);

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn install_packages(
        &self,
        request: Request<pb::InstallPackagesRequest>,
    ) -> Result<Response<pb::ExecResponse>, Status> {
        let req = request.into_inner();
        let manager = proto_to_package_manager(req.manager)?;

        let pkg_req = wakanda_core::model::PackageInstallRequest {
            manager,
            packages: req.packages,
        };

        let result = self
            .state
            .session_manager
            .install_packages(&req.session_id, &pkg_req)
            .await
            .map_err(to_status)?;

        Ok(Response::new(pb::ExecResponse {
            exit_code: result.exit_code,
            stdout: result.stdout,
            stderr: result.stderr,
        }))
    }

    type InstallPackagesStreamStream = ReceiverStream<Result<pb::ExecEvent, Status>>;

    async fn install_packages_stream(
        &self,
        request: Request<pb::InstallPackagesRequest>,
    ) -> Result<Response<Self::InstallPackagesStreamStream>, Status> {
        let req = request.into_inner();
        let manager = proto_to_package_manager(req.manager)?;

        // Build the install request and use exec_command_stream on the
        // underlying ExecRequest produced by the packages module, so the
        // gRPC client gets real-time streaming output from apt/pip/npm.
        let pkg_req = wakanda_core::model::PackageInstallRequest {
            manager,
            packages: req.packages,
        };
        let exec_req = wakanda_core::packages::build_install_request(&pkg_req);

        let exec_stream = self
            .state
            .session_manager
            .exec_command_stream(&req.session_id, &exec_req)
            .await
            .map_err(to_status)?;

        let (tx, rx) = mpsc::channel(64);
        spawn_stream_forwarder(exec_stream, tx);

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}
