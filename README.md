# Wakanda

![Wakanda](images/banner.png)

Sandbox orchestrator for AI agents. Provides isolated execution environments backed by Docker containers or Firecracker microVMs, with built-in MCP (Model Context Protocol) server support.

## Architecture

```
wakanda/
  wakanda-core/           Core abstractions (SandboxRuntime trait, models, config)
  wakanda-api/            API server (REST + gRPC + WebSocket)
  wakanda-docker/         Docker runtime backend
  wakanda-firecracker/    Firecracker microVM runtime backend
  wakanda-agent/          In-VM agent for Firecracker (Rust, vsock communication)
  images/
    base/                 Alpine-based sandbox image (Dockerfile)
    firecracker/          Firecracker setup scripts (kernel, rootfs, deps)
```

Wakanda exposes three API transports:

- **REST** (port 8080) for session CRUD, command execution, and package installation
- **gRPC** (port 50051) for the same operations plus server-streaming exec
- **WebSocket** for MCP server stdio tunneling

## Prerequisites

- Rust toolchain (edition 2021)
- Docker daemon (for Docker runtime)
- Linux host with KVM support (for Firecracker runtime)

## Building

```bash
# Build all workspace members
cargo build --release

# Build the Docker base image
docker build -t wakanda-base:latest images/base/
```

### Firecracker setup (optional)

Firecracker requires a Linux host with `/dev/kvm` access.

```bash
# Download Firecracker v1.14.0 binary, jailer, and Linux 5.10 kernel
cd images/firecracker
./download-deps.sh

# Cross-compile the in-VM agent
rustup target add x86_64-unknown-linux-musl
cargo build --release --target x86_64-unknown-linux-musl -p wakanda-agent

# Build the rootfs image (requires sudo for mount operations)
sudo ./build-rootfs.sh
```

This produces:
- `images/firecracker/bin/firecracker` - Firecracker VMM binary
- `images/firecracker/bin/jailer` - Optional jailer for production
- `images/firecracker/bin/vmlinux` - Linux 5.10 kernel
- `images/firecracker/rootfs.ext4` - Alpine rootfs with the agent baked in

## Running

### Docker runtime (default)

```bash
# Ensure Docker is running, then start the API server
cargo run --release -p wakanda-api
```

### Firecracker runtime

```bash
# Requires completed Firecracker setup above
# Set the runtime backend in ServerConfig to RuntimeBackend::Firecracker
sudo cargo run --release -p wakanda-api
```

The server starts two listeners:
- REST API on `http://0.0.0.0:8080`
- gRPC API on `0.0.0.0:50051`

### Logging

Controlled via the `RUST_LOG` environment variable:

```bash
RUST_LOG=wakanda_api=debug,wakanda_core=debug cargo run --release -p wakanda-api
```

## REST API

### Sessions

**Create a session**

```bash
curl -X POST http://localhost:8080/sessions \
  -H "Content-Type: application/json" \
  -d '{
    "session_id": "my-session",
    "config": {
      "image": "wakanda-base:latest",
      "cpu_limit": 2.0,
      "memory_limit": 1073741824,
      "inactivity_timeout_secs": 600,
      "env": {"LANG": "en_US.UTF-8"},
      "network_mode": "bridge"
    }
  }'
```

Config is optional -- defaults to `wakanda-base:latest`, 1 CPU, 512 MB RAM, 10 min timeout.

**List sessions**

```bash
curl http://localhost:8080/sessions
```

**Get session status**

```bash
curl http://localhost:8080/sessions/my-session
```

**Destroy session**

```bash
curl -X DELETE http://localhost:8080/sessions/my-session
```

### Command execution

```bash
curl -X POST http://localhost:8080/sessions/my-session/exec \
  -H "Content-Type: application/json" \
  -d '{
    "command": "python3",
    "args": ["-c", "print(\"Hello from sandbox\")"],
    "timeout_secs": 30
  }'
```

Response:

```json
{
  "exit_code": 0,
  "stdout": "Hello from sandbox\n",
  "stderr": ""
}
```

### Package installation

```bash
curl -X POST http://localhost:8080/sessions/my-session/packages \
  -H "Content-Type: application/json" \
  -d '{
    "manager": "pip",
    "packages": ["requests", "numpy"]
  }'
```

Supported package managers: `apk`, `apt`, `pip`, `npm`.

### Health check

```bash
curl http://localhost:8080/health
```

## gRPC API

Defined in [`wakanda-api/proto/sandbox.proto`](wakanda-api/proto/sandbox.proto).

**SandboxService**
- `CreateSession` / `DestroySession` / `ListSessions` / `GetSession`

**ExecService**
- `RunCommand` -- unary, returns full result
- `RunCommandStream` -- server-streaming, real-time output chunks
- `InstallPackages` -- unary
- `InstallPackagesStream` -- server-streaming

## WebSocket API (MCP tunneling)

Connect to an MCP server's stdio via WebSocket:

```
GET /sessions/{session_id}/mcp/{server_name}/ws
```

Once connected, send JSON-RPC messages as text frames. MCP server stdout is forwarded back as text frames:

```
> {"jsonrpc":"2.0","id":1,"method":"tools/list"}
< {"jsonrpc":"2.0","id":1,"result":{"tools":[...]}}
```

## Session lifecycle

- Each session maps to exactly one sandbox (container or microVM)
- Sessions are identified by a user-provided `session_id`
- An inactivity monitor checks every 30 seconds and destroys sessions that exceed their timeout (default 10 minutes)
- Any API call to a session resets its inactivity timer

## Runtime backends

### Docker

- Creates isolated bridge networks per sandbox
- Supports CPU/memory limits, bind mounts, environment variables
- Pre-warmed container pool for fast assignment
- MCP servers run as background processes inside containers via `docker exec`

### Firecracker

- microVM-based isolation with Firecracker v1.14.0
- In-VM Rust agent communicates over virtio-vsock (JSON-RPC 2.0)
- TAP + bridge networking with NAT for internet access
- Each VM boots a minimal Alpine rootfs with the agent as the control plane

## License

MIT
