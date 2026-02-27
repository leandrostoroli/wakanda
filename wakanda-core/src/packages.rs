use crate::exec::{ExecEvent, ExecStream};
use crate::model::{ExecRequest, PackageInstallRequest, PackageManager};

/// Build the `ExecRequest` for a package installation.
///
/// Translates a `PackageInstallRequest` into the concrete shell command
/// for the specified package manager. Each manager uses non-interactive
/// flags to avoid blocking on prompts.
pub fn build_install_request(request: &PackageInstallRequest) -> ExecRequest {
    match request.manager {
        PackageManager::Apk => {
            let pkgs = request.packages.join(" ");
            ExecRequest {
                command: format!("apk add --no-cache {}", pkgs),
                args: vec![],
                working_dir: None,
                env: Default::default(),
                timeout_secs: Some(300),
            }
        }
        PackageManager::Apt => {
            let pkgs = request.packages.join(" ");
            ExecRequest {
                command: format!(
                    "apt-get update -qq && apt-get install -y --no-install-recommends {}",
                    pkgs
                ),
                args: vec![],
                working_dir: None,
                env: [("DEBIAN_FRONTEND".to_string(), "noninteractive".to_string())]
                    .into_iter()
                    .collect(),
                timeout_secs: Some(300), // 5 min for apt
            }
        }
        PackageManager::Pip => {
            ExecRequest {
                command: format!(
                    "python3 -m pip install --no-cache-dir --break-system-packages {}",
                    request.packages.join(" ")
                ),
                args: vec![],
                working_dir: None,
                env: Default::default(),
                timeout_secs: Some(300),
            }
        }
        PackageManager::Npm => {
            ExecRequest {
                command: format!("npm install -g {}", request.packages.join(" ")),
                args: vec![],
                working_dir: None,
                env: Default::default(),
                timeout_secs: Some(300),
            }
        }
    }
}

/// Filter streaming exec events for package-install-specific context.
///
/// Wraps an `ExecStream` and re-emits events, optionally adding
/// metadata about which package manager is running.
pub struct PackageInstallStream {
    pub manager: PackageManager,
    pub packages: Vec<String>,
    pub inner: ExecStream,
}

impl PackageInstallStream {
    /// Receive the next event from the underlying exec stream.
    pub async fn next(&mut self) -> Option<ExecEvent> {
        self.inner.rx.recv().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn apk_install_command() {
        let req = PackageInstallRequest {
            manager: PackageManager::Apk,
            packages: vec!["curl".to_string(), "jq".to_string()],
        };
        let exec = build_install_request(&req);
        assert!(exec.command.contains("apk add --no-cache"));
        assert!(exec.command.contains("curl jq"));
    }

    #[test]
    fn apt_install_command() {
        let req = PackageInstallRequest {
            manager: PackageManager::Apt,
            packages: vec!["curl".to_string(), "git".to_string()],
        };
        let exec = build_install_request(&req);
        assert!(exec.command.contains("apt-get install -y"));
        assert!(exec.command.contains("curl git"));
        assert_eq!(
            exec.env.get("DEBIAN_FRONTEND").map(|s| s.as_str()),
            Some("noninteractive")
        );
    }

    #[test]
    fn pip_install_command() {
        let req = PackageInstallRequest {
            manager: PackageManager::Pip,
            packages: vec!["requests".to_string(), "flask".to_string()],
        };
        let exec = build_install_request(&req);
        assert!(exec.command.contains("python3 -m pip install"));
        assert!(exec.command.contains("--break-system-packages"));
        assert!(exec.command.contains("requests flask"));
    }

    #[test]
    fn npm_install_command() {
        let req = PackageInstallRequest {
            manager: PackageManager::Npm,
            packages: vec!["typescript".to_string()],
        };
        let exec = build_install_request(&req);
        assert!(exec.command.contains("npm install -g"));
        assert!(exec.command.contains("typescript"));
    }
}
