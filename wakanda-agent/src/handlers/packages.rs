use tracing::info;
use wakanda_core::model::PackageManager;

use super::exec;
use crate::protocol::{ExecRunParams, PackagesInstallParams, PackagesInstallResult};

/// Install packages using the specified package manager.
pub async fn install(params: PackagesInstallParams) -> PackagesInstallResult {
    let (command, args) = build_install_command(&params.manager, &params.packages);

    info!(
        manager = ?params.manager,
        packages = ?params.packages,
        "Installing packages"
    );

    let exec_params = ExecRunParams {
        command,
        args,
        working_dir: None,
        env: Default::default(),
        timeout_secs: Some(300), // 5-minute timeout for package installs
    };

    exec::run(exec_params).await
}

fn build_install_command(manager: &PackageManager, packages: &[String]) -> (String, Vec<String>) {
    match manager {
        PackageManager::Apk => {
            let mut args = vec!["add".to_string(), "--no-cache".to_string()];
            args.extend(packages.iter().cloned());
            ("apk".to_string(), args)
        }
        PackageManager::Apt => {
            // Run via sh -c to chain update + install
            let cmd = format!(
                "apt-get update -qq && apt-get install -y {}",
                packages.join(" ")
            );
            (cmd, vec![])
        }
        PackageManager::Pip => {
            let mut args = vec!["install".to_string(), "--no-cache-dir".to_string()];
            args.extend(packages.iter().cloned());
            ("pip".to_string(), args)
        }
        PackageManager::Npm => {
            let mut args = vec!["install".to_string(), "-g".to_string()];
            args.extend(packages.iter().cloned());
            ("npm".to_string(), args)
        }
    }
}
