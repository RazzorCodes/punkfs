use std::fs;
use std::process::{Command, Output};

const INSTALLER: &str = env!("CARGO_BIN_EXE_punkfs-install");

fn success(output: Output) -> String {
    assert!(
        output.status.success(),
        "{}\nstdout: {}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn installer_help_and_invalid_arguments_do_not_require_root() {
    let help = success(Command::new(INSTALLER).arg("--help").output().unwrap());
    assert!(help.contains("--user USER"));
    for args in [&[][..], &["--user"][..], &["--user", "root"][..]] {
        let failure = Command::new(INSTALLER).args(args).output().unwrap();
        assert!(!failure.status.success(), "accepted {args:?}");
        assert!(String::from_utf8_lossy(&failure.stderr).contains("Usage:"));
    }
}

/// Run as root on a fresh, disposable Linux VM with systemd, FUSE and Avahi.
/// Intentionally leaves the service installed for subsequent reboot checks.
#[test]
fn fresh_systemd_install_rerun_and_binary_replacement() {
    if std::env::var("PUNKFS_TEST_INSTALLER").as_deref() != Ok("disposable-vm") {
        eprintln!(
            "skipping installer deployment: set PUNKFS_TEST_INSTALLER=disposable-vm only on a fresh test VM"
        );
        return;
    }
    assert_eq!(unsafe { libc::geteuid() }, 0, "run the VM test as root");
    for path in [
        "/etc/systemd/system/punkfs.service",
        "/etc/punkfs/punkfs.toml",
        "/usr/local/bin/punkfs",
        "/mnt/distributed",
        "/var/lib/punkfs",
    ] {
        assert!(
            matches!(fs::symlink_metadata(path), Err(e) if e.kind() == std::io::ErrorKind::NotFound),
            "VM is not fresh: {path}"
        );
    }
    let install = |installer: &std::path::Path| {
        success(
            Command::new(installer)
                .args(["--user", "punkfs-install-test"])
                .output()
                .unwrap(),
        );
    };
    let invocation = || {
        success(
            Command::new("systemctl")
                .args(["show", "-p", "InvocationID", "--value", "punkfs.service"])
                .output()
                .unwrap(),
        )
    };
    let installer = std::path::Path::new(INSTALLER);
    install(installer);
    let original_invocation = invocation();
    assert!(!original_invocation.trim().is_empty());
    let config = "/etc/punkfs/punkfs.toml";
    let original = fs::read_to_string(config).unwrap();
    let parsed = punkfs::config::NodeTomlConfig::from_file(std::path::Path::new(config)).unwrap();
    assert!(uuid::Uuid::parse_str(parsed.node_id.as_deref().unwrap()).is_ok());
    assert_eq!(parsed.listen.unwrap().to_string(), "0.0.0.0:40555");
    assert!(parsed.peers.is_empty());
    assert!(parsed.allow_other);
    assert!(parsed.db_path.unwrap().is_file());
    let mount = parsed.mountpoint.unwrap();
    let marker = tempfile::NamedTempFile::new_in(&mount)
        .unwrap()
        .into_temp_path();
    fs::write(&marker, "installed through FUSE").unwrap();
    install(installer);
    assert_eq!(invocation(), original_invocation, "rerun restarted punkfs");

    // Trailing bytes produce a different, still runnable ELF without needing
    // a second build of punkfs on the test machine.
    let staged = tempfile::tempdir().unwrap();
    let replacement_installer = staged.path().join("punkfs-install");
    fs::copy(installer, &replacement_installer).unwrap();
    let mut replacement = fs::read(installer.with_file_name("punkfs")).unwrap();
    replacement.extend_from_slice(b"punkfs installer replacement test");
    fs::write(staged.path().join("punkfs"), &replacement).unwrap();
    install(&replacement_installer);
    assert_ne!(
        invocation(),
        original_invocation,
        "binary replacement did not restart punkfs"
    );
    assert!(fs::read("/usr/local/bin/punkfs").unwrap() == replacement);
    assert_eq!(fs::read_to_string(config).unwrap(), original);
    assert_eq!(
        fs::read_to_string(&marker).unwrap(),
        "installed through FUSE"
    );
    assert_eq!(
        success(
            Command::new("systemctl")
                .args(["is-enabled", "punkfs.service"])
                .output()
                .unwrap()
        )
        .trim(),
        "enabled"
    );
}
