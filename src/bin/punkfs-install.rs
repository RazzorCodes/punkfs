//! Bare-metal installer for the punkfs systemd service.
use std::error::Error;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt, chown};
use std::path::Path;
use std::process::{Command, ExitCode};
use std::time::{Duration, Instant};

use punkfs::config::NodeTomlConfig;
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const USAGE: &str = "Usage: sudo ./punkfs-install --user USER\n\nPlace the release punkfs binary next to punkfs-install.\nInstalls and enables punkfs.service. Replaces the binary if it differs; preserves existing TOML and requires a matching unit.";
const BINARY: &str = "/usr/local/bin/punkfs";
const CONFIG: &str = "/etc/punkfs/punkfs.toml";
const UNIT: &str = "/etc/systemd/system/punkfs.service";
const SERVICE: &str = "punkfs.service";
const STATE: &str = "/var/lib/punkfs";
const DB: &str = "/var/lib/punkfs/catalog.redb";
const FUSE_CONFIG: &str = "/etc/fuse.conf";

fn event(id: Uuid, phase: &str, outcome: &str, detail: &str) {
    eprintln!(
        "{}",
        serde_json::json!({
            "deployment_id": id.to_string(), "phase": phase, "outcome": outcome, "detail": detail,
        })
    );
}

fn main() -> ExitCode {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if matches!(args.as_slice(), [arg] if arg == "--help" || arg == "-h") {
        println!("{USAGE}");
        return ExitCode::SUCCESS;
    }
    let id = Uuid::new_v4();
    let result = match args.as_slice() {
        [flag, user] if flag == "--user" && valid_user(user) => install(id, user),
        _ => Err(USAGE.into()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            event(id, "install", "failed", &error.to_string());
            ExitCode::FAILURE
        }
    }
}

fn valid_user(user: &str) -> bool {
    user.len() <= 32
        && user
            .bytes()
            .next()
            .is_some_and(|c| c.is_ascii_lowercase() || c == b'_')
        && user
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_' || c == b'-')
        && user != "root"
}

fn install(id: Uuid, user: &str) -> Result<()> {
    if unsafe { libc::geteuid() } != 0 {
        return Err("run as root (for example, with sudo)".into());
    }
    let _lock = lock_install()?;
    let source = std::env::current_exe()?.with_file_name("punkfs");
    let binary = read_optional(&source)?
        .ok_or_else(|| format!("put the prebuilt punkfs binary at {}", source.display()))?;
    if !binary.starts_with(b"\x7fELF") {
        return Err(format!("{} is not a Linux ELF binary", source.display()).into());
    }
    let unit = unit_contents(user);
    let installed_binary = read_optional(Path::new(BINARY))?;
    let binary_changed = installed_binary.as_deref() != Some(binary.as_slice());
    let have_unit = matches_install(UNIT, unit.as_bytes())?;
    let existing = read_optional(Path::new(CONFIG))?;
    if have_unit && (installed_binary.is_none() || existing.is_none()) {
        return Err(
            "existing punkfs.service has a missing binary or TOML; repair it before installing"
                .into(),
        );
    }
    let toml = match &existing {
        Some(bytes) => std::str::from_utf8(bytes)?.to_owned(),
        None => format!(
            "mountpoint = \"/mnt/distributed\"\nnode_id = \"{}\"\nlisten = \"0.0.0.0:40555\"\ndb_path = \"{DB}\"\nallow_other = true\n",
            Uuid::new_v4()
        ),
    };
    let cfg = NodeTomlConfig::parse_toml(&toml, Some(Path::new(CONFIG)))?;
    let mount = cfg
        .mountpoint
        .as_deref()
        .ok_or("TOML is missing mountpoint")?;
    if !mount.is_absolute()
        || mount.parent().is_none()
        || cfg.node_id.is_none()
        || cfg.db_path.as_deref() != Some(Path::new(DB))
        || cfg.listen.is_none()
    {
        return Err("expected TOML with an absolute mountpoint, node_id, listen, and the installer catalog path".into());
    }
    if mount.starts_with(STATE)
        || Path::new(STATE).starts_with(mount)
        || Path::new(CONFIG).starts_with(mount)
        || Path::new(BINARY).starts_with(mount)
    {
        return Err("mountpoint overlaps installer paths".into());
    }

    let running = systemctl_query("is-active")?;
    if running {
        if !have_unit || !systemctl_query("is-enabled")? || !mount_ready(mount, cfg.allow_other)? {
            return Err("running punkfs does not match a complete, enabled installation; leaving it untouched".into());
        }
        if !binary_changed {
            event(
                id,
                "install",
                "unchanged",
                "service already running and enabled",
            );
            return Ok(());
        }
    } else if mount_options(mount)?.is_some() {
        return Err(format!(
            "{} is already mounted; leaving it untouched",
            mount.display()
        )
        .into());
    }
    if !fs::metadata("/dev/fuse").is_ok_and(|m| {
        use std::os::unix::fs::FileTypeExt;
        m.file_type().is_char_device()
    }) {
        return Err("/dev/fuse is unavailable".into());
    }
    checked(Command::new("fusermount3").arg("--version"))?;
    checked(Command::new("avahi-browse").arg("--version"))?;
    checked(Command::new("systemctl").args(["is-active", "avahi-daemon.service"]))?;
    event(id, "preflight", "ok", "FUSE and Avahi prerequisites found");

    let (uid, gid) = ensure_user(user)?;
    prepare_dir(Path::new(STATE), uid, gid, 0o750)?;
    if cfg.allow_other && enable_fuse_sharing()? {
        event(
            id,
            "permissions",
            "ok",
            "enabled user_allow_other in /etc/fuse.conf",
        );
    }
    if running {
        event(
            id,
            "binary",
            "stopping",
            "stopping punkfs before replacing its binary",
        );
        checked(Command::new("systemctl").args(["stop", SERVICE]))?;
        if mount_options(mount)?.is_some() {
            return Err(format!(
                "{} is still mounted after stop; binary left unchanged",
                mount.display()
            )
            .into());
        }
    }
    prepare_dir(mount, uid, gid, if cfg.allow_other { 0o777 } else { 0o750 })?;
    if binary_changed {
        write_atomic(Path::new(BINARY), &binary, 0o755)?;
        event(
            id,
            "binary",
            "ok",
            if installed_binary.is_some() {
                "replaced installed binary"
            } else {
                "installed binary"
            },
        );
    }
    if existing.is_none() {
        fs::create_dir_all(Path::new(CONFIG).parent().unwrap())?;
        write_atomic(Path::new(CONFIG), toml.as_bytes(), 0o644)?;
    }
    if !have_unit {
        write_atomic(Path::new(UNIT), unit.as_bytes(), 0o644)?;
    }
    checked(Command::new("systemctl").arg("daemon-reload"))?;
    checked(Command::new("systemctl").args(["enable", "--now", SERVICE]))?;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if systemctl_query("is-active")? && mount_ready(mount, cfg.allow_other)? {
            event(id, "install", "ok", "service running and enabled at boot");
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(
                "punkfs mount did not become ready; inspect journalctl -u punkfs.service".into(),
            );
        }
        std::thread::sleep(Duration::from_millis(250));
    }
}

fn unit_contents(user: &str) -> String {
    format!(
        "# Managed by punkfs-install\n[Unit]\nDescription=punkfs distributed filesystem\nWants=network-online.target avahi-daemon.service\nAfter=network-online.target avahi-daemon.service\n\n[Service]\nType=simple\nUser={user}\nWorkingDirectory={STATE}\nEnvironment=HOME={STATE}\nEnvironment=XDG_STATE_HOME={STATE}\nEnvironment=PUNKFS_LOG_DESTINATION=stderr\nExecStart={BINARY} --config {CONFIG}\nRestart=on-failure\nRestartSec=3\nTimeoutStopSec=20\nUMask=0027\n\n[Install]\nWantedBy=multi-user.target\n"
    )
}

fn lock_install() -> Result<File> {
    let lock = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open("/run/lock/punkfs-install.lock")?;
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(format!("cannot lock installer: {}", io::Error::last_os_error()).into());
    }
    Ok(lock)
}

fn read_optional(path: &Path) -> Result<Option<Vec<u8>>> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => Ok(Some(fs::read(path)?)),
        Ok(_) => Err(format!("{} is not a regular file", path.display()).into()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

fn matches_install(path: &str, expected: &[u8]) -> Result<bool> {
    match read_optional(Path::new(path))? {
        None => Ok(false),
        Some(bytes) if bytes == expected => Ok(true),
        Some(_) => {
            Err(format!("{path} differs from this installer; refusing to replace it").into())
        }
    }
}

fn write_atomic(path: &Path, bytes: &[u8], mode: u32) -> Result<()> {
    let tmp = path.with_file_name(format!(".punkfs-install-{}", Uuid::new_v4()));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(&tmp)?;
    let result = (|| -> io::Result<()> {
        file.write_all(bytes)?;
        file.set_permissions(fs::Permissions::from_mode(mode))?;
        file.sync_all()?;
        fs::rename(&tmp, path)
    })();
    if let Err(write_error) = result {
        let cleanup = fs::remove_file(&tmp)
            .err()
            .map(|error| format!("; cleanup of {} failed: {error}", tmp.display()))
            .unwrap_or_default();
        return Err(format!("cannot write {}: {write_error}{cleanup}", path.display()).into());
    }
    Ok(())
}

fn command_error(cmd: &Command, output: &std::process::Output) -> Box<dyn Error> {
    format!(
        "{cmd:?} exited {}: {}{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
    .into()
}

fn checked(cmd: &mut Command) -> Result<String> {
    let output = cmd
        .output()
        .map_err(|e| format!("cannot run {cmd:?}: {e}"))?;
    if !output.status.success() {
        return Err(command_error(cmd, &output));
    }
    Ok(String::from_utf8(output.stdout)?)
}

fn systemctl_query(verb: &str) -> Result<bool> {
    let mut cmd = Command::new("systemctl");
    let output = cmd.args([verb, SERVICE]).output()?;
    if !output.stderr.is_empty() && !output.status.success() {
        return Err(command_error(&cmd, &output));
    }
    let status = std::str::from_utf8(&output.stdout)?.trim();
    Ok(matches!(
        (verb, status),
        ("is-active", "active") | ("is-enabled", "enabled")
    ))
}

fn mount_options(path: &Path) -> Result<Option<String>> {
    let mut cmd = Command::new("findmnt");
    let output = cmd
        .args(["-rn", "-o", "FSTYPE,SOURCE,OPTIONS", "--mountpoint"])
        .arg(path)
        .output()?;
    if output.status.success() {
        Ok(Some(String::from_utf8(output.stdout)?))
    } else if output.status.code() == Some(1) && output.stderr.is_empty() {
        Ok(None)
    } else {
        Err(command_error(&cmd, &output))
    }
}

fn mount_ready(path: &Path, shared: bool) -> Result<bool> {
    let Some(line) = mount_options(path)? else {
        return Ok(false);
    };
    let Some(options) = line.trim().strip_prefix("fuse punkfs ") else {
        return Ok(false);
    };
    let has = |opt| options.split(',').any(|entry| entry == opt);
    Ok(has("allow_other") == shared && (!shared || has("default_permissions")))
}

fn ensure_user(user: &str) -> Result<(u32, u32)> {
    let mut cmd = Command::new("getent");
    let output = cmd.args(["passwd", user]).output()?;
    if output.status.code() == Some(2) && output.stderr.is_empty() {
        checked(Command::new("useradd").args([
            "--system",
            "--user-group",
            "--no-create-home",
            "--home-dir",
            STATE,
            "--shell",
            "/usr/sbin/nologin",
            user,
        ]))?;
    } else if !output.status.success() {
        return Err(command_error(&cmd, &output));
    }
    let entry = checked(&mut cmd)?;
    let fields: Vec<_> = entry.trim_end().split(':').collect();
    if fields.len() != 7 || fields[0] != user {
        return Err(format!("invalid passwd entry for {user}").into());
    }
    let uid = fields[2].parse()?;
    let gid = fields[3].parse()?;
    if uid == 0 {
        return Err("punkfs must run as a non-root user".into());
    }
    Ok((uid, gid))
}

fn prepare_dir(path: &Path, uid: u32, gid: u32, mode: u32) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() && meta.uid() == uid && meta.mode() & 0o700 == 0o700 => Ok(()),
        Ok(_) => Err(format!(
            "{} must be a directory owned and writable by the service user; leaving it untouched",
            path.display()
        )
        .into()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            fs::create_dir(path)?;
            chown(path, Some(uid), Some(gid))?;
            fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
            Ok(())
        }
        Err(e) => Err(e.into()),
    }
}

fn enable_fuse_sharing() -> Result<bool> {
    let path = Path::new(FUSE_CONFIG);
    let current = read_optional(path)?;
    let text = std::str::from_utf8(current.as_deref().unwrap_or_default())?;
    if text
        .lines()
        .any(|line| line.split('#').next().unwrap_or_default().trim() == "user_allow_other")
    {
        return Ok(false);
    }
    let mode = if current.is_some() {
        fs::metadata(path)?.mode() & 0o777
    } else {
        0o644
    };
    write_atomic(path, format!("{text}\nuser_allow_other\n").as_bytes(), mode)?;
    Ok(true)
}
