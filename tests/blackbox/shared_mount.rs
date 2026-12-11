//! Run as root or in a user/mount namespace with subordinate IDs mapped.
use super::{Node, addresses, require_fuse};
use std::{
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt, chown},
    process::{Command, Stdio},
};

#[test]
fn shared_mount_enforces_root_group_and_child_modes_for_other_uids() {
    if !require_fuse() {
        return;
    }
    if unsafe { libc::geteuid() } != 0 {
        eprintln!(
            "skipping cross-UID test: needs root or unshare --map-auto --map-root-user --mount"
        );
        return;
    }
    for (shared, serving) in [(false, false), (true, false), (true, true)] {
        let root = tempfile::tempdir().unwrap();
        let backing = fs::File::open(root.path()).unwrap();
        let group = 2345;
        chown(root.path(), None, Some(group)).unwrap();
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o770)).unwrap();
        for (name, mode) in [("public", 0o666), ("private", 0o600)] {
            let path = root.path().join(name);
            fs::write(&path, b"hello").unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
        }
        let logs = tempfile::tempdir().unwrap();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_punkfs"));
        cmd.arg(root.path()).arg("shared-test");
        if shared {
            cmd.arg("--allow-other");
        }
        if serving {
            cmd.arg("--listen")
                .arg(addresses(1)[0].to_string())
                .arg("--db-path")
                .arg(logs.path().join("db"));
        }
        let child = cmd.stdout(Stdio::null()).spawn().unwrap();
        let mut node = Node {
            root,
            child,
            _logs: logs,
        };
        node.wait_ready();
        let run = |gid: u32, script: &str| {
            Command::new("setpriv")
                .args([
                    "--reuid",
                    "1234",
                    "--regid",
                    &gid.to_string(),
                    "--clear-groups",
                    "sh",
                    "-c",
                    script,
                    "sh",
                ])
                .arg(node.path())
                .output()
                .unwrap()
        };
        let read_public = run(group, "cat \"$1/public\"");
        assert_eq!(
            read_public.status.success(),
            shared,
            "{}",
            String::from_utf8_lossy(&read_public.stderr)
        );
        if shared {
            let m = fs::metadata(node.path()).unwrap();
            assert_eq!((m.uid(), m.gid(), m.mode() & 0o7777), (0, group, 0o770));
            assert_eq!(read_public.stdout, b"hello");
            assert!(run(group, "printf world > \"$1/public\"").status.success());
            assert_eq!(fs::read(node.path().join("public")).unwrap(), b"world");
            assert!(!run(group, "cat \"$1/private\"").status.success());
            assert!(!run(3456, "cat \"$1/public\"").status.success());
            // Removing group traversal on the covered directory must take effect
            // even when the file itself is readable and its metadata is cached.
            backing.set_permissions(fs::Permissions::from_mode(0o700)).unwrap();
            assert!(!run(group, "cat \"$1/public\"").status.success());
        }
    }
}
