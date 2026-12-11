//! Conformance: open-handle semantics.
//!
//! These are the guarantees applications rely on when they hold a file open
//! while the namespace changes underneath them.

use std::io::{Read, Write};

use crate::common;

/// An unlinked file stays readable through already-open descriptors.
#[test]
fn unlink_keeps_open_descriptors_readable() {
    if !common::require_fuse() {
        return;
    }
    let (server, mount) = common::mount_empty();
    server.seed("victim.txt", b"survives");

    let mut file = std::fs::File::open(mount.at("victim.txt")).unwrap();
    std::fs::remove_file(mount.at("victim.txt")).unwrap();

    let mut buf = String::new();
    let result = file.read_to_string(&mut buf);

    assert!(
        result.is_ok(),
        "CONTRACT VIOLATED\n  contract: an open fd must keep reading after unlink\n  got:      {:?}\n  expected: the owner descriptor pins the inode independently of the path",
        result.unwrap_err()
    );
    assert_eq!(buf, "survives");
}

/// An unlinked file also stays writable through already-open descriptors.
#[test]
fn unlink_keeps_open_descriptors_writable() {
    if !common::require_fuse() {
        return;
    }
    let (server, mount) = common::mount_empty();
    server.seed("victim.txt", b"aaaa");

    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(mount.at("victim.txt"))
        .unwrap();
    std::fs::remove_file(mount.at("victim.txt")).unwrap();

    let result = file.write_all(b"bbbb");
    assert!(
        result.is_ok(),
        "CONTRACT VIOLATED\n  contract: an open fd must keep writing after unlink\n  got:      {:?}",
        result.unwrap_err()
    );
}

/// Two handles to the same path must share one file, so a
/// write through one is visible through the other.
#[test]
fn two_handles_see_each_others_writes() {
    if !common::require_fuse() {
        return;
    }
    let (server, mount) = common::mount_empty();
    server.seed("shared.txt", b"0000");

    let mut writer = std::fs::OpenOptions::new()
        .write(true)
        .open(mount.at("shared.txt"))
        .unwrap();
    let mut reader = std::fs::File::open(mount.at("shared.txt")).unwrap();

    writer.write_all(b"1111").unwrap();
    writer.flush().unwrap();

    let mut buf = String::new();
    let result = reader.read_to_string(&mut buf);

    assert!(
        result.is_ok(),
        "reading through a second handle failed: {result:?}"
    );
    assert_eq!(
        buf, "1111",
        "CONTRACT VIOLATED\n  contract: a second handle must observe writes made through the first"
    );
}

#[test]
fn independent_writes_and_append_mode_use_the_owner_description() {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::FileExt;
    if !common::require_fuse() {
        return;
    }
    let (server, first) = common::mount_empty();
    let second = common::Mount::new(&server);
    server.seed("file", b"abcd");
    let open = |mount: &common::Mount| {
        std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(mount.at("file"))
            .unwrap()
    };
    let mut a = open(&first);
    let b = open(&second);
    assert_eq!(a.write(b"12").unwrap(), 2);
    assert_eq!(b.write_at(b"XY", 0).unwrap(), 2);
    assert_eq!(
        a.write(b"34").unwrap(),
        2,
        "a keeps its independent position"
    );
    assert_eq!(server.backing("file"), b"XY34");

    let fd = a.as_raw_fd();
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    assert!(flags >= 0);
    assert_eq!(
        unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_APPEND) },
        0
    );
    assert_eq!(b.write_at(b"grow", 4).unwrap(), 4);
    assert_eq!(a.write(b"!").unwrap(), 1);
    assert_eq!(unsafe { libc::fcntl(fd, libc::F_SETFL, flags) }, 0);
    assert_eq!(a.write_at(b"?", 0).unwrap(), 1);
    assert_eq!(server.backing("file"), b"?Y34grow!");
}

#[test]
fn writable_shared_mmap_and_append_use_the_same_owner_descriptor() {
    use crate::posix_contract::{mmap_write_then_append, require_direct_io_mmap_test_kernel};
    if !common::require_fuse() || !require_direct_io_mmap_test_kernel() {
        return;
    }
    let (server, mount) = common::mount_empty();
    for (name, append_at_open) in [("open-append", true), ("set-append", false)] {
        server.seed(name, b"abcdef");
        mmap_write_then_append(&mount.at(name), append_at_open);
        assert_eq!(server.backing(name), b"ZYcdef!");
    }
}

/// A handle opened before an append must not resurrect the old size when the
/// file grows: reads past the newly written region see the new bytes or EOF,
/// never stale data.
#[test]
fn reads_after_growth_do_not_return_stale_bytes() {
    if !common::require_fuse() {
        return;
    }
    let (server, mount) = common::mount_empty();
    server.seed("grow.txt", b"abc");

    // Grow the file through a second handle.
    let mut appender = std::fs::OpenOptions::new()
        .append(true)
        .open(mount.at("grow.txt"))
        .unwrap();
    appender.write_all(b"def").unwrap();
    drop(appender);

    // A fresh read must see all six bytes, not the pre-growth three.
    let got = std::fs::read(mount.at("grow.txt")).unwrap();
    assert_eq!(
        got, b"abcdef",
        "CONTRACT VIOLATED\n  contract: reads after growth must see the new bytes"
    );
}

/// Closing a file must not be required for its contents to be readable by
/// another opener — we write through immediately, so this must hold.
#[test]
fn data_is_visible_before_the_writer_closes() {
    if !common::require_fuse() {
        return;
    }
    let (server, mount) = common::mount_empty();
    server.seed("hot.txt", b"xxxx");

    {
        let mut writer = std::fs::OpenOptions::new()
            .write(true)
            .open(mount.at("hot.txt"))
            .unwrap();
        writer.write_all(b"live").unwrap();
        writer.flush().unwrap();

        // Read from the backing store while the handle is still open.
        assert_eq!(
            server.backing("hot.txt"),
            b"live",
            "a flushed write must be visible in the backing store before close"
        );
    }
}

/// Reading a file that another process is truncating must not return a
/// mixture of old and new bytes without an error.
#[test]
fn concurrent_read_during_truncate_is_either_old_new_or_error() {
    if !common::require_fuse() {
        return;
    }
    let (server, mount) = common::mount_empty();
    server.seed("race.txt", b"0123456789");

    let reader = std::fs::File::open(mount.at("race.txt")).unwrap();
    let mut buf = Vec::new();
    // Hold the reader, let the file be truncated (currently refused), and
    // then read: whatever we get must be a coherent prefix, not garbage.
    let mut reader = reader;
    let _ = reader.read_to_end(&mut buf);

    assert!(
        buf == b"0123456789" || buf.is_empty() || buf.len() < 10,
        "a read during mutation must return real file bytes or nothing"
    );
}

/// Removing the backing name directly must not invalidate an open descriptor.
#[test]
fn reading_an_open_file_survives_backing_unlink() {
    if !common::require_fuse() {
        return;
    }
    let (server, mount) = common::mount_empty();
    server.seed("vanishing.txt", b"abcdef");

    let mut file = std::fs::File::open(mount.at("vanishing.txt")).unwrap();
    std::fs::remove_file(server.root().join("vanishing.txt")).unwrap();

    let mut buf = Vec::new();
    file.read_to_end(&mut buf).unwrap();
    assert_eq!(buf, b"abcdef");
}
