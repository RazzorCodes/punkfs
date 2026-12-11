//! FUSE file I/O through independently opened owner descriptors.
use fuser::{
    FileHandle, FopenFlags, INodeNo, LockOwner, OpenFlags, ReplyData, ReplyEmpty, ReplyOpen,
    ReplyWrite, Request, WriteFlags,
};

use crate::filesystem::filesystem::Fs;

pub(crate) fn open_reply_flags(flags: i32) -> FopenFlags {
    // A buffered FUSE write would cache the bytes at the mount's proposed
    // offset even when the owner appended them at a different offset. Any
    // writable fd can acquire O_APPEND later via F_SETFL.
    if flags & libc::O_ACCMODE != libc::O_RDONLY {
        FopenFlags::FOPEN_DIRECT_IO
    } else {
        FopenFlags::empty()
    }
}

pub(crate) fn open(fs: &Fs, _req: &Request, ino: INodeNo, flags: OpenFlags, reply: ReplyOpen) {
    match fs.open_description(ino, flags.0) {
        Ok(fh) => reply.opened(fh, open_reply_flags(flags.0)),
        Err(err) => reply.error(err.errno()),
    }
}

pub(crate) fn read(
    fs: &Fs,
    _req: &Request,
    ino: INodeNo,
    fh: FileHandle,
    offset: u64,
    size: u32,
    _flags: OpenFlags,
    _lock_owner: Option<LockOwner>,
    reply: ReplyData,
) {
    match fs
        .description(ino, fh)
        .and_then(|file| Ok(file.read(&fs.context, offset, size)?))
    {
        Ok(data) => reply.data(&data),
        Err(err) => reply.error(err.errno()),
    }
}

pub(crate) fn write(
    fs: &Fs,
    _req: &Request,
    ino: INodeNo,
    fh: FileHandle,
    offset: u64,
    data: &[u8],
    write_flags: WriteFlags,
    flags: OpenFlags,
    _lock_owner: Option<LockOwner>,
    reply: ReplyWrite,
) {
    // Dirty shared-mapping pages overwrite their file range. The kernel can
    // use an append descriptor for writeback, but this isn't write(2) on it.
    let flags = if write_flags.contains(WriteFlags::FUSE_WRITE_CACHE) {
        flags.0 & !libc::O_APPEND
    } else {
        flags.0
    };
    match fs
        .description(ino, fh)
        .and_then(|file| Ok(file.write(&fs.context, offset, data, flags)?))
    {
        Ok(count) => reply.written(count),
        Err(err) => reply.error(err.errno()),
    }
}

pub(crate) fn flush(
    fs: &Fs,
    _req: &Request,
    ino: INodeNo,
    fh: FileHandle,
    _lock_owner: LockOwner,
    reply: ReplyEmpty,
) {
    // Flush can run more than once for one open description (e.g. dup/close).
    // Writes are synchronous, and only release drops the owner descriptor.
    match fs.description(ino, fh) {
        Ok(_) => reply.ok(),
        Err(err) => reply.error(err.errno()),
    }
}

pub(crate) fn release(
    fs: &Fs,
    _req: &Request,
    ino: INodeNo,
    fh: FileHandle,
    _flags: OpenFlags,
    _lock_owner: Option<LockOwner>,
    _flush: bool,
    reply: ReplyEmpty,
) {
    match fs.release_description(ino, fh) {
        Ok(()) => reply.ok(),
        Err(err) => reply.error(err.errno()),
    }
}

pub(crate) fn fsync(
    fs: &Fs,
    _req: &Request,
    ino: INodeNo,
    fh: FileHandle,
    datasync: bool,
    reply: ReplyEmpty,
) {
    match fs
        .description(ino, fh)
        .and_then(|file| Ok(file.fsync(&fs.context, datasync)?))
    {
        Ok(()) => reply.ok(),
        Err(err) => reply.error(err.errno()),
    }
}
