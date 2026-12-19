use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::os::unix::ffi::OsStringExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use log::debug;
use log::error;
use log::warn;

use crate::ErrorCode;
use crate::base::check_access;
use crate::base::{FileKind, Timestamp, UserContext};
use crate::client::NodeClient;
use fuser::asynchronous::{
    AsyncFilesystem, AttrResponse, DirEntList, DirEntListBuilder, EntryResponse, OpenResponse,
    ReadResponse, RequestContext, Result, SetAttr, StatfsResponse, WriteData,
};
use fuser::{
    AccessFlags, Errno, FileAttr, FileHandle, FileType, FopenFlags, Generation, INodeNo, LockOwner,
    Mode, OpenFlags, Owner, RenameFlags, SecurityContext, TimeOrNow, WriteFlags, XattrFlags,
};

const FMODE_EXEC: i32 = 0x20;

struct FileHandleAttributes {
    read: bool,
    write: bool,
}

pub struct FleetFUSE {
    client: NodeClient,
    next_file_handle: AtomicU64,
    direct_io: bool,
    file_handles: Mutex<HashMap<u64, FileHandleAttributes>>,
}

impl FleetFUSE {
    pub fn new(server_ip_port: SocketAddr, direct_io: bool) -> FleetFUSE {
        FleetFUSE {
            client: NodeClient::new(server_ip_port),
            next_file_handle: AtomicU64::new(1),
            direct_io,
            file_handles: Mutex::new(HashMap::new()),
        }
    }

    fn allocate_file_handle(&self, read: bool, write: bool) -> FileHandle {
        let handle = self.next_file_handle.fetch_add(1, Ordering::SeqCst);
        let mut handles = self
            .file_handles
            .lock()
            .expect("file_handles lock is poisoned");
        handles.insert(handle, FileHandleAttributes { read, write });

        FileHandle(handle)
    }

    fn deallocate_file_handle(&self, handle: FileHandle) {
        let mut handles = self
            .file_handles
            .lock()
            .expect("file_handles lock is poisoned");
        handles.remove(&handle.0);
    }

    fn check_read(&self, handle: FileHandle) -> bool {
        let handles = self
            .file_handles
            .lock()
            .expect("file_handles lock is poisoned");
        if let Some(value) = handles.get(&handle.0).map(|x| x.read) {
            value
        } else {
            error!("Undefined file handle: {}", handle);
            false
        }
    }

    fn check_write(&self, handle: FileHandle) -> bool {
        let handles = self
            .file_handles
            .lock()
            .expect("file_handles lock is poisoned");
        if let Some(value) = handles.get(&handle.0).map(|x| x.write) {
            value
        } else {
            error!("Undefined file handle: {}", handle);
            false
        }
    }

    fn fopen_flags(&self) -> FopenFlags {
        if self.direct_io {
            FopenFlags::FOPEN_DIRECT_IO
        } else {
            FopenFlags::empty()
        }
    }

    /// Checks that the caller may access `inode` as `access_mask` asks, and opens it if so
    async fn open_checked(
        &self,
        context: &RequestContext,
        inode: INodeNo,
        access_mask: i32,
        read: bool,
        write: bool,
    ) -> Result<OpenResponse> {
        let user = caller(context)?;
        let attr = context
            .interruptible(self.client.getattr(inode.0))
            .await??;
        if check_access(
            attr.uid,
            attr.gid,
            attr.perm,
            user.uid(),
            user.gid(),
            access_mask,
        ) {
            Ok(OpenResponse::new(
                self.allocate_file_handle(read, write),
                self.fopen_flags(),
            ))
        } else {
            Err(Errno::EACCES)
        }
    }
}

impl From<ErrorCode> for Errno {
    fn from(error: ErrorCode) -> Errno {
        match error {
            ErrorCode::DoesNotExist => Errno::ENOENT,
            ErrorCode::InodeDoesNotExist => Errno::EBADF,
            ErrorCode::Uncategorized => Errno::EIO,
            ErrorCode::Corrupted => Errno::EIO,
            ErrorCode::RaftFailure => Errno::EIO,
            ErrorCode::BadResponse => Errno::EIO,
            ErrorCode::BadRequest => Errno::EIO,
            ErrorCode::FileTooLarge => Errno::EFBIG,
            ErrorCode::AccessDenied => Errno::EACCES,
            ErrorCode::OperationNotPermitted => Errno::EPERM,
            ErrorCode::NameTooLong => Errno::ENAMETOOLONG,
            ErrorCode::NotEmpty => Errno::ENOTEMPTY,
            ErrorCode::MissingXattrKey => Errno::NO_XATTR,
            ErrorCode::AlreadyExists => Errno::EEXIST,
            ErrorCode::InvalidXattrNamespace => Errno::ENOTSUP,
        }
    }
}

/// The user making a request. The kernel always sends the caller's ids, since this
/// filesystem does not ask for idmapped mounts (`InitFlags::FUSE_ALLOW_IDMAP`)
fn caller(context: &RequestContext) -> Result<UserContext> {
    match (context.uid(), context.gid()) {
        (Some(uid), Some(gid)) => Ok(UserContext::new(uid, gid)),
        _ => {
            error!("Request has no caller ids");
            Err(Errno::EPERM)
        }
    }
}

/// `name` as UTF-8. `what` names what it is, for the error logged if it is not
fn as_utf8<'a>(name: &'a OsStr, what: &str) -> Result<&'a str> {
    name.to_str().ok_or_else(|| {
        error!("{what} is not UTF-8");
        Errno::EINVAL
    })
}

fn as_file_kind(kind: FileType) -> Option<FileKind> {
    match kind {
        FileType::RegularFile => Some(FileKind::File),
        FileType::Symlink => Some(FileKind::Symlink),
        FileType::Directory => Some(FileKind::Directory),
        _ => None,
    }
}

fn as_timestamp(time: TimeOrNow) -> Timestamp {
    match time {
        TimeOrNow::SpecificTime(x) => {
            let (seconds, nanos) = match x.duration_since(UNIX_EPOCH) {
                Ok(x) => (x.as_secs() as i64, x.subsec_nanos() as i32),
                // We get an error if the timestamp if before the epoch
                Err(error) => (
                    -(error.duration().as_secs() as i64),
                    error.duration().subsec_nanos() as i32,
                ),
            };
            Timestamp::new(seconds, nanos)
        }
        TimeOrNow::Now => Timestamp::new(0, libc::UTIME_NOW as i32),
    }
}

fn entry(attr: FileAttr) -> EntryResponse {
    EntryResponse::new(Duration::ZERO, Duration::ZERO, attr, Generation(0))
}

fn attr(attr: FileAttr) -> AttrResponse {
    AttrResponse::new(Duration::ZERO, attr)
}

// Requests that only read are run within RequestContext::interruptible(), so that a process
// waiting on a server that does not answer can be interrupted. Requests that change the
// filesystem are not, since the server may still complete one after the process was told
// that it failed with EINTR.
impl AsyncFilesystem for FleetFUSE {
    async fn lookup(
        &self,
        context: &RequestContext,
        parent: INodeNo,
        name: &OsStr,
    ) -> Result<EntryResponse> {
        let name = as_utf8(name, "Path component")?;
        let user = caller(context)?;
        // TODO: avoid this double lookup
        let attr = context
            .interruptible(async {
                let inode = self.client.lookup(parent.0, name, user).await?;
                self.client.getattr(inode).await
            })
            .await??;
        Ok(entry(attr))
    }

    async fn getattr(
        &self,
        context: &RequestContext,
        inode: INodeNo,
        _file_handle: Option<FileHandle>,
    ) -> Result<AttrResponse> {
        debug!("getattr() called with {:?}", inode);
        let file_attr = context
            .interruptible(self.client.getattr(inode.0))
            .await??;
        Ok(attr(file_attr))
    }

    async fn setattr(
        &self,
        context: &RequestContext,
        inode: INodeNo,
        changes: SetAttr,
        file_handle: Option<FileHandle>,
        _kill_suid_gid: bool,
    ) -> Result<AttrResponse> {
        let user = caller(context)?;
        if let Some(mode) = changes.mode {
            debug!("chmod() called with {:?}, {:o}", inode, mode);
            self.client
                .chmod(inode.0, u32::from(mode.bits()), user)
                .await?;
        }

        if changes.uid.is_some() || changes.gid.is_some() {
            debug!(
                "chown() called with {:?} {:?} {:?}",
                inode, changes.uid, changes.gid
            );
            if let Some(gid) = changes.gid {
                // Non-root users can only change gid to a group they're in
                if user.uid() != 0 && !get_groups(context.pid()).contains(&gid) {
                    return Err(Errno::EPERM);
                }
            }
            self.client
                .chown(inode.0, changes.uid, changes.gid, user)
                .await?;
        }

        if let Some(size) = changes.size {
            debug!("truncate() called with {:?}", inode);
            if let Some(handle) = file_handle {
                // If the file handle is available, check access locally.
                // This is important as it preserves the semantic that a file handle opened
                // with W_OK will never fail to truncate, even if the file has been subsequently
                // chmod'ed
                if self.check_write(handle) {
                    self.client
                        .truncate(inode.0, size, UserContext::new(0, 0))
                        .await?;
                } else {
                    return Err(Errno::EACCES);
                }
            } else {
                self.client.truncate(inode.0, size, user).await?;
            }
        }

        if changes.atime.is_some() || changes.mtime.is_some() {
            debug!(
                "utimens() called with {:?}, {:?}, {:?}",
                inode, changes.atime, changes.mtime
            );
            self.client
                .utimens(
                    inode.0,
                    changes.atime.map(as_timestamp),
                    changes.mtime.map(as_timestamp),
                    user,
                )
                .await?;
        }

        Ok(attr(self.client.getattr(inode.0).await?))
    }

    async fn readlink(&self, context: &RequestContext, inode: INodeNo) -> Result<PathBuf> {
        debug!("readlink() called on {:?}", inode);
        let data = context
            .interruptible(self.client.readlink(inode.0))
            .await??;
        Ok(PathBuf::from(OsString::from_vec(data)))
    }

    async fn mknod(
        &self,
        _context: &RequestContext,
        parent: INodeNo,
        name: &OsStr,
        kind: FileType,
        mode: Mode,
        _umask: Mode,
        _rdev: u32,
        owner: Owner,
        _security_contexts: &[SecurityContext<'_>],
    ) -> Result<EntryResponse> {
        let name = as_utf8(name, "Path component")?;
        let Some(file_kind) = as_file_kind(kind) else {
            // TODO
            warn!(
                "mknod() implementation is incomplete. Only supports regular files, symlinks, and directories. Got {:?}",
                kind
            );
            return Err(Errno::ENOSYS);
        };
        let attr = self
            .client
            .create(parent.0, name, owner.uid, owner.gid, mode.bits(), file_kind)
            .await?;
        Ok(entry(attr))
    }

    async fn mkdir(
        &self,
        _context: &RequestContext,
        parent: INodeNo,
        name: &OsStr,
        mode: Mode,
        _umask: Mode,
        owner: Owner,
        _security_contexts: &[SecurityContext<'_>],
    ) -> Result<EntryResponse> {
        debug!("mkdir() called with {:?} {:?} {:o}", parent, name, mode);
        let name = as_utf8(name, "Path component")?;
        let attr = self
            .client
            .mkdir(parent.0, name, owner.uid, owner.gid, mode.bits())
            .await?;
        Ok(entry(attr))
    }

    async fn symlink(
        &self,
        _context: &RequestContext,
        parent: INodeNo,
        link_name: &OsStr,
        target: &Path,
        owner: Owner,
        _security_contexts: &[SecurityContext<'_>],
    ) -> Result<EntryResponse> {
        debug!(
            "symlink() called with {:?} {:?} {:?}",
            parent, link_name, target
        );
        let link_name = as_utf8(link_name, "Path component")?;
        let target = as_utf8(target.as_os_str(), "Link")?;

        let attrs = self
            .client
            .create(
                parent.0,
                link_name,
                owner.uid,
                owner.gid,
                0o755,
                FileKind::Symlink,
            )
            .await?;
        self.client
            .truncate(attrs.ino.0, 0, UserContext::new(owner.uid, owner.gid))
            .await?;
        self.client.write(attrs.ino.0, target.as_bytes(), 0).await?;

        Ok(entry(attrs))
    }

    async fn unlink(&self, context: &RequestContext, parent: INodeNo, name: &OsStr) -> Result<()> {
        debug!("unlink() called with {:?} {:?}", parent, name);
        let name = as_utf8(name, "Path component")?;
        self.client.unlink(parent.0, name, caller(context)?).await?;
        Ok(())
    }

    async fn rmdir(&self, context: &RequestContext, parent: INodeNo, name: &OsStr) -> Result<()> {
        debug!("rmdir() called with {:?} {:?}", parent, name);
        let name = as_utf8(name, "Path component")?;
        self.client.rmdir(parent.0, name, caller(context)?).await?;
        Ok(())
    }

    async fn rename(
        &self,
        context: &RequestContext,
        parent: INodeNo,
        name: &OsStr,
        new_parent: INodeNo,
        new_name: &OsStr,
        _flags: RenameFlags,
        _owner: Option<Owner>,
    ) -> Result<()> {
        let name = as_utf8(name, "Path component")?;
        let new_name = as_utf8(new_name, "Path component")?;
        self.client
            .rename(parent.0, name, new_parent.0, new_name, caller(context)?)
            .await?;
        Ok(())
    }

    async fn link(
        &self,
        context: &RequestContext,
        inode: INodeNo,
        new_parent: INodeNo,
        new_name: &OsStr,
    ) -> Result<EntryResponse> {
        debug!(
            "link() called for {}, {}, {:?}",
            inode, new_parent, new_name
        );
        let new_name = as_utf8(new_name, "Path component")?;
        let attr = self
            .client
            .hardlink(inode.0, new_parent.0, new_name, caller(context)?)
            .await?;
        Ok(entry(attr))
    }

    async fn open(
        &self,
        context: &RequestContext,
        inode: INodeNo,
        flags: OpenFlags,
        _kill_suid_gid: bool,
    ) -> Result<OpenResponse> {
        debug!("open() called for {:?}", inode);
        let (access_mask, read, write) = match flags.acc_mode() {
            fuser::OpenAccMode::O_RDONLY => {
                // Behavior is undefined, but most filesystems return EACCES
                if flags.0 & libc::O_TRUNC != 0 {
                    return Err(Errno::EACCES);
                }
                if flags.0 & FMODE_EXEC != 0 {
                    // Open is from internal exec syscall
                    (libc::X_OK, true, false)
                } else {
                    (libc::R_OK, true, false)
                }
            }
            fuser::OpenAccMode::O_WRONLY => (libc::W_OK, false, true),
            fuser::OpenAccMode::O_RDWR => (libc::R_OK | libc::W_OK, true, true),
        };

        self.open_checked(context, inode, access_mask, read, write)
            .await
    }

    async fn release(
        &self,
        inode: INodeNo,
        file_handle: FileHandle,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        _flush: bool,
    ) -> Result<()> {
        debug!("release() called on {:?} {}", inode, file_handle);
        self.deallocate_file_handle(file_handle);
        Ok(())
    }

    async fn read(
        &self,
        context: &RequestContext,
        inode: INodeNo,
        file_handle: FileHandle,
        offset: u64,
        size: u32,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
    ) -> Result<ReadResponse> {
        debug!("read() called on {:?}", inode);
        if !self.check_read(file_handle) {
            return Err(Errno::EACCES);
        }

        let data = context
            .interruptible(self.client.read(inode.0, offset, size))
            .await??;
        Ok(ReadResponse::new(data))
    }

    async fn write(
        &self,
        _context: &RequestContext,
        inode: INodeNo,
        file_handle: FileHandle,
        offset: u64,
        data: WriteData,
        _write_flags: WriteFlags,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
    ) -> Result<u32> {
        debug!("write() called with {:?}", inode);
        if !self.check_write(file_handle) {
            return Err(Errno::EACCES);
        }
        Ok(self.client.write(inode.0, &data, offset).await?)
    }

    async fn flush(
        &self,
        _context: &RequestContext,
        inode: INodeNo,
        _file_handle: FileHandle,
        _lock_owner: LockOwner,
    ) -> Result<()> {
        debug!("flush() called on {:?}", inode);
        Err(Errno::ENOSYS)
    }

    async fn fsync(
        &self,
        _context: &RequestContext,
        inode: INodeNo,
        _file_handle: FileHandle,
        _datasync: bool,
    ) -> Result<()> {
        debug!("fsync() called with {:?}", inode);
        self.client.fsync(inode.0).await?;
        Ok(())
    }

    async fn opendir(
        &self,
        context: &RequestContext,
        inode: INodeNo,
        flags: OpenFlags,
    ) -> Result<OpenResponse> {
        debug!("opendir() called on {:?}", inode);
        let (access_mask, read, write) = match flags.acc_mode() {
            fuser::OpenAccMode::O_RDONLY => {
                // Behavior is undefined, but most filesystems return EACCES
                if flags.0 & libc::O_TRUNC != 0 {
                    return Err(Errno::EACCES);
                }
                (libc::R_OK, true, false)
            }
            fuser::OpenAccMode::O_WRONLY => (libc::W_OK, false, true),
            fuser::OpenAccMode::O_RDWR => (libc::R_OK | libc::W_OK, true, true),
        };

        self.open_checked(context, inode, access_mask, read, write)
            .await
    }

    // TODO: send offset to server and do pagination
    async fn readdir(
        &self,
        context: &RequestContext,
        inode: INodeNo,
        _file_handle: FileHandle,
        offset: u64,
        mut builder: DirEntListBuilder,
    ) -> Result<DirEntList> {
        debug!("readdir() called with {:?}", inode);
        let entries = context
            .interruptible(self.client.readdir(inode.0))
            .await??;
        for (index, (inode, name, file_type)) in entries.iter().enumerate().skip(offset as usize) {
            // The offset of an entry is that of the entry after it, where a later call resumes
            if builder
                .add(index as u64 + 1, name, INodeNo(*inode), *file_type)
                .is_err()
            {
                break;
            }
        }

        Ok(builder.build())
    }

    async fn releasedir(
        &self,
        inode: INodeNo,
        file_handle: FileHandle,
        _flags: OpenFlags,
    ) -> Result<()> {
        debug!("releasedir() called on {:?} {}", inode, file_handle);
        self.deallocate_file_handle(file_handle);
        Ok(())
    }

    async fn fsyncdir(
        &self,
        _context: &RequestContext,
        inode: INodeNo,
        _file_handle: FileHandle,
        _datasync: bool,
    ) -> Result<()> {
        debug!("fsyncdir() called with {:?}", inode);
        self.client.fsync(inode.0).await?;
        Ok(())
    }

    async fn statfs(&self, context: &RequestContext, _inode: INodeNo) -> Result<StatfsResponse> {
        debug!("statfs()");
        let info = context.interruptible(self.client.statfs()).await??;
        let mut response = StatfsResponse::default();
        response.blocks = 10;
        response.bfree = 10;
        response.bavail = 10;
        response.files = 1;
        response.ffree = 10;
        response.bsize = info.block_size;
        response.namelen = info.max_name_length;
        response.frsize = 4096;
        Ok(response)
    }

    async fn setxattr(
        &self,
        context: &RequestContext,
        inode: INodeNo,
        name: &OsStr,
        value: &[u8],
        _flags: XattrFlags,
        _kill_sgid: bool,
    ) -> Result<()> {
        debug!("setxattr() called with {:?} {:?} {:?}", inode, name, value);
        let name = as_utf8(name, "Key")?;
        self.client
            .setxattr(inode.0, name, value, caller(context)?)
            .await?;
        Ok(())
    }

    async fn getxattr(
        &self,
        context: &RequestContext,
        inode: INodeNo,
        name: &OsStr,
    ) -> Result<Vec<u8>> {
        debug!("getxattr() called with {:?} {:?}", inode, name);
        let name = as_utf8(name, "Key")?;
        let user = caller(context)?;
        Ok(context
            .interruptible(self.client.getxattr(inode.0, name, user))
            .await??)
    }

    async fn listxattr(&self, context: &RequestContext, inode: INodeNo) -> Result<Vec<OsString>> {
        debug!("listxattr() called with {:?}", inode);
        let xattrs = context
            .interruptible(self.client.listxattr(inode.0))
            .await??;
        Ok(xattrs.into_iter().map(OsString::from).collect())
    }

    async fn removexattr(
        &self,
        context: &RequestContext,
        inode: INodeNo,
        name: &OsStr,
    ) -> Result<()> {
        debug!("removexattr() called with {:?} {:?}", inode, name);
        let name = as_utf8(name, "Key")?;
        self.client
            .removexattr(inode.0, name, caller(context)?)
            .await?;
        Ok(())
    }

    async fn access(
        &self,
        context: &RequestContext,
        inode: INodeNo,
        mask: AccessFlags,
    ) -> Result<()> {
        debug!("access() called with {:?} {:?}", inode, mask);
        let user = caller(context)?;
        let attr = context
            .interruptible(self.client.getattr(inode.0))
            .await??;
        if check_access(
            attr.uid,
            attr.gid,
            attr.perm,
            user.uid(),
            user.gid(),
            mask.bits(),
        ) {
            Ok(())
        } else {
            Err(Errno::EACCES)
        }
    }

    async fn create(
        &self,
        _context: &RequestContext,
        parent: INodeNo,
        name: &OsStr,
        mode: Mode,
        _umask: Mode,
        flags: OpenFlags,
        _kill_suid_gid: bool,
        owner: Owner,
        _security_contexts: &[SecurityContext<'_>],
    ) -> Result<(EntryResponse, OpenResponse)> {
        debug!("create() called with {:?} {:?}", parent, name);
        let name = as_utf8(name, "Path component")?;
        let (read, write) = match flags.acc_mode() {
            fuser::OpenAccMode::O_RDONLY => (true, false),
            fuser::OpenAccMode::O_WRONLY => (false, true),
            fuser::OpenAccMode::O_RDWR => (true, true),
        };
        let attr = self
            .client
            .create(
                parent.0,
                name,
                owner.uid,
                owner.gid,
                mode.bits(),
                FileKind::File,
            )
            .await?;
        // TODO: implement flags
        let opened = OpenResponse::new(self.allocate_file_handle(read, write), self.fopen_flags());
        Ok((entry(attr), opened))
    }
}

fn get_groups(pid: u32) -> Vec<u32> {
    let path = format!("/proc/{pid}/task/{pid}/status");
    let file = File::open(path).unwrap();
    for line in BufReader::new(file).lines() {
        let line = line.unwrap();
        if line.starts_with("Groups:") {
            return line["Groups: ".len()..]
                .split(' ')
                .filter(|x| !x.trim().is_empty())
                .map(|x| x.parse::<u32>().unwrap())
                .collect();
        }
    }

    vec![]
}
