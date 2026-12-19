use std::ffi::OsString;
use std::net::SocketAddr;

use crate::base::response_or_error;
use crate::base::{
    EntryMetadata, ErrorCode, FileKind, Request, Timestamp, UserContext, WireResponse,
    encode_request,
};
use crate::client::tcp_client::TcpClient;
use crate::storage::ROOT_INODE;
use fuser::FileAttr;
use std::time::SystemTime;
use zerialize::List;

fn to_fuse_file_type(file_type: FileKind) -> fuser::FileType {
    match file_type {
        FileKind::File => fuser::FileType::RegularFile,
        FileKind::Directory => fuser::FileType::Directory,
        FileKind::Symlink => fuser::FileType::Symlink,
    }
}

pub struct StatFS {
    pub block_size: u32,
    pub max_name_length: u32,
}

fn metadata_to_fuse_fileattr(metadata: &EntryMetadata) -> FileAttr {
    FileAttr {
        ino: fuser::INodeNo(metadata.inode),
        size: metadata.size_bytes,
        blocks: metadata.size_blocks,
        atime: metadata.last_access_time.into(),
        mtime: metadata.last_modified_time.into(),
        ctime: metadata.last_metadata_modified_time.into(),
        crtime: SystemTime::UNIX_EPOCH,
        kind: to_fuse_file_type(metadata.kind),
        perm: metadata.mode,
        nlink: metadata.hard_links,
        uid: metadata.user_id,
        gid: metadata.group_id,
        rdev: metadata.device_id,
        flags: 0,
        blksize: metadata.block_size,
    }
}

fn empty_response(buffer: &[u8]) -> Result<(), ErrorCode> {
    response_or_error(buffer)?
        .as_empty_response()
        .ok_or(ErrorCode::BadResponse)
}

fn attr_response(buffer: &[u8]) -> Result<FileAttr, ErrorCode> {
    let response = response_or_error(buffer)?;
    Ok(metadata_to_fuse_fileattr(
        &response.as_attr_response().unwrap(),
    ))
}

pub struct NodeClient {
    tcp_client: TcpClient,
}

impl NodeClient {
    pub fn new(server_ip_port: SocketAddr) -> NodeClient {
        NodeClient {
            tcp_client: TcpClient::new(server_ip_port),
        }
    }

    /// Sends `request`, and returns the buffer that holds the response to it
    async fn send(&self, request: Request<'_>) -> Result<Vec<u8>, ErrorCode> {
        let request_buffer = encode_request(&request);
        self.tcp_client
            .send_and_receive(&request_buffer)
            .await
            .map_err(|_| ErrorCode::Uncategorized)
    }

    pub async fn filesystem_ready(&self) -> Result<(), ErrorCode> {
        let buffer = self.send(Request::FilesystemReady).await?;
        empty_response(&buffer)
    }

    pub async fn fsck(&self) -> Result<(), ErrorCode> {
        let buffer = self.send(Request::FilesystemCheck).await?;
        empty_response(&buffer)
    }

    pub async fn mkdir(
        &self,
        parent: u64,
        name: &str,
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> Result<FileAttr, ErrorCode> {
        let request = Request::Mkdir {
            parent,
            name,
            uid,
            gid,
            mode,
        };

        let buffer = self.send(request).await?;
        attr_response(&buffer)
    }

    pub async fn lookup(
        &self,
        parent: u64,
        name: &str,
        context: UserContext,
    ) -> Result<u64, ErrorCode> {
        let buffer = self
            .send(Request::Lookup {
                parent,
                name,
                context,
            })
            .await?;

        response_or_error(&buffer)?
            .as_inode_response()
            .ok_or(ErrorCode::BadResponse)
    }

    pub async fn create(
        &self,
        parent: u64,
        name: &str,
        uid: u32,
        gid: u32,
        mode: u16,
        kind: FileKind,
    ) -> Result<FileAttr, ErrorCode> {
        let buffer = self
            .send(Request::Create {
                parent,
                name,
                uid,
                gid,
                mode,
                kind,
            })
            .await?;
        attr_response(&buffer)
    }

    pub async fn statfs(&self) -> Result<StatFS, ErrorCode> {
        let buffer = self.send(Request::FilesystemInformation).await?;
        if let WireResponse::FilesystemInformation {
            block_size,
            max_name_length,
        } = response_or_error(&buffer)?
        {
            Ok(StatFS {
                block_size,
                max_name_length,
            })
        } else {
            Err(ErrorCode::BadResponse)
        }
    }

    pub async fn getattr(&self, inode: u64) -> Result<FileAttr, ErrorCode> {
        let buffer = self.send(Request::GetAttr { inode }).await?;
        attr_response(&buffer)
    }

    pub async fn getxattr(
        &self,
        inode: u64,
        key: &str,
        context: UserContext,
    ) -> Result<Vec<u8>, ErrorCode> {
        let buffer = self
            .send(Request::GetXattr {
                inode,
                key,
                context,
            })
            .await?;
        let response = response_or_error(&buffer)?;
        let data = response.as_read_response().ok_or(ErrorCode::BadResponse)?;

        Ok(data.to_vec())
    }

    pub async fn listxattr(&self, inode: u64) -> Result<Vec<String>, ErrorCode> {
        let buffer = self.send(Request::ListXattrs { inode }).await?;
        let response = response_or_error(&buffer)?;

        let xattrs = response
            .as_xattrs_response()
            .ok_or(ErrorCode::BadResponse)?;

        let attrs = xattrs.iter().map(|x| x.to_string()).collect();

        Ok(attrs)
    }

    pub async fn setxattr(
        &self,
        inode: u64,
        key: &str,
        value: &[u8],
        context: UserContext,
    ) -> Result<(), ErrorCode> {
        let buffer = self
            .send(Request::SetXattr {
                inode,
                key,
                value,
                context,
            })
            .await?;
        empty_response(&buffer)
    }

    pub async fn removexattr(
        &self,
        inode: u64,
        key: &str,
        context: UserContext,
    ) -> Result<(), ErrorCode> {
        let request = Request::RemoveXattr {
            inode,
            key,
            context,
        };

        let buffer = self.send(request).await?;
        empty_response(&buffer)
    }

    pub async fn utimens(
        &self,
        inode: u64,
        atime: Option<Timestamp>,
        mtime: Option<Timestamp>,
        context: UserContext,
    ) -> Result<(), ErrorCode> {
        assert_ne!(inode, ROOT_INODE);
        let request = Request::Utimens {
            inode,
            atime,
            mtime,
            context,
        };

        let buffer = self.send(request).await?;
        empty_response(&buffer)
    }

    pub async fn chmod(
        &self,
        inode: u64,
        mode: u32,
        context: UserContext,
    ) -> Result<(), ErrorCode> {
        if inode == ROOT_INODE {
            return Err(ErrorCode::OperationNotPermitted);
        }
        let request = Request::Chmod {
            inode,
            mode,
            context,
        };

        let buffer = self.send(request).await?;
        empty_response(&buffer)
    }

    pub async fn chown(
        &self,
        inode: u64,
        uid: Option<u32>,
        gid: Option<u32>,
        context: UserContext,
    ) -> Result<(), ErrorCode> {
        assert_ne!(inode, ROOT_INODE);
        let request = Request::Chown {
            inode,
            uid,
            gid,
            context,
        };

        let buffer = self.send(request).await?;
        empty_response(&buffer)
    }

    pub async fn hardlink(
        &self,
        inode: u64,
        new_parent: u64,
        new_name: &str,
        context: UserContext,
    ) -> Result<FileAttr, ErrorCode> {
        assert_ne!(inode, ROOT_INODE);
        let request = Request::Hardlink {
            inode,
            new_parent,
            new_name,
            context,
        };

        let buffer = self.send(request).await?;
        attr_response(&buffer)
    }

    pub async fn rename(
        &self,
        parent: u64,
        name: &str,
        new_parent: u64,
        new_name: &str,
        context: UserContext,
    ) -> Result<(), ErrorCode> {
        let request = Request::Rename {
            parent,
            name,
            new_parent,
            new_name,
            context,
        };

        let buffer = self.send(request).await?;
        empty_response(&buffer)
    }

    pub async fn readlink(&self, inode: u64) -> Result<Vec<u8>, ErrorCode> {
        assert_ne!(inode, ROOT_INODE);

        // TODO: this just tries to read a value longer than the longest link.
        // instead we should be using a special readlink message
        self.read(inode, 0, 999_999).await
    }

    pub async fn read(&self, inode: u64, offset: u64, size: u32) -> Result<Vec<u8>, ErrorCode> {
        assert_ne!(inode, ROOT_INODE);

        let buffer = self
            .send(Request::Read {
                inode,
                offset,
                read_size: size,
            })
            .await?;
        let response = response_or_error(&buffer)?;
        let data = response.as_read_response().ok_or(ErrorCode::BadResponse)?;

        Ok(data.to_vec())
    }

    pub async fn readdir(
        &self,
        inode: u64,
    ) -> Result<Vec<(u64, OsString, fuser::FileType)>, ErrorCode> {
        let buffer = self.send(Request::ListDir { inode }).await?;
        let response = response_or_error(&buffer)?;

        let mut result = vec![];
        let entries = response
            .as_directory_listing_response()
            .ok_or(ErrorCode::BadResponse)?;
        for entry in entries.iter() {
            result.push((
                entry.inode,
                OsString::from(entry.name),
                to_fuse_file_type(entry.kind),
            ));
        }

        Ok(result)
    }

    pub async fn truncate(
        &self,
        inode: u64,
        length: u64,
        context: UserContext,
    ) -> Result<(), ErrorCode> {
        assert_ne!(inode, ROOT_INODE);
        let request = Request::Truncate {
            inode,
            new_length: length,
            context,
        };

        let buffer = self.send(request).await?;
        empty_response(&buffer)
    }

    pub async fn write(&self, inode: u64, data: &[u8], offset: u64) -> Result<u32, ErrorCode> {
        let buffer = self
            .send(Request::Write {
                inode,
                offset,
                data,
            })
            .await?;

        response_or_error(&buffer)?
            .as_bytes_written_response()
            .ok_or(ErrorCode::BadResponse)
    }

    pub async fn fsync(&self, inode: u64) -> Result<(), ErrorCode> {
        let buffer = self.send(Request::Fsync { inode }).await?;
        empty_response(&buffer)
    }

    pub async fn unlink(
        &self,
        parent: u64,
        name: &str,
        context: UserContext,
    ) -> Result<(), ErrorCode> {
        let request = Request::Unlink {
            parent,
            name,
            context,
        };

        let buffer = self.send(request).await?;
        empty_response(&buffer)
    }

    pub async fn rmdir(
        &self,
        parent: u64,
        name: &str,
        context: UserContext,
    ) -> Result<(), ErrorCode> {
        let request = Request::Rmdir {
            parent,
            name,
            context,
        };

        let buffer = self.send(request).await?;
        empty_response(&buffer)
    }
}
