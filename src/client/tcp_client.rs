use std::io;
use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::Duration;

use byteorder::{ByteOrder, LittleEndian};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

const TIMEOUT: Duration = Duration::from_secs(10);
// Connections kept open for later requests. More than this many can be open at once, while
// that many requests are in flight, but the extra ones are closed afterwards
const POOL_SIZE: usize = 8;

pub struct TcpClient {
    server: SocketAddr,
    // Connections that are idle, between requests
    pool: Mutex<Vec<TcpStream>>,
}

async fn with_timeout<T>(future: impl Future<Output = io::Result<T>>) -> io::Result<T> {
    timeout(TIMEOUT, future)
        .await
        .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()))
}

impl TcpClient {
    pub fn new(server: SocketAddr) -> TcpClient {
        TcpClient {
            server,
            pool: Mutex::new(Vec::new()),
        }
    }

    async fn connect(&self) -> io::Result<TcpStream> {
        with_timeout(TcpStream::connect(self.server)).await
    }

    fn take_connection(&self) -> Option<TcpStream> {
        self.pool.lock().expect("lock acquisition failed").pop()
    }

    fn return_connection(&self, stream: TcpStream) {
        let mut pool = self.pool.lock().expect("lock acquisition failed");
        if pool.len() < POOL_SIZE {
            pool.push(stream);
        }
    }

    /// Sends `data` as one request, and returns the response to it.
    ///
    /// A connection is only returned to the pool once its response has been read in full.
    /// If this future is dropped part way, the connection it was using is closed instead.
    pub async fn send_and_receive(&self, data: &[u8]) -> io::Result<Vec<u8>> {
        let mut send_buffer = vec![0; data.len() + 4];
        LittleEndian::write_u32(&mut send_buffer, data.len() as u32);
        // TODO: optimize out this copy
        send_buffer[4..].copy_from_slice(data);

        let mut stream = match self.take_connection() {
            Some(stream) => stream,
            None => self.connect().await?,
        };

        if with_timeout(stream.write_all(&send_buffer)).await.is_err() {
            // Retry once
            stream = self.connect().await?;
            with_timeout(stream.write_all(&send_buffer)).await?;
        }

        let data_size = with_timeout(stream.read_u32_le()).await? as usize;
        let mut response = vec![0; data_size];
        with_timeout(stream.read_exact(&mut response)).await?;

        // If the connection is still working, store it back
        self.return_connection(stream);

        Ok(response)
    }
}
