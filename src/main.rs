use async_trait::async_trait;
use std::collections::HashMap;
use std::env::args;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::oneshot;

#[async_trait]
trait Committer: Send + Sync + 'static {
    /// Write a value into the store.
    /// The write blocks until the group commit timeout occurs, to give us the ability
    /// to batch multiple writes at once.
    async fn write(&self, key: Vec<u8>, value: Vec<u8>);

    async fn group_commit(&self);
}

#[derive(Default)]
struct DefaultCommiter {
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    /// Memtable that holds the individual writes.
    memtable: HashMap<Vec<u8>, Vec<u8>>,
    /// A set of channels that will be signaled to allow waiting server threads
    /// to ACK the write to their client.
    waiters: Vec<oneshot::Sender<()>>,
}

#[async_trait]
impl Committer for DefaultCommiter {
    async fn write(&self, key: Vec<u8>, value: Vec<u8>) {
        let (tx, rx) = oneshot::channel();

        {
            let mut guard = self.state.lock().unwrap();
            guard.memtable.insert(key, value);
            guard.waiters.push(tx);
        }

        // the task will block until group commit runs
        rx.await.unwrap();
    }

    async fn group_commit(&self) {
        tracing::info!("triggering next group commit");
        let (writers, memtable) = {
            let mut guard = self.state.lock().unwrap();
            (
                std::mem::take(&mut guard.waiters),
                std::mem::take(&mut guard.memtable),
            )
        };

        // In a real implementation, we'd take the values out of the memtable and
        // ship them off to S3. Here we just ignore them.
        drop(memtable);

        tracing::info!("group commit: {} writes", writers.len());

        for writer in writers {
            // TODO(aduffy): handle task being killed.
            writer.send(()).unwrap();
        }
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let mode = args().nth(1).unwrap_or("server".to_string());

    if mode == "server" {
        do_server().await.expect("do_server");
    } else {
        let key = args().nth(2).unwrap_or("key".to_string());
        let val = args().nth(3).unwrap_or("key".to_string());
        do_client(key, val).await.expect("do_client");
    }
}

async fn do_client(key: String, value: String) -> anyhow::Result<()> {
    tracing::info!("client: SET \"{key}\" => \"{value}\"");

    let key = key.as_bytes();
    let val = value.as_bytes();

    let key_len = key.len() as u32;
    let val_len = val.len() as u32;

    // Create a connection to the server.
    let addr = "127.0.0.1:3333".parse()?;
    let socket = TcpSocket::new_v4()?;
    let mut socket = socket.connect(addr).await?;
    socket.write_u32(key_len).await?;
    socket.write_u32(val_len).await?;
    socket.write_all(key).await?;
    socket.write_all(val).await?;

    socket.flush().await?;

    // We are expecting an "OK" message to be sent back
    let mut expected = [0u8; 2];

    let start = Instant::now();
    socket.read_exact(&mut expected).await?;
    assert_eq!(&expected, b"OK");

    let block_time = start.elapsed();
    tracing::info!("client waited {block_time:?} for group commit signal");

    Ok(())
}

async fn do_server() -> anyhow::Result<()> {
    let socket = TcpListener::bind("127.0.0.1:3333").await?;
    let committer: Arc<dyn Committer> = Arc::new(DefaultCommiter::default());

    // Spawn a task to buffer ~200ms of commits
    let writer = Arc::clone(&committer);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(1_000)).await;
            writer.group_commit().await;
        }
    });

    loop {
        let (stream, _) = socket.accept().await?;
        tokio::spawn(handle_connection(stream, Arc::clone(&committer)));
    }
}

async fn handle_connection(
    mut stream: TcpStream,
    committer: Arc<dyn Committer>,
) -> anyhow::Result<()> {
    // 4 bytes key len, 4 bytes value len, remainder is key+value.
    let mut buf = [0u8; 4];
    stream.read_exact(&mut buf).await?;

    let key_len = u32::from_be_bytes(buf);

    stream.read_exact(&mut buf).await?;

    let value_len = u32::from_be_bytes(buf);

    let mut key_buf = vec![0u8; key_len as usize];
    let mut value_buf = vec![0u8; value_len as usize];

    stream.read_exact(&mut key_buf).await?;
    stream.read_exact(&mut value_buf).await?;

    // block on commiter writing
    committer.write(key_buf, value_buf).await;

    stream.write_all(b"OK").await?;
    stream.flush().await?;

    Ok(())
}
