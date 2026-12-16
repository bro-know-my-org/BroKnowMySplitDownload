//! Each active connection holds a receiver, including upgraded tunnels.
use tokio::{
    net::{TcpListener, TcpStream},
    sync::watch,
    task::JoinSet,
};
pub type Shutdown = watch::Receiver<()>;

pub async fn accept<F: Future<Output = ()> + Send + 'static>(
    listener: TcpListener,
    mut stop: Shutdown,
    connection: impl Fn(TcpStream, Shutdown) -> F,
) -> anyhow::Result<()> {
    let mut tasks = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => break,
            Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
            accepted = listener.accept() => {
                tasks.spawn(connection(accepted?.0, stop.clone()));
            }
        }
    }
    drop(listener);
    while tasks.join_next().await.is_some() {}
    Ok(())
}
