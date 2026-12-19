use super::collector::Task;
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

pub async fn copy(
    downstream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    upstream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    task: &Task,
) -> io::Result<()> {
    let mut downstream = Meter {
        stream: downstream,
        task,
        upstream: false,
    };
    let mut upstream = Meter {
        stream: upstream,
        task,
        upstream: true,
    };
    tokio::io::copy_bidirectional(&mut downstream, &mut upstream).await?;
    Ok(())
}

struct Meter<'a, T> {
    stream: &'a mut T,
    task: &'a Task,
    upstream: bool,
}

impl<T: AsyncRead + Unpin> AsyncRead for Meter<'_, T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buffer)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Meter<'_, T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = std::task::ready!(Pin::new(&mut self.stream).poll_write(cx, buffer))?;
        self.task.tunnel_bytes(written as u64, self.upstream);
        Poll::Ready(Ok(written))
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

/// Tokio's file writer accepts a buffer before the blocking write completes.
pub struct FileMeter<'a> {
    pub stream: tokio::fs::File,
    pub task: &'a Task,
    pub pending: usize,
}

impl AsyncWrite for FileMeter<'_> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = std::task::ready!(Pin::new(&mut self.stream).poll_write(cx, buffer))?;
        self.task.delivered(self.pending as u64, true);
        self.pending = written;
        Poll::Ready(Ok(written))
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        std::task::ready!(Pin::new(&mut self.stream).poll_flush(cx))?;
        let bytes = std::mem::take(&mut self.pending);
        self.task.delivered(bytes as u64, true);
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        std::task::ready!(self.as_mut().poll_flush(cx))?;
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}
