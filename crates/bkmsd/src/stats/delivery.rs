//! HTTP/1 response payload is credited after the downstream transport flushes it.
use super::{collector::Task, model::ErrorKind};
use std::{
    io,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

#[derive(Clone, Default)]
pub struct Delivery(Option<Arc<Mutex<Vec<Arc<Slot>>>>>);

type Credit = Box<dyn Fn(u64) + Send + Sync>;

impl Delivery {
    pub fn new(enabled: bool) -> Self {
        Self(enabled.then(Arc::default))
    }

    pub fn observe(&self, credit: Credit) -> Option<Arc<Slot>> {
        let mut pending = self.0.as_ref()?.lock().unwrap();
        if pending.len() >= 32 {
            return None;
        }
        let slot = Arc::new(Slot {
            credit,
            bytes: 0.into(),
            completion: Mutex::default(),
        });
        pending.push(slot.clone());
        Some(slot)
    }

    pub fn wrap<T>(&self, inner: T) -> Transport<T> {
        Transport {
            inner,
            delivery: self.clone(),
        }
    }

    fn flush(&self) {
        if let Some(pending) = &self.0 {
            pending.lock().unwrap().retain(|slot| slot.flush());
        }
    }
}

#[derive(Default)]
enum Completion {
    #[default]
    Open,
    Finished(Task, Option<ErrorKind>),
    Aborted,
}

pub struct Slot {
    credit: Credit,
    bytes: AtomicU64,
    completion: Mutex<Completion>,
}

impl Slot {
    pub fn buffer(&self, bytes: u64) {
        self.bytes.fetch_add(bytes, Relaxed);
    }

    pub fn finish(&self, task: Task, error: Option<ErrorKind>) {
        *self.completion.lock().unwrap() = Completion::Finished(task, error);
    }

    pub fn abort(&self) {
        *self.completion.lock().unwrap() = Completion::Aborted;
    }

    fn flush(&self) -> bool {
        let bytes = self.bytes.swap(0, Relaxed);
        if bytes != 0 {
            (self.credit)(bytes);
        }
        let mut completion = self.completion.lock().unwrap();
        match std::mem::take(&mut *completion) {
            Completion::Open => true,
            Completion::Finished(mut task, error) => {
                task.finish(error);
                false
            }
            Completion::Aborted => false,
        }
    }
}

pub struct Transport<T> {
    inner: T,
    delivery: Delivery,
}

impl<T: AsyncRead + Unpin> AsyncRead for Transport<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buffer)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Transport<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buffer)
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffers: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write_vectored(cx, buffers)
    }
    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        std::task::ready!(Pin::new(&mut self.inner).poll_flush(cx))?;
        self.delivery.flush();
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
