use ankurah_stream::{Reader, SigningKey, SigningSchedule, Writer};
use tokio_util::compat::{Compat, TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

type Pipe = Compat<tokio::io::DuplexStream>;

pub fn test_stream() -> (Writer<Pipe>, Reader<'static, Pipe>) {
    let (sink, source) = tokio::io::duplex(1024);
    let signer = SigningKey::from_bytes(&[42; 32]);
    let writer = Writer::signed(sink.compat_write(), &signer, SigningSchedule::OnFinish);
    (writer, Reader::new(source.compat()))
}
