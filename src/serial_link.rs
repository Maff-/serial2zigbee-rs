use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_serial::{ClearBuffer, DataBits, FlowControl, Parity, SerialPort, SerialPortBuilderExt, SerialStream, StopBits};
use tracing::{info, warn};

use crate::config::{DtrOnClosePolicy, DtrOnOpenPolicy, SerialConfig};

const MAX_LINE_LEN: usize = 4096;

enum TransportStream {
    Serial(SerialStream),
    Tcp(TcpStream),
}

pub struct SerialLink {
    port_spec: String,
    stream: TransportStream,
    line_buf: Vec<u8>,
    is_tcp: bool,
    lower_dtr_on_close: DtrOnClosePolicy,
}

impl SerialLink {
    /// Open a local serial port or `tcp://host:port` remote serial socket.
    pub async fn connect(port_spec: &str, cfg: &SerialConfig) -> Result<Self> {
        if let Some(addr) = port_spec.strip_prefix("tcp://") {
            info!("Connecting to '{port_spec}' ...");
            let stream = TcpStream::connect(addr)
                .await
                .with_context(|| format!("connect '{port_spec}' failed"))?;
            info!("open '{port_spec}' succeeded.");
            return Ok(Self {
                port_spec: port_spec.to_string(),
                stream: TransportStream::Tcp(stream),
                line_buf: Vec::with_capacity(512),
                is_tcp: true,
                lower_dtr_on_close: cfg.lower_dtr_on_close,
            });
        }

        info!("Connecting to '{port_spec}' at {} baud ...", cfg.baudrate);
        let builder = tokio_serial::new(port_spec, cfg.baudrate)
            .data_bits(DataBits::Eight)
            .parity(Parity::None)
            .stop_bits(StopBits::One)
            .flow_control(FlowControl::None);

        let mut serial = builder
            .open_native_async()
            .with_context(|| format!("Unable to open '{port_spec}'"))?;

        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            set_unix_hupcl(
                serial.as_raw_fd(),
                matches!(cfg.lower_dtr_on_close, DtrOnClosePolicy::Always),
            );
        }

        if cfg.lower_dtr_on_open == DtrOnOpenPolicy::Always {
            if let Err(err) = serial.write_data_terminal_ready(false) {
                warn!("failed to clear DTR on '{port_spec}': {err}");
            }
            if let Err(err) = serial.write_data_terminal_ready(true) {
                warn!("failed to set DTR on '{port_spec}': {err}");
            }
        }

        if cfg.silent_interval > 0 {
            info!("silent interval started for {} msec", cfg.silent_interval);
            tokio::time::sleep(Duration::from_millis(cfg.silent_interval)).await;
            if let Err(err) = serial.clear(ClearBuffer::All) {
                warn!("failed to flush serial buffers on '{port_spec}': {err}");
            }
        }

        info!("open '{port_spec}' succeeded.");
        Ok(Self {
            port_spec: port_spec.to_string(),
            stream: TransportStream::Serial(serial),
            line_buf: Vec::with_capacity(512),
            is_tcp: false,
            lower_dtr_on_close: cfg.lower_dtr_on_close,
        })
    }

    pub fn is_tcp(&self) -> bool {
        self.is_tcp
    }

    /// Cancel-safe read of the next `\n`-terminated line (with `\r` stripped).
    /// Returns `Ok(None)` on EOF/disconnect.
    pub async fn read_line(&mut self) -> Result<Option<String>> {
        let mut tmp = [0u8; 512];
        loop {
            if let Some(pos) = self.line_buf.iter().position(|&b| b == b'\n') {
                let raw = self.line_buf.drain(..=pos).collect::<Vec<u8>>();
                let trimmed = raw
                    .iter()
                    .copied()
                    .filter(|&b| b != b'\n' && b != b'\r')
                    .collect::<Vec<u8>>();
                return Ok(Some(String::from_utf8_lossy(&trimmed).into_owned()));
            }

            let n = match &mut self.stream {
                TransportStream::Serial(s) => s.read(&mut tmp).await?,
                TransportStream::Tcp(t) => t.read(&mut tmp).await?,
            };
            if n == 0 {
                return Ok(None);
            }
            for &b in &tmp[..n] {
                if b == b'\r' {
                    continue;
                }
                if b != b'\n' && self.line_buf.len() >= MAX_LINE_LEN {
                    self.line_buf.clear();
                    warn!("buffer garbage > {MAX_LINE_LEN} flushed on '{}'", self.port_spec);
                }
                self.line_buf.push(b);
            }
        }
    }

    pub async fn write_all(&mut self, data: &[u8]) -> Result<()> {
        match &mut self.stream {
            TransportStream::Serial(s) => {
                s.write_all(data).await?;
                s.flush().await?;
            }
            TransportStream::Tcp(t) => {
                t.write_all(data).await?;
                t.flush().await?;
            }
        }
        Ok(())
    }

    /// Apply DTR-on-close policy before dropping the underlying stream.
    pub fn close(mut self, serial_data_received: bool) {
        if let TransportStream::Serial(ref mut serial) = self.stream {
            let should_lower = match self.lower_dtr_on_close {
                DtrOnClosePolicy::Never => false,
                DtrOnClosePolicy::Always => true,
                DtrOnClosePolicy::IfIdle => !serial_data_received,
            };
            if should_lower {
                #[cfg(unix)]
                {
                    use std::os::unix::io::AsRawFd;
                    set_unix_hupcl(serial.as_raw_fd(), true);
                }
                if self.lower_dtr_on_close == DtrOnClosePolicy::IfIdle {
                    warn!("HUPCL activated due to inactivity on '{}'", self.port_spec);
                }
                let _ = serial.write_data_terminal_ready(false);
            }
        }
        info!("serial close '{}'", self.port_spec);
    }
}

/// Parse `tcp://...` addresses just to validate format if needed in tests.
#[allow(dead_code)]
pub fn parse_tcp_endpoint(port_spec: &str) -> Result<String> {
    port_spec
        .strip_prefix("tcp://")
        .map(ToString::to_string)
        .ok_or_else(|| anyhow!("not a tcp:// endpoint: {port_spec}"))
}

#[cfg(unix)]
fn set_unix_hupcl(fd: std::os::unix::io::RawFd, enable: bool) {
    unsafe {
        let mut termios: libc::termios = std::mem::zeroed();
        if libc::tcgetattr(fd, &mut termios) == 0 {
            if enable {
                termios.c_cflag |= libc::HUPCL;
            } else {
                termios.c_cflag &= !libc::HUPCL;
            }
            let _ = libc::tcsetattr(fd, libc::TCSANOW, &termios);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn tcp_serial_link_reads_and_writes_lines() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            sock.write_all(b"[1,\"src/dev/temp\",21]\r\n").await.unwrap();

            let mut buf = [0u8; 64];
            let n = sock.read(&mut buf).await.unwrap();
            String::from_utf8_lossy(&buf[..n]).into_owned()
        });

        let cfg = SerialConfig::default();
        let mut link = SerialLink::connect(&format!("tcp://{addr}"), &cfg)
            .await
            .unwrap();
        assert!(link.is_tcp());

        let line = link.read_line().await.unwrap().unwrap();
        assert_eq!(line, "[1,\"src/dev/temp\",21]");

        link.write_all(b"[2,\"dev\",\"\"]\r\n").await.unwrap();
        link.close(true);

        let received = server.await.unwrap();
        assert_eq!(received, "[2,\"dev\",\"\"]\r\n");
    }
}

