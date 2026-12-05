use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use tracing::Level;
use tracing_subscriber::fmt::writer::MakeWriter;
use tracing_subscriber::EnvFilter;

use crate::config::LogConfig;

const MAX_ROTATED_FILES: usize = 5;
const MAX_LOG_FILE_SIZE: u64 = 2_000_000;

/// Rotating file writer matching the original `LogFile` behavior:
/// `<prefix>0.log` .. `<prefix>5.log`, rotating at 2MB, optionally mirroring to stdout.
#[derive(Clone)]
pub struct RotatingLogSink {
    inner: Arc<Mutex<RotatingFileState>>,
}

struct RotatingFileState {
    prefix: Option<String>,
    postfix: &'static str,
    max_no: usize,
    max_size: u64,
    console: bool,
    file: Option<File>,
    current_size: u64,
}

impl RotatingLogSink {
    pub fn new(prefix: Option<String>, console: bool) -> Self {
        let console = if prefix.is_none() { true } else { console };
        Self {
            inner: Arc::new(Mutex::new(RotatingFileState {
                prefix,
                postfix: ".log",
                max_no: MAX_ROTATED_FILES,
                max_size: MAX_LOG_FILE_SIZE,
                console,
                file: None,
                current_size: 0,
            })),
        }
    }

    pub fn write_raw_line(&self, line: &str) {
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        let _ = guard.write_line(line.as_bytes());
    }
}

impl RotatingFileState {
    fn open_primary(&mut self) -> io::Result<()> {
        let Some(prefix) = &self.prefix else {
            return Ok(());
        };
        let path = PathBuf::from(format!("{prefix}0{}", self.postfix));
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                let _ = fs::create_dir_all(parent);
            }
        }
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        let size = file.metadata().map(|m| m.len()).unwrap_or(0);
        self.current_size = size;
        self.file = Some(file);
        Ok(())
    }

    fn rotate(&mut self) -> io::Result<()> {
        let Some(prefix) = &self.prefix else {
            return Ok(());
        };
        self.file.take();
        for i in (0..self.max_no).rev() {
            let src = format!("{prefix}{i}{}", self.postfix);
            let dst = format!("{prefix}{}{}", i + 1, self.postfix);
            if PathBuf::from(&src).exists() {
                let _ = fs::rename(&src, &dst);
            }
        }
        self.open_primary()
    }

    fn write_bytes(&mut self, buf: &[u8]) -> io::Result<()> {
        if self.console {
            let mut stdout = io::stdout().lock();
            stdout.write_all(buf)?;
            stdout.flush()?;
        }
        if self.prefix.is_some() {
            if self.file.is_none() {
                if let Err(err) = self.open_primary() {
                    eprintln!("open logfile failed: {err}");
                    return Ok(());
                }
            }
            if self.current_size > self.max_size {
                if let Err(err) = self.rotate() {
                    eprintln!("rotate logfile failed: {err}");
                    return Ok(());
                }
            }
            if let Some(file) = &mut self.file {
                file.write_all(buf)?;
                file.flush()?;
                self.current_size += buf.len() as u64;
            }
        }
        Ok(())
    }

    fn write_line(&mut self, line: &[u8]) -> io::Result<()> {
        if self.console {
            let mut stdout = io::stdout().lock();
            stdout.write_all(line)?;
            stdout.write_all(b"\n")?;
            stdout.flush()?;
        }
        if self.prefix.is_some() {
            if self.file.is_none() {
                if let Err(err) = self.open_primary() {
                    eprintln!("open logfile failed: {err}");
                    return Ok(());
                }
            }
            if self.current_size > self.max_size {
                if let Err(err) = self.rotate() {
                    eprintln!("rotate logfile failed: {err}");
                    return Ok(());
                }
            }
            if let Some(file) = &mut self.file {
                file.write_all(line)?;
                file.write_all(b"\n")?;
                file.flush()?;
                self.current_size += line.len() as u64 + 1;
            }
        }
        Ok(())
    }
}

pub struct SinkWriter(RotatingLogSink);

impl Write for SinkWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut guard = match self.0.inner.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.write_bytes(buf)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for RotatingLogSink {
    type Writer = SinkWriter;

    fn make_writer(&'a self) -> Self::Writer {
        SinkWriter(self.clone())
    }
}

#[derive(Clone)]
pub struct ProtocolLogger {
    sink: RotatingLogSink,
    log_protocol: bool,
    log_debug: bool,
    tx_prefix: &'static str,
    rx_prefix: &'static str,
    debug_prefix: &'static str,
    suffix: &'static str,
}

impl ProtocolLogger {
    pub fn new(sink: RotatingLogSink, cfg: &LogConfig) -> Self {
        let (tx_prefix, rx_prefix, debug_prefix, suffix) = if cfg.use_colors {
            ("\x1b[33m", "\x1b[32m", "\x1b[35m", "\x1b[39m")
        } else {
            ("S-TX: ", "S-RX: ", "", "")
        };
        Self {
            sink,
            log_protocol: cfg.protocol,
            log_debug: cfg.debug,
            tx_prefix,
            rx_prefix,
            debug_prefix,
            suffix,
        }
    }

    pub fn log_rx(&self, line: &str) {
        if self.log_protocol {
            self.sink
                .write_raw_line(&format!("{}{}{}", self.rx_prefix, line, self.suffix));
        }
    }

    pub fn log_tx(&self, line: &str) {
        if self.log_protocol {
            let clean = line.replace('\r', "");
            let clean = clean.strip_suffix('\n').unwrap_or(&clean);
            self.sink
                .write_raw_line(&format!("{}{}{}", self.tx_prefix, clean, self.suffix));
        }
    }

    pub fn log_debug_line(&self, line: &str) {
        if self.log_debug {
            self.sink
                .write_raw_line(&format!("{}{}{}", self.debug_prefix, line, self.suffix));
        }
    }
}

fn parse_level(level: &str) -> Option<Level> {
    match level.chars().next().map(|c| c.to_ascii_uppercase()) {
        Some('T') => Some(Level::TRACE),
        Some('D') => Some(Level::DEBUG),
        Some('I') => Some(Level::INFO),
        Some('W') => Some(Level::WARN),
        Some('E') | Some('F') => Some(Level::ERROR),
        Some('N') => None,
        _ => Some(Level::INFO),
    }
}

/// Initialize global tracing subscriber and return the raw protocol logger.
pub fn init_logging(cfg: &LogConfig) -> ProtocolLogger {
    let sink = RotatingLogSink::new(cfg.file.clone(), cfg.console);
    let proto_logger = ProtocolLogger::new(sink.clone(), cfg);

    let level_directive = match parse_level(&cfg.level) {
        Some(Level::TRACE) => "trace",
        Some(Level::DEBUG) => "debug",
        Some(Level::INFO) => "info",
        Some(Level::WARN) => "warn",
        Some(Level::ERROR) => "error",
        None => "off",
    };

    // Keep noisy dependency crates at warn unless trace/debug is explicitly requested.
    let filter_str = format!("{level_directive},rumqttc=warn,rustls=warn");
    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(filter_str));

    let _ = tracing_subscriber::fmt()
        .with_env_filter(env_filter)
        .with_ansi(cfg.use_colors && cfg.file.is_none())
        .with_target(false)
        .with_writer(sink)
        .try_init();

    proto_logger
}
