use std::{
    fs::{File, OpenOptions},
    io::Write,
    path::Path,
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};

pub struct LogSink {
    pub(crate) stats: Option<crate::telemetry::SharedStats>,
    parent: Option<std::sync::Arc<Self>>,
    file: Option<Mutex<File>>,
    echo: bool,
}

impl LogSink {
    pub fn new(path: Option<&Path>) -> std::io::Result<Self> {
        let file = match path {
            Some(path) => {
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                Some(Mutex::new(
                    OpenOptions::new().create(true).append(true).open(path)?,
                ))
            }
            None => None,
        };
        Ok(Self {
            file,
            echo: true,
            stats: None,
            parent: None,
        })
    }

    /// Like `new`, but records go only to the file, not to stderr.
    pub fn file_only(path: &Path) -> std::io::Result<Self> {
        let mut sink = Self::new(Some(path))?;
        sink.echo = false;
        Ok(sink)
    }

    pub(crate) fn scoped(
        self: &std::sync::Arc<Self>,
        stats: crate::telemetry::SharedStats,
    ) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            file: None,
            echo: false,
            parent: Some(self.clone()),
            stats: Some(stats),
        })
    }
    pub fn info(&self, event: &str, detail: &str) {
        self.write("INFO", event, detail);
    }

    pub fn warn(&self, event: &str, detail: &str) {
        self.write("WARN", event, detail);
    }

    pub fn error(&self, event: &str, detail: &str) {
        self.write("ERROR", event, detail);
    }

    fn write(&self, level: &str, event: &str, detail: &str) {
        if let Some(parent) = &self.parent {
            if let Some(stats) = &self.stats
                && let Ok(mut stats) = stats.lock()
            {
                stats.record(event, detail);
            }
            return parent.write(level, event, detail);
        }
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|v| v.as_secs_f64())
            .unwrap_or_default();
        let record = serde_json::json!({
            "ts": ts,
            "level": level,
            "event": event,
            "detail": detail,
        });
        let line = record.to_string();
        if self.echo {
            eprintln!("{line}");
        }
        if let Some(file) = &self.file
            && let Ok(mut file) = file.lock()
        {
            let _ = writeln!(file, "{line}");
        }
    }
}
