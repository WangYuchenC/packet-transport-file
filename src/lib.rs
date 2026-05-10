use async_trait::async_trait;
use packet_core::Result as CoreResult;
use packet_transport::{ReceiveAction, Result, Transport, TransportConfig, TransportError};
use std::collections::HashMap;
use std::path::PathBuf;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FileFormat {
    #[default]
    Binary,
    Hex,
    Json,
    Base64,
}

#[derive(Debug, Clone)]
pub struct FileTransportConfig {
    pub output_path: Option<String>,
    pub input_path: Option<String>,
    pub append: bool,
    pub format: FileFormat,
}

impl Default for FileTransportConfig {
    fn default() -> Self {
        Self {
            output_path: None,
            input_path: None,
            append: true,
            format: FileFormat::Binary,
        }
    }
}

impl TransportConfig for FileTransportConfig {
    fn from_options(opts: &HashMap<String, String>) -> Result<Self> {
        let mut config = Self::default();
        if let Some(v) = opts.get("output") {
            config.output_path = Some(v.clone());
        }
        if let Some(v) = opts.get("input") {
            config.input_path = Some(v.clone());
        }
        if let Some(v) = opts.get("append") {
            config.append = v == "true";
        }
        if let Some(v) = opts.get("format") {
            config.format = match v.as_str() {
                "hex" => FileFormat::Hex,
                "json" => FileFormat::Json,
                "base64" => FileFormat::Base64,
                _ => FileFormat::Binary,
            };
        }
        Ok(config)
    }

    fn config_fields() -> Vec<packet_transport::ConfigField> {
        vec![
            packet_transport::ConfigField {
                name: "output",
                description: "Output file path for send",
                required: false,
            },
            packet_transport::ConfigField {
                name: "input",
                description: "Input file path for receive",
                required: false,
            },
            packet_transport::ConfigField {
                name: "append",
                description: "Append to output file (true/false)",
                required: false,
            },
            packet_transport::ConfigField {
                name: "format",
                description: "File format: binary, hex, json, base64",
                required: false,
            },
        ]
    }

    fn to_options(&self) -> HashMap<String, String> {
        let mut opts = HashMap::new();
        if let Some(ref v) = self.output_path {
            opts.insert("output".into(), v.clone());
        }
        if let Some(ref v) = self.input_path {
            opts.insert("input".into(), v.clone());
        }
        opts.insert("append".into(), self.append.to_string());
        opts.insert("format".into(), format!("{:?}", self.format).to_lowercase());
        opts
    }
}

#[derive(Debug)]
pub struct FileTransport {
    output_path: Option<PathBuf>,
    input_path: Option<PathBuf>,
    format: FileFormat,
    append: bool,
}

impl FileTransport {
    pub fn new() -> Self {
        Self {
            output_path: None,
            input_path: None,
            format: FileFormat::Binary,
            append: true,
        }
    }
}

#[async_trait]
impl Transport for FileTransport {
    type Config = FileTransportConfig;

    async fn initialize(&mut self, config: &Self::Config) -> Result<()> {
        self.format = config.format;
        self.append = config.append;

        if let Some(ref path) = config.output_path {
            self.output_path = Some(PathBuf::from(path));
        }
        if let Some(ref path) = config.input_path {
            self.input_path = Some(PathBuf::from(path));
        }

        Ok(())
    }

    async fn send(&mut self, data: &[u8]) -> Result<()> {
        let path = self
            .output_path
            .as_ref()
            .ok_or_else(|| TransportError::MissingConfig {
                field: "output_path".to_string(),
            })?;

        let mut file = if self.append {
            tokio::fs::OpenOptions::new()
                .append(true)
                .create(true)
                .open(path)
                .await
                .map_err(TransportError::Io)?
        } else {
            File::create(path).await.map_err(TransportError::Io)?
        };

        file.write_all(data)
            .await
            .map_err(|e| TransportError::Send {
                message: e.to_string(),
            })?;

        Ok(())
    }

    async fn receive(
        &mut self,
        callback: Box<dyn FnMut(&[u8]) -> CoreResult<ReceiveAction> + Send>,
    ) -> Result<()> {
        let path = self
            .input_path
            .as_ref()
            .ok_or_else(|| TransportError::MissingConfig {
                field: "input_path".to_string(),
            })?;

        let mut file = File::open(path).await.map_err(TransportError::Io)?;

        let mut buf = Vec::new();
        file.read_to_end(&mut buf)
            .await
            .map_err(|e| TransportError::Receive {
                message: e.to_string(),
            })?;

        if !buf.is_empty() {
            type ErasedFn = dyn for<'a> FnMut(&'a [u8]) -> CoreResult<ReceiveAction> + Send;
            let erased: Box<ErasedFn> = unsafe { std::mem::transmute(callback) };
            let raw = Box::into_raw(erased);
            let cb = unsafe { &mut *raw };
            cb(&buf).map_err(|e| TransportError::Receive {
                message: e.to_string(),
            })?;
            unsafe {
                drop(Box::from_raw(raw));
            }
        }
        Ok(())
    }

    async fn shutdown(&mut self) -> Result<()> {
        Ok(())
    }
}

impl Default for FileTransport {
    fn default() -> Self {
        Self::new()
    }
}

pub fn register_file() {
    packet_transport::TransportRegistry::global().register::<FileTransport>("file");
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn test_file_transport_new() {
        let transport = FileTransport::new();
        assert!(transport.output_path.is_none());
        assert!(transport.input_path.is_none());
    }

    #[tokio::test]
    async fn test_file_transport_initialize_with_both_paths() {
        let mut transport = FileTransport::new();
        let config = FileTransportConfig {
            output_path: Some("/tmp/out.bin".into()),
            input_path: Some("/tmp/in.bin".into()),
            ..Default::default()
        };

        let result = transport.initialize(&config).await;
        assert!(result.is_ok());
        assert_eq!(transport.output_path, Some(PathBuf::from("/tmp/out.bin")));
        assert_eq!(transport.input_path, Some(PathBuf::from("/tmp/in.bin")));
    }

    #[tokio::test]
    async fn test_file_transport_initialize_with_output() {
        let mut transport = FileTransport::new();
        let config = FileTransportConfig {
            output_path: Some("/tmp/out.bin".into()),
            ..Default::default()
        };

        let result = transport.initialize(&config).await;
        assert!(result.is_ok());
        assert_eq!(transport.output_path, Some(PathBuf::from("/tmp/out.bin")));
        assert!(transport.input_path.is_none());
    }

    #[tokio::test]
    async fn test_file_transport_initialize_with_input() {
        let mut transport = FileTransport::new();
        let config = FileTransportConfig {
            input_path: Some("/tmp/in.bin".into()),
            ..Default::default()
        };

        let result = transport.initialize(&config).await;
        assert!(result.is_ok());
        assert_eq!(transport.input_path, Some(PathBuf::from("/tmp/in.bin")));
        assert!(transport.output_path.is_none());
    }

    #[tokio::test]
    async fn test_file_send_without_path() {
        let mut transport = FileTransport::new();
        let result = transport.send(b"test").await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_file_receive_without_path() {
        let mut transport = FileTransport::new();
        let result = transport
            .receive(Box::new(|_bytes| Ok(ReceiveAction::Continue)))
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_file_roundtrip() {
        let temp_dir = TempDir::new().unwrap();
        let file_path = temp_dir.path().join("test.bin");

        let mut sender = FileTransport::new();
        let send_config = FileTransportConfig {
            output_path: Some(file_path.to_str().unwrap().to_string()),
            ..Default::default()
        };
        sender.initialize(&send_config).await.unwrap();

        let test_data = b"Hello, File Transport!";
        sender.send(test_data).await.unwrap();

        let mut receiver = FileTransport::new();
        let recv_config = FileTransportConfig {
            input_path: Some(file_path.to_str().unwrap().to_string()),
            ..Default::default()
        };
        receiver.initialize(&recv_config).await.unwrap();

        let received_data = std::sync::Arc::new(std::sync::Mutex::new(None));
        let received_data_clone = received_data.clone();
        receiver
            .receive(Box::new(move |bytes| {
                *received_data_clone.lock().unwrap() = Some(bytes.to_vec());
                Ok(ReceiveAction::Continue)
            }))
            .await
            .unwrap();

        assert_eq!(
            received_data.lock().unwrap().clone(),
            Some(test_data.to_vec())
        );
    }

    #[tokio::test]
    async fn test_file_shutdown() {
        let mut transport = FileTransport::new();
        let result = transport.shutdown().await;
        assert!(result.is_ok());
    }
}
