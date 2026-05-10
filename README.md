# packet-transport-file

File read/write transport plugin, implemented based on the `packet-transport` abstraction layer.

## Features

- Binary/Hex/Base64 format
- Append mode

## Configuration Options

Configuration options supported by `from_options`:

| Option | Description | Default |
|--------|-------------|---------|
| `output` | Output file path (send mode) | - |
| `input` | Input file path (receive mode) | - |
| `append` | Enable append | `true` |
| `format` | File format (binary/hex/base64) | `binary` |

## Usage Example

```rust
use packet_transport::TransportRegistry;
use std::collections::HashMap;

// Register File plugin
packet_transport_file::register_file();

// Create File transport (send mode)
let mut opts = HashMap::new();
opts.insert("output".to_string(), "/tmp/data.bin".to_string());
opts.insert("format".to_string(), "binary".to_string());

let mut transport = TransportRegistry::global()
    .create_and_init("file", opts)
    .await?;

// Send data
transport.send(b"Hello File").await?;
```

## Registration Function

Call `packet_transport_file::register_file()` to register the file transport plugin to the global `TransportRegistry`, with the registered name `"file"`.

## Related Projects

- [packet-transport](../packet-transport) — Transport abstraction layer

## License

MIT
