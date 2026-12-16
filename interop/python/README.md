# parrot-protocol-py

Python Wire 1.0 protocol stack, S-expression (`+datum`) codec, mTLS transport, and Ray gateway adapter for [Parrot Actor Framework](https://github.com/parrot-forest/parrot).

## Installation

```sh
pip install parrot-protocol-py
```

Optional extras:

```sh
pip install "parrot-protocol-py[tls]"
pip install "parrot-protocol-py[ray]"
```

## Features

- Full Parrot Wire 1.0 framing (`HANDSHAKE`, `ASK`, `TELL`, `REPLY`, `HEARTBEAT`, `SYSTEM_EVENT`).
- Canonical R6RS/R7RS S-expression (`+datum`) codec alongside JSON and binary payloads.
- mTLS transport protection, durable inbox/delivery primitives, and Ray actor bridge.

## License

Licensed under [AGPL-3.0-only](LICENSE).
