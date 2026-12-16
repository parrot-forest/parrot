# parrot-protocol-lite

TypeScript / JavaScript Wire 1.0 lite client for [Parrot Actor Framework](https://github.com/parrot-forest/parrot) supporting Node.js ESM and bundled browser/edge runtimes.

## Installation

```sh
npm install parrot-protocol-lite
```

## Quick Start

```ts
import { ParrotLite } from "parrot-protocol-lite";

const client = await ParrotLite.connect({
  url: "tcp://127.0.0.1:19872",
  nodeId: "edge-client",
  codec: "bin",
});

try {
  const reply = await client.ask("/user/echo", "bin:ping", new TextEncoder().encode("hello"));
  console.log(new TextDecoder().decode(reply));
} finally {
  client.close();
}
```

## License

Licensed under [AGPL-3.0-only](LICENSE).
