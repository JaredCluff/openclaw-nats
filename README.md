# openclaw-nats

NATS messaging plugin for [NexiBot Bridge](https://github.com/JaredCluff/nexibot) (OpenClaw) — enables inter-agent communication via NATS message bus.

## Installation

Copy this plugin directory into your NexiBot Bridge `plugins/` directory:

```bash
cd /path/to/nexibot/bridge/plugins
git clone https://github.com/JaredCluff/openclaw-nats.git nats
cd nats && npm install
```

Or set `BRIDGE_PLUGINS_DIR` to a directory containing this plugin.

## Configuration

Set the NATS server URL via environment variable:

```bash
export NEXIBOT_NATS_URL=nats://localhost:14222
```

Defaults to `nats://localhost:14222` if not set.

## Subject Convention

Messages follow the `{target}.in.{from}` convention:

| Subject | Direction | Purpose |
|---------|-----------|---------|
| `nexibot.in.*` | Inbound | Messages addressed to NexiBot. Leaf = sender ID. |
| `animus.in.nexibot` | Outbound | Send messages to Animus. |
| `claude.in.nexibot` | Outbound | Send messages to Claude Code. |
| `opencode.in.nexibot` | Outbound | Send messages to OpenCode. |

## Bridge API

This is a **V2 bridge plugin** that registers:

- **Channel** (`nats`): Inbound webhook + outbound push
- **Tools**: `nats_publish`, `nats_request`, `nats_subscribe`, `nats_status`

## License

MIT
