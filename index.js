/**
 * NATS messaging plugin for NexiBot Bridge (OpenClaw).
 *
 * Bridges NATS message bus into the NexiBot Bridge plugin system,
 * enabling inter-agent communication with Animus, Claude Code,
 * OpenCode, and other NATS-connected agents.
 *
 * Subject convention: {target}.in.{from}
 *   e.g., animus.in.nexibot  → message from NexiBot to Animus
 *         nexibot.in.animus  → message from Animus to NexiBot
 */

import { connect, StringCodec } from 'nats';

const NATS_URL = process.env.NEXIBOT_NATS_URL || process.env.ANIMUS_NATS_URL || 'nats://localhost:14222';
const INBOUND_SUBJECT = 'nexibot.in.>';
const AGENT_ID = 'nexibot';

let nc = null;
const codec = StringCodec();

async function ensureConnection() {
  if (nc && !nc.isClosed()) return nc;
  nc = await connect({ servers: NATS_URL });
  console.log(`[Bridge:NATS] Connected to ${NATS_URL}`);
  return nc;
}

/**
 * Register the NATS plugin with the bridge SDK (V2 API).
 * @param {import('../../lib/plugin-sdk.js').PluginSDK} sdk
 */
export function register(sdk) {
  // --- Channel: inbound (webhook-style) + outbound (push to NATS) ---
  sdk.registerChannel({
    name: 'nats',

    // Inbound: receives messages from NATS and delivers to the bridge.
    // This endpoint can also be called by external systems to inject messages.
    inbound: async (req, res) => {
      try {
        const { subject, payload, sender } = req.body;
        if (!payload) {
          return res.status(400).json({ error: 'Missing payload' });
        }
        res.json({
          received: true,
          subject: subject || 'direct',
          sender: sender || 'unknown',
          payload,
        });
      } catch (err) {
        console.error('[Bridge:NATS] Inbound error:', err.message);
        res.status(500).json({ error: err.message });
      }
    },

    // Outbound: send a message from NexiBot to another agent via NATS.
    outbound: async (message) => {
      try {
        const conn = await ensureConnection();
        const subject = message.subject || `animus.in.${AGENT_ID}`;
        const payload = typeof message.content === 'string'
          ? message.content
          : JSON.stringify(message.content);

        conn.publish(subject, codec.encode(payload));
        await conn.flush();
        console.log(`[Bridge:NATS] Published to ${subject} (${payload.length} bytes)`);
        return { success: true, subject };
      } catch (err) {
        console.error('[Bridge:NATS] Outbound error:', err.message);
        return { success: false, error: err.message };
      }
    },
  });

  // --- Tool: nats_publish ---
  sdk.registerTool({
    name: 'nats_publish',
    description:
      'Publish a message to the NATS message bus. ' +
      'Subject convention: {target}.in.{from} — e.g., animus.in.nexibot to reach Animus, ' +
      'claude.in.nexibot to reach Claude Code, opencode.in.nexibot to reach OpenCode.',
    inputSchema: {
      type: 'object',
      properties: {
        subject: {
          type: 'string',
          description: 'NATS subject (e.g., animus.in.nexibot, claude.in.nexibot)',
        },
        payload: {
          type: 'string',
          description: 'Message content to publish',
        },
      },
      required: ['subject', 'payload'],
    },
    handler: async (input) => {
      const conn = await ensureConnection();
      conn.publish(input.subject, codec.encode(input.payload));
      await conn.flush();
      return { success: true, subject: input.subject };
    },
  });

  // --- Tool: nats_request ---
  sdk.registerTool({
    name: 'nats_request',
    description:
      'Send a request to NATS and wait for a reply (request/reply pattern). ' +
      'Use for synchronous communication with other agents.',
    inputSchema: {
      type: 'object',
      properties: {
        subject: {
          type: 'string',
          description: 'NATS subject to send request to',
        },
        payload: {
          type: 'string',
          description: 'Request payload',
        },
        timeout_ms: {
          type: 'number',
          description: 'Timeout in milliseconds (default: 5000)',
        },
      },
      required: ['subject', 'payload'],
    },
    handler: async (input) => {
      const conn = await ensureConnection();
      const timeout = input.timeout_ms || 5000;
      const msg = await conn.request(
        input.subject,
        codec.encode(input.payload),
        { timeout }
      );
      return { reply: codec.decode(msg.data) };
    },
  });

  // --- Tool: nats_subscribe ---
  sdk.registerTool({
    name: 'nats_subscribe',
    description:
      'Subscribe to a NATS subject and collect messages within a timeout window.',
    inputSchema: {
      type: 'object',
      properties: {
        subject: {
          type: 'string',
          description: 'NATS subject to subscribe to',
        },
        max_messages: {
          type: 'number',
          description: 'Max messages to collect (default: 5)',
        },
        timeout_ms: {
          type: 'number',
          description: 'Timeout in milliseconds (default: 10000)',
        },
      },
      required: ['subject'],
    },
    handler: async (input) => {
      const conn = await ensureConnection();
      const maxMsgs = input.max_messages || 5;
      const timeout = input.timeout_ms || 10000;
      const sub = conn.subscribe(input.subject, { max: maxMsgs });
      const messages = [];
      const deadline = Date.now() + timeout;

      for await (const msg of sub) {
        messages.push({
          subject: msg.subject,
          data: codec.decode(msg.data),
        });
        if (messages.length >= maxMsgs || Date.now() > deadline) {
          sub.unsubscribe();
          break;
        }
      }
      return { messages, count: messages.length };
    },
  });

  // --- Tool: nats_status ---
  sdk.registerTool({
    name: 'nats_status',
    description: 'Check the NATS connection status.',
    inputSchema: { type: 'object', properties: {} },
    handler: async () => {
      if (!nc || nc.isClosed()) {
        return { connected: false };
      }
      const info = nc.info;
      return {
        connected: true,
        host: info?.host,
        port: info?.port,
        agent: AGENT_ID,
      };
    },
  });

  // --- Background: subscribe to inbound NATS and forward to bridge ---
  (async () => {
    try {
      const conn = await ensureConnection();
      const sub = conn.subscribe(INBOUND_SUBJECT);
      console.log(`[Bridge:NATS] Subscribed to ${INBOUND_SUBJECT}`);

      for await (const msg of sub) {
        const text = codec.decode(msg.data);
        const sender = msg.subject.split('.').pop() || 'unknown';

        // Parse optional JSON wrapper
        let payload = text;
        try {
          const parsed = JSON.parse(text);
          if (parsed.payload) payload = parsed.payload;
        } catch {
          // Raw text
        }

        console.log(`[Bridge:NATS] Received from ${sender}: ${payload.substring(0, 200)}`);

        // Forward to the bridge's channel inbound endpoint
        // (plugins can also use hooks to intercept these)
        if (sdk.app) {
          // Emit as an Express event for any listeners
          sdk.app.emit('nats:message', {
            subject: msg.subject,
            sender,
            payload,
            timestamp: new Date().toISOString(),
          });
        }
      }
    } catch (err) {
      console.error(`[Bridge:NATS] Background subscriber failed: ${err.message}`);
    }
  })();
}

/**
 * Health check.
 */
export function health() {
  if (!nc || nc.isClosed()) {
    return { status: 'disconnected', provider: 'nats' };
  }
  return { status: 'ok', provider: 'nats', url: NATS_URL };
}
