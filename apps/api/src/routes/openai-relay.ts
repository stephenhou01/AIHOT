// Narrow authenticated OpenAI chat relay for hosts that cannot reach api.openai.com.
// Callers send CRON_SECRET as Bearer; this route swaps in the deployment's OpenAI key and
// forwards only POST /chat/completions. Pipeline valves stay untouched.
import type { FastifyInstance, FastifyReply, FastifyRequest } from "fastify";
import { credential } from "@aihot/backend/config";
import { cronAuthorized } from "./pipeline.ts";

const OPENAI_CHAT = "https://api.openai.com/v1/chat/completions";
const FORWARD_TIMEOUT_MS = 120_000;

const refuse = (reply: FastifyReply) =>
  reply.code(401).header("Cache-Control", "no-store").type("text/plain; charset=utf-8").send("Unauthorized");

export function registerOpenaiRelay(app: FastifyInstance) {
  app.post("/api/openai-relay/v1/chat/completions", async (req: FastifyRequest, reply: FastifyReply) => {
    reply.header("Cache-Control", "no-store");
    if (!cronAuthorized(req)) return refuse(reply);

    const openaiKey = credential("models", "LLM_API_KEY");
    if (!openaiKey || openaiKey.length < 16) {
      req.log.error("openai relay: LLM_API_KEY missing on this deployment");
      return reply.code(503).type("application/json; charset=utf-8").send({
        error: { message: "OpenAI key is not configured on this deployment", type: "server_error" },
      });
    }

    const body = req.body;
    if (body === undefined || body === null || typeof body !== "object" || Array.isArray(body)) {
      return reply.code(400).type("application/json; charset=utf-8").send({
        error: { message: "Request body must be a JSON object", type: "invalid_request_error" },
      });
    }

    let upstream: Response;
    try {
      upstream = await fetch(OPENAI_CHAT, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${openaiKey}`,
        },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(FORWARD_TIMEOUT_MS),
      });
    } catch (error) {
      req.log.error({ err: error }, "openai relay: upstream fetch failed");
      return reply.code(502).type("application/json; charset=utf-8").send({
        error: { message: "Upstream OpenAI request failed", type: "server_error" },
      });
    }

    const text = await upstream.text();
    const requestId = upstream.headers.get("x-request-id");
    if (requestId) reply.header("x-request-id", requestId);
    // Parse JSON when possible so Fastify does not double-encode a string body.
    try {
      return reply.code(upstream.status).type("application/json; charset=utf-8").send(JSON.parse(text));
    } catch {
      return reply
        .code(upstream.status)
        .type(upstream.headers.get("content-type") ?? "text/plain; charset=utf-8")
        .send(text);
    }
  });
}
