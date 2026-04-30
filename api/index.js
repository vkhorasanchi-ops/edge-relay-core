import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";

export const config = {
  api: { bodyParser: false },
  supportsResponseStreaming: true,
  maxDuration: 30,
};

const API_BASE = (process.env.API_BACKEND || "").replace(/\/$/, "");

const BLOCKED_HEADERS = new Set([
  "host",
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailer",
  "transfer-encoding",
  "upgrade",
  "forwarded",
  "x-forwarded-host",
  "x-forwarded-proto",
  "x-forwarded-port",
]);

export default async function handler(req, res) {
  if (!API_BASE) {
    res.statusCode = 500;
    return res.end("Server configuration error");
  }

  try {
    const endpoint = API_BASE + req.url;

    const outgoingHeaders = {};
    let ip = null;

    for (const key of Object.keys(req.headers)) {
      const k = key.toLowerCase();
      const v = req.headers[key];

      if (BLOCKED_HEADERS.has(k)) continue;
      if (k.startsWith("x-vercel-")) continue;

      if (k === "x-real-ip") { ip = v; continue; }
      if (k === "x-forwarded-for") { if (!ip) ip = v; continue; }

      outgoingHeaders[k] = Array.isArray(v) ? v.join(", ") : v;
    }

    if (ip) outgoingHeaders["x-forwarded-for"] = ip;

    const method = req.method;
    const hasPayload = method !== "GET" && method !== "HEAD";

    const options = {
      method,
      headers: outgoingHeaders,
      redirect: "manual",
    };

    if (hasPayload) {
      options.body = Readable.toWeb(req);
      options.duplex = "half";
    }

    const response = await fetch(endpoint, options);

    res.statusCode = response.status;

    for (const [k, v] of response.headers) {
      if (k.toLowerCase() === "transfer-encoding") continue;
      try { res.setHeader(k, v); } catch {}
    }

    if (response.body) {
      await pipeline(Readable.fromWeb(response.body), res);
    } else {
      res.end();
    }

  } catch (e) {
    console.error("request error:", e);

    if (!res.headersSent) {
      res.statusCode = 502;
      res.end("Upstream service unavailable");
    }
  }
}