const VALID_YEARS = new Set(["2nd Year", "3rd Year", "4th Year", "5th Year"]);
const STORAGE_KEY = "mulssa_2019_torch_list_v1";

if (!globalThis.__MULSSA_TORCH_STORE__) {
  globalThis.__MULSSA_TORCH_STORE__ = [];
}

function getRedisUrl() {
  const url =
    process.env.REDIS_URL ||
    process.env.STORAGE_URL ||
    process.env.KV_URL ||
    "";
  return String(url).trim();
}

function getRestConfig() {
  const url =
    process.env.UPSTASH_REDIS_REST_URL ||
    process.env.KV_REST_API_URL ||
    "";
  const token =
    process.env.UPSTASH_REDIS_REST_TOKEN ||
    process.env.KV_REST_API_TOKEN ||
    "";
  return {
    url: String(url).trim(),
    token: String(token).trim(),
    enabled: Boolean(url && token)
  };
}

async function restCommand(commandArray) {
  const cfg = getRestConfig();
  const res = await fetch(cfg.url, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${cfg.token}`,
      "Content-Type": "application/json"
    },
    body: JSON.stringify(commandArray)
  });

  if (!res.ok) {
    const errText = await res.text();
    throw new Error(`Redis REST error (${res.status}): ${errText}`);
  }

  const data = await res.json();
  return data.result;
}

async function tcpRedisCommand(redisUrl, args) {
  const parsed = new URL(redisUrl);
  const isTls = parsed.protocol === "rediss:";
  const host = parsed.hostname;
  const port = Number(parsed.port || (isTls ? 6380 : 6379));
  const username = parsed.username ? decodeURIComponent(parsed.username) : "";
  const password = parsed.password ? decodeURIComponent(parsed.password) : "";

  const netMod = isTls ? await import("node:tls") : await import("node:net");

  function encodeResp(parts) {
    let out = `*${parts.length}\r\n`;
    for (const p of parts) {
      const s = String(p);
      out += `$${Buffer.byteLength(s, "utf8")}\r\n${s}\r\n`;
    }
    return out;
  }

  return new Promise((resolve, reject) => {
    const socket = netMod.connect(
      isTls ? { host, port, servername: host } : { host, port }
    );

    let buffer = Buffer.alloc(0);
    let stage = password ? "AUTH" : "CMD";
    let settled = false;

    function finish(err, value) {
      if (settled) return;
      settled = true;
      try {
        socket.destroy();
      } catch (_) {}
      if (err) reject(err);
      else resolve(value);
    }

    socket.setTimeout(6000);
    socket.on("timeout", () => finish(new Error("Redis connection timed out.")));
    socket.on("error", (err) => finish(err));

    function parseRespLine(buf) {
      const idx = buf.indexOf("\r\n");
      if (idx === -1) return null;
      return { line: buf.slice(0, idx).toString("utf8"), rest: buf.slice(idx + 2) };
    }

    function parseRespValue(buf) {
      if (buf.length === 0) return null;
      const prefix = String.fromCharCode(buf[0]);

      if (prefix === "+" || prefix === "-" || prefix === ":") {
        const lineRes = parseRespLine(buf.slice(1));
        if (!lineRes) return null;
        if (prefix === "-") {
          return { error: new Error(lineRes.line), rest: lineRes.rest };
        }
        if (prefix === ":") {
          return { value: Number(lineRes.line), rest: lineRes.rest };
        }
        return { value: lineRes.line, rest: lineRes.rest };
      }

      if (prefix === "$") {
        const lenLine = parseRespLine(buf.slice(1));
        if (!lenLine) return null;
        const len = Number(lenLine.line);
        if (len < 0) {
          return { value: null, rest: lenLine.rest };
        }
        if (lenLine.rest.length < len + 2) return null;
        const str = lenLine.rest.slice(0, len).toString("utf8");
        return { value: str, rest: lenLine.rest.slice(len + 2) };
      }

      return null;
    }

    socket.on("connect", () => {
      if (stage === "AUTH") {
        const authCmd = username
          ? encodeResp(["AUTH", username, password])
          : encodeResp(["AUTH", password]);
        socket.write(authCmd);
      } else {
        socket.write(encodeResp(args));
      }
    });

    socket.on("data", (chunk) => {
      buffer = Buffer.concat([buffer, chunk]);
      const parsedVal = parseRespValue(buffer);
      if (!parsedVal) return;

      if (parsedVal.error) {
        finish(parsedVal.error);
        return;
      }

      if (stage === "AUTH") {
        stage = "CMD";
        buffer = parsedVal.rest;
        socket.write(encodeResp(args));
        return;
      }

      finish(null, parsedVal.value);
    });
  });
}

async function runRedisCommand(args) {
  const redisUrl = getRedisUrl();
  if (redisUrl) {
    return tcpRedisCommand(redisUrl, args);
  }
  const restCfg = getRestConfig();
  if (restCfg.enabled) {
    return restCommand(args);
  }
  throw new Error("No Redis connection configured.");
}

function hasAnyRedisConfigured() {
  return Boolean(getRedisUrl() || getRestConfig().enabled);
}

async function readSharedTorches() {
  if (hasAnyRedisConfigured()) {
    const raw = await runRedisCommand(["GET", STORAGE_KEY]);
    if (!raw) return [];
    try {
      const parsed = typeof raw === "string" ? JSON.parse(raw) : raw;
      return Array.isArray(parsed) ? parsed : [];
    } catch (_) {
      return [];
    }
  }
  return globalThis.__MULSSA_TORCH_STORE__;
}

async function writeSharedTorches(list) {
  if (hasAnyRedisConfigured()) {
    await runRedisCommand(["SET", STORAGE_KEY, JSON.stringify(list)]);
    return;
  }
  globalThis.__MULSSA_TORCH_STORE__ = list;
}

function sanitizeCode(rawCode) {
  const clean = String(rawCode || "")
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9]/g, "");
  return clean.length >= 4 ? clean.slice(0, 4) : "";
}

export default async function handler(req, res) {
  res.setHeader("Cache-Control", "no-store");
  const persistent = hasAnyRedisConfigured();

  if (req.method === "GET") {
    try {
      const torches = await readSharedTorches();
      return res.status(200).json({
        ok: true,
        persistent,
        torches
      });
    } catch (err) {
      return res.status(500).json({
        ok: false,
        error: "Failed to load shared torches.",
        details: err.message
      });
    }
  }

  if (req.method === "POST") {
    try {
      let body = req.body;
      if (typeof body === "string") {
        body = JSON.parse(body || "{}");
      }
      body = body || {};

      const year = String(body.year || "").trim();
      const code = sanitizeCode(body.code);

      if (!VALID_YEARS.has(year)) {
        return res.status(400).json({
          ok: false,
          error: "Invalid academic year."
        });
      }

      if (!code) {
        return res.status(400).json({
          ok: false,
          error: "Invalid supporter code."
        });
      }

      const currentList = await readSharedTorches();
      const exists = currentList.some(
        (item) => String(item.code || "").toLowerCase() === code
      );

      if (exists) {
        return res.status(409).json({
          ok: false,
          code: "ALREADY_LIT",
          error: "Torch already lit for this identifier.",
          torches: currentList
        });
      }

      const newEntry = {
        id: `student-${code}`,
        code,
        year,
        litAt: new Date().toISOString()
      };

      const updatedList = [newEntry, ...currentList].slice(0, 200);
      await writeSharedTorches(updatedList);

      return res.status(201).json({
        ok: true,
        persistent,
        entry: newEntry,
        torches: updatedList
      });
    } catch (err) {
      return res.status(500).json({
        ok: false,
        error: "Failed to save torch.",
        details: err.message
      });
    }
  }

  res.setHeader("Allow", "GET, POST");
  return res.status(405).json({ ok: false, error: "Method not allowed" });
}
