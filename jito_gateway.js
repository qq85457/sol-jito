const axios = require("axios");
const { Agent: HttpAgent } = require("node:http");
const { Agent: HttpsAgent } = require("node:https");
const { randomInt } = require("node:crypto");
const { HttpProxyAgent } = require("http-proxy-agent");
const { HttpsProxyAgent } = require("https-proxy-agent");
const { PublicKey, Transaction, VersionedTransaction } = require("@solana/web3.js");

const MAINNET_BLOCK_ENGINE = "tokyo.mainnet.block-engine.jito.wtf";

const STATIC_TIP_ACCOUNTS = [
  "HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe",
  "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5",
  "3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT",
  "Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY",
  "ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1zt6iGPaS49",
  "DfXygSm4jCyNCybVYYK6DwvWqjKee8pbDmJGcLWNDXjh",
  "ADuUkR4vqLUMWXxW9gh6D6L8pMSawimctcNZ5pGwDcEt",
  "DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL",
];

const MAX_IDLE_CONNECTIONS = 12;
const REQUEST_TIMEOUT_MS = 1000;
const CONNECT_TIMEOUT_MS = 1000;

let globalTransport;

class BlockEngineGateway {
  constructor(endpoint, transport) {
    this.host = normalizeHost(endpoint);
    this.transport = transport;
  }

  static fromDefault() {
    return BlockEngineGateway.open(MAINNET_BLOCK_ENGINE);
  }

  static open(endpoint) {
    return BlockEngineGateway.withTransport(endpoint, sharedTransport());
  }

  static withTransport(endpoint, transport) {
    return new BlockEngineGateway(endpoint, transport);
  }

  endpoint() {
    return this.host;
  }

  publishBundle(transactions, timeoutMs) {
    return this.publishBase64Bundle(transactions.map(encodeVersionedWireTx), timeoutMs);
  }

  publishBundleWithUuid(transactions, timeoutMs, apiToken) {
    return this.publishBase64BundleWithUuid(
      transactions.map(encodeVersionedWireTx),
      timeoutMs,
      apiToken,
    );
  }

  publishLegacyBundle(transactions, timeoutMs) {
    return this.publishBase64Bundle(transactions.map(encodeLegacyWireTx), timeoutMs);
  }

  publishBase64Bundle(encodedTransactions, timeoutMs) {
    return this.publishBase64BundleWithUuid(encodedTransactions, timeoutMs);
  }

  async publishBase64BundleWithUuid(encodedTransactions, timeoutMs, apiToken) {
    if (!Array.isArray(encodedTransactions) || encodedTransactions.length === 0) {
      throw new Error("cannot send empty Jito bundle");
    }
    return this.#rpc("/api/v1/bundles", "sendBundle", [
      encodedTransactions,
      { encoding: "base64" },
    ], timeoutMs, apiToken);
  }

  publishTransaction(transaction, timeoutMs) {
    return this.publishBase64Transaction(encodeVersionedWireTx(transaction), timeoutMs);
  }

  publishTransactionWithUuid(transaction, timeoutMs, apiToken) {
    return this.publishBase64TransactionWithUuid(
      encodeVersionedWireTx(transaction),
      timeoutMs,
      apiToken,
    );
  }

  publishBase64Transaction(encodedTransaction, timeoutMs) {
    return this.publishBase64TransactionWithUuid(encodedTransaction, timeoutMs);
  }

  async publishBase64TransactionWithUuid(encodedTransaction, timeoutMs, apiToken) {
    if (typeof encodedTransaction !== "string" || encodedTransaction.trim() === "") {
      throw new Error("cannot send empty Jito transaction");
    }
    const response = await this.transport.post(
      `https://${this.host}:443/api/v1/transactions?bundleOnly=true`,
      {
        jsonrpc: "2.0",
        id: 1,
        method: "sendTransaction",
        params: [encodedTransaction, { encoding: "base64" }],
      },
      { timeout: timeoutMs, headers: buildHeaders(apiToken) },
    );
    if (response.status < 200 || response.status >= 300) {
      throw new Error(`Jito request returned error status: ${response.status}`);
    }
    return {
      signature: unwrap(response.data, "sendTransaction"),
      bundleId: Array.isArray(response.headers["x-bundle-id"])
        ? response.headers["x-bundle-id"][0]
        : response.headers["x-bundle-id"],
    };
  }

  async fetchInflightBundleStatuses(bundleIds, timeoutMs) {
    assertBundleIds(bundleIds, "getInflightBundleStatuses");
    const result = await this.#rpc(
      "/api/v1/getInflightBundleStatuses",
      "getInflightBundleStatuses",
      [bundleIds],
      timeoutMs,
    );
    return result ? [result.context, result.value || []] : [undefined, []];
  }

  async fetchBundleStatuses(bundleIds, timeoutMs) {
    assertBundleIds(bundleIds, "getBundleStatuses");
    const result = await this.#rpc(
      "/api/v1/getBundleStatuses",
      "getBundleStatuses",
      [bundleIds],
      timeoutMs,
    );
    if (!result) {
      return [undefined, []];
    }
    return [
      result.context,
      result.value.map((item) => ({
        bundle_id: item.bundle_id,
        transactions: item.transactions || [],
        slot: item.slot,
        confirmation_status: item.confirmation_status ?? item.confirmationStatus ?? "",
        err: item.err,
      })),
    ];
  }

  async #rpc(path, method, params, timeoutMs, apiToken) {
    const response = await this.transport.post(
      `https://${this.host}:443${path}`,
      { jsonrpc: "2.0", id: 1, method, params },
      { timeout: timeoutMs, headers: buildHeaders(apiToken) },
    );
    if (response.status < 200 || response.status >= 300) {
      throw new Error(`Jito request returned error status: ${response.status}`);
    }
    return unwrap(response.data, method);
  }
}

class RouteBinding {
  constructor(proxy, endpoint, transport) {
    this.proxy = proxy;
    this.endpoint = endpoint;
    this.transport = transport;
  }

  publishBase64Bundle(encodedTransactions, timeoutMs) {
    return BlockEngineGateway.withTransport(this.endpoint, this.transport).publishBase64Bundle(
      encodedTransactions,
      timeoutMs,
    );
  }
}

class RoutePool {
  constructor(proxies, endpoints) {
    const hosts = endpoints.map((item) => item.trim()).filter(Boolean);
    if (hosts.length === 0) {
      throw new Error("at least one Jito endpoint is required");
    }
    this.routesList = [];
    this.cursor = 0;
    for (const proxy of proxies.length === 0 ? ["localhost"] : proxies) {
      for (const endpoint of hosts) {
        this.routesList.push(new RouteBinding(
          proxy,
          endpoint,
          proxy === "localhost" ? sharedTransport() : buildTransport(proxy),
        ));
      }
    }
  }

  nextRoute() {
    const route = this.routesList[this.cursor % this.routesList.length];
    this.cursor += 1;
    return route;
  }

  routes() {
    return this.routesList;
  }
}

function pickRandomTipAccount() {
  return new PublicKey(STATIC_TIP_ACCOUNTS[randomInt(0, STATIC_TIP_ACCOUNTS.length)]);
}

function encodeVersionedWireTx(transaction) {
  if (!(transaction instanceof VersionedTransaction)) {
    throw new TypeError("expected VersionedTransaction");
  }
  return Buffer.from(transaction.serialize()).toString("base64");
}

function encodeLegacyWireTx(transaction) {
  if (!(transaction instanceof Transaction)) {
    throw new TypeError("expected Transaction");
  }
  return Buffer.from(transaction.serialize({
    requireAllSignatures: false,
    verifySignatures: false,
  })).toString("base64");
}

function sharedTransport() {
  if (!globalTransport) {
    globalTransport = buildTransport();
  }
  return globalTransport;
}

function buildTransport(proxy) {
  return axios.create({
    timeout: REQUEST_TIMEOUT_MS,
    validateStatus: () => true,
    proxy: false,
    httpAgent: proxy
      ? new HttpProxyAgent(proxy)
      : new HttpAgent({ keepAlive: true, maxFreeSockets: MAX_IDLE_CONNECTIONS }),
    httpsAgent: proxy
      ? new HttpsProxyAgent(proxy)
      : new HttpsAgent({
          keepAlive: true,
          maxFreeSockets: MAX_IDLE_CONNECTIONS,
          timeout: CONNECT_TIMEOUT_MS,
          rejectUnauthorized: false,
        }),
  });
}

function normalizeHost(endpoint) {
  const clean = endpoint.trim();
  if (!clean) {
    throw new Error("jito endpoint must not be empty");
  }
  return clean;
}

function assertBundleIds(bundleIds, methodName) {
  if (bundleIds.length === 0) {
    throw new Error("bundle_ids cannot be empty");
  }
  if (bundleIds.length > 5) {
    throw new Error(`Jito ${methodName} supports up to 5 bundle_ids`);
  }
}

function buildHeaders(apiToken) {
  const headers = { "content-type": "application/json" };
  if (apiToken !== undefined) {
    if (!apiToken) {
      throw new Error("invalid jito apiToken header value");
    }
    headers["x-jito-auth"] = apiToken;
  }
  return headers;
}

function unwrap(payload, method) {
  if (payload.result !== undefined) {
    return payload.result;
  }
  if (payload.error !== undefined) {
    throw new Error(`Jito RPC error for ${method}: ${JSON.stringify(payload.error)}`);
  }
  throw new Error(`Jito RPC response missing both result and error for ${method}`);
}

module.exports = {
  MAINNET_BLOCK_ENGINE,
  STATIC_TIP_ACCOUNTS,
  BlockEngineGateway,
  RouteBinding,
  RoutePool,
  pickRandomTipAccount,
  encodeVersionedWireTx,
  encodeLegacyWireTx,
};
