const UpstoxClient = require("upstox-js-sdk");

let streamer = null;
let broadcastFn = null;
let pendingSubscriptions = new Set([
  "NSE_EQ|INE002A01018",
  "NSE_INDEX|Nifty 50",
  "NSE_INDEX|Nifty Bank",
  "MCX_FO|568829",
]);

function extractMarketData(feed) {
  if (!feed) return null;

  const marketFF = feed.fullFeed?.marketFF;
  const indexFF = feed.fullFeed?.indexFF;
  const firstLevel = feed.firstLevelWithGreeks;
  const ltpc = marketFF?.ltpc || indexFF?.ltpc || firstLevel?.ltpc || feed.ltpc;

  const ltp = ltpc?.ltp ?? null;
  const close = ltpc?.cp ?? null;
  const netChange =
    ltp !== null && close !== null ? Number((ltp - close).toFixed(2)) : null;

  const vtt = marketFF?.vtt || firstLevel?.vtt || null;

  const buyQuotes = [];
  const sellQuotes = [];

  const quotes = marketFF?.marketLevel?.bidAskQuote;
  if (Array.isArray(quotes)) {
    for (const q of quotes) {
      if (q.bidP && q.bidP > 0)
        buyQuotes.push({ price: q.bidP, quantity: q.bidQ || 0 });
      if (q.askP && q.askP > 0)
        sellQuotes.push({ price: q.askP, quantity: q.askQ || 0 });
    }
  } else if (firstLevel?.firstDepth) {
    const fd = firstLevel.firstDepth;
    if (fd.bidP && fd.bidP > 0)
      buyQuotes.push({ price: fd.bidP, quantity: fd.bidQ || 0 });
    if (fd.askP && fd.askP > 0)
      sellQuotes.push({ price: fd.askP, quantity: fd.askQ || 0 });
  }

  return {
    last_price: ltp,
    net_change: netChange,
    volume: vtt,
    depth: {
      buy: buyQuotes,
      sell: sellQuotes,
    },
  };
}

function startUpstoxStream(broadcast) {
  broadcastFn = broadcast;
  const accessToken = process.env.UPSTOX_ACCESS_TOKEN;

  if (!accessToken) {
    console.error("UPSTOX_ACCESS_TOKEN missing");
    return;
  }

  try {
    const defaultClient = UpstoxClient.ApiClient.instance;
    const OAUTH2 = defaultClient.authentications["OAUTH2"];
    OAUTH2.accessToken = accessToken;

    streamer = new UpstoxClient.MarketDataStreamerV3();
    streamer.autoReconnect(true, 5, 10);

    streamer.on("open", () => {
      console.log("Connected to Upstox WebSocket");
      if (pendingSubscriptions.size > 0) {
        subscribeInstruments(Array.from(pendingSubscriptions), "full");
      }
    });

    streamer.on("message", (data) => {
      try {
        let parsed;
        if (typeof data === "string") {
          parsed = JSON.parse(data);
        } else if (Buffer.isBuffer(data)) {
          parsed = JSON.parse(data.toString("utf8"));
        } else if (data && typeof data === "object") {
          parsed = data;
        }

        if (parsed && parsed.feeds) {
          Object.entries(parsed.feeds).forEach(([key, feed]) => {
            const formatted = extractMarketData(feed);
            if (formatted && typeof broadcastFn === "function") {
              broadcastFn({
                type: "market_update",
                instrument_key: key,
                data: formatted,
              });
            }
          });
        }
      } catch (error) {
        console.error("Market data parsing error:", error);
      }
    });

    streamer.on("error", (error) => {
      console.error("Upstox WebSocket error:", error);
    });

    streamer.on("close", () => {
      console.log("Upstox WebSocket closed");
    });

    streamer.connect();
  } catch (err) {
    console.error("Failed to start Upstox Stream:", err);
  }
}

function subscribeInstruments(instrumentKeys, mode = "full") {
  if (!Array.isArray(instrumentKeys) || instrumentKeys.length === 0) {
    return;
  }

  if (!streamer) {
    console.warn("Upstox streamer is not connected yet");

    instrumentKeys.forEach((key) => {
      pendingSubscriptions.add(key);
    });

    return;
  }

  try {
    const uniqueKeys = [
      ...new Set(
        instrumentKeys.filter(
          (key) => typeof key === "string" && key.trim().length > 0,
        ),
      ),
    ];

    if (!uniqueKeys.length) return;

    uniqueKeys.forEach((key) => {
      pendingSubscriptions.add(key);
    });

    streamer.subscribe(uniqueKeys, mode);

    console.log(`📡 Subscribed ${uniqueKeys.length} instruments to Upstox`);
  } catch (err) {
    console.error("❌ Upstox subscribe error:", err.message);
  }
}

module.exports = {
  startUpstoxStream,
  subscribeInstruments,
};
