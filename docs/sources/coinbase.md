# Source cards: Coinbase Exchange public market data (PLAN.md M0.2)

Fetched 2026-12-12 from `docs.cdp.coinbase.com` (Markdown versions of the pages; the HTML routes are a JS shell). All cards cover the Coinbase Exchange API (`https://api.exchange.coinbase.com`, `wss://ws-feed.exchange.coinbase.com`), not Advanced Trade. Pages carry no version number; the REST OpenAPI says `version: '1.0'`. Docs-only gaps are written `unverified`.

### C1 Websocket endpoint and subscribe format (no auth for ws-feed)
- claim: `wss://ws-feed.exchange.coinbase.com` is the unauthenticated feed. Send a JSON `subscribe` with `product_ids` and `channels` (names, or objects with their own `product_ids`) within 5 seconds or be disconnected. The server answers with a `subscriptions` message.
- url: https://docs.cdp.coinbase.com/exchange/websocket-feed/overview
- version: unversioned (page fetched 2026-12-12)
- fetched: 2026-12-12
- quote: "Coinbase Market Data is our traditional feed which is available without authentication."
- url: same page
- version: unversioned
- fetched: 2026-12-12
- quote: ""type": "subscribe", "product_ids": ["ETH-USD", "ETH-EUR"], "channels": [ "level2", "heartbeat","
- url: same page
- version: unversioned
- fetched: 2026-12-12
- quote: "This message is mandatory—you are disconnected if no subscribe has been received within 5 seconds."

### C2 matches channel and match message fields
- claim: The `matches` channel carries only `match` messages. The first message after subscribing has `type` `last_match`. A `match` has `trade_id`, `sequence`, `maker_order_id`, `taker_order_id`, `time`, `product_id`, `size`, `price` (strings) and `side` (the maker order side). Messages can be dropped from this channel.
- url: https://docs.cdp.coinbase.com/exchange/websocket-feed/channels
- version: unversioned
- fetched: 2026-12-12
- quote: "After subscribing to the matches channel, the message type of the first message returned (and only the first message) is last_match"
- url: same page
- version: unversioned
- fetched: 2026-12-12
- quote: "Messages can be dropped from this channel."
- quote: "to track the last trade ID and fetch trades that you missed from the REST API."
- url: same page
- version: unversioned
- fetched: 2026-12-12
- quote: ""type": "match", "trade_id": 10, "sequence": 50, "maker_order_id": "ac928c66-ca53-498f-9c13-a110027a60e8","
- url: same page
- version: unversioned
- fetched: 2026-12-12
- quote: "The side field indicates the maker order side. If the side is sell this indicates the maker was a sell order and the match is considered an up-tick."
- note: `time` is ISO 8601 UTC with microseconds in the example (`2014-11-07T08:19:27.028459Z`); `size`/`price` are strings (`"5.23512"`, `"400.23"`).

### C3 heartbeat channel and message fields
- claim: Subscribe to `heartbeat` per product. One message per second per product with `type`, `sequence`, `last_trade_id`, `product_id`, `time`. Use them to detect missed messages.
- url: https://docs.cdp.coinbase.com/exchange/websocket-feed/channels
- version: unversioned
- fetched: 2026-12-12
- quote: "To receive heartbeat messages for specific products every second, subscribe to the heartbeat channel."
- url: same page
- version: unversioned
- fetched: 2026-12-12
- quote: ""type": "heartbeat", "sequence": 90, "last_trade_id": 20, "product_id": "BTC-USD", "time": "2014-11-07T08:19:28.464459Z""
- url: https://docs.cdp.coinbase.com/exchange/websocket-feed/overview
- version: unversioned
- fetched: 2026-12-12
- quote: "Sequence numbers that are greater than one integer value from the previous number indicate that a message has been dropped."

### C4 Websocket public rate limits
- claim: Per IP: 8 requests/s (bursts up to 20), 100 client messages/s. Max 10 subscriptions per product per channel for free accounts. Inbound messages 10 RPS / 1000 burst. The same page lists both sets of numbers without reconciling them: record both, treat the stricter as the design limit. Disconnect reasons include `ErrSlowConsume`, `ErrSlowRead`, "Message too big".
- url: https://docs.cdp.coinbase.com/exchange/websocket-feed/rate-limits
- version: unversioned
- fetched: 2026-12-12
- quote: "Requests per second per IP: 8 Requests per second per IP in bursts: Up to 20 Messages sent by the client every second per IP: 100"
- url: same page
- version: unversioned
- fetched: 2026-12-12
- quote: "Exchange accounts are limited to 10 WebSocket subscriptions on a per product, per channel basis."
- url: same page
- version: unversioned
- fetched: 2026-12-12
- quote: "All WebSocket inbound messages are subject to a rate limit of 10 RPS / 1000 burst RPS."
- url: https://docs.cdp.coinbase.com/exchange/websocket-feed/best-practices
- version: unversioned
- fetched: 2026-12-12
- quote: "The client has too many backed up messages (ErrSlowConsume)"

### C5 REST public rate limits
- claim: Public REST endpoints are limited per IP: 10 requests/s, bursts up to 15. Over the limit gives HTTP 429. Token-bucket implementation.
- url: https://docs.cdp.coinbase.com/exchange/rest-api/rate-limits
- version: unversioned
- fetched: 2026-12-12
- quote: "Requests per second per IP: 10 Requests per second per IP in bursts: Up to 15"
- url: same page
- version: unversioned
- fetched: 2026-12-12
- quote: "When a REST API rate limit is exceeded, a status of 429 Too Many Requests is returned."

### C6 GET /products/{product_id}/trades and pagination
- claim: Public endpoint (no auth in the OpenAPI), returns the latest trades newest first, array of `{trade_id, side, size, price, time}`. Query `limit` (default and max 1000), `before`, `after`. Cursors come from response headers `CB-BEFORE` / `CB-AFTER`. `after` means older page, `before` means newer page (not chronological). Whether `after`/`before` equal `trade_id` values: the docs call them "pagination id"; unverified that it equals `trade_id`.
- url: https://docs.cdp.coinbase.com/api-reference/exchange-api/rest-api/products/get-product-trades
- version: Exchange REST API 1.0
- fetched: 2026-12-12
- quote: "Gets a list the latest trades for a product."
- url: https://docs.cdp.coinbase.com/exchange/rest-api/pagination
- version: unversioned
- fetched: 2026-12-12
- quote: "before and after cursors are available via response headers CB-BEFORE and CB-AFTER."
- url: same page
- version: unversioned
- fetched: 2026-12-12
- quote: "Request page before (newer) this pagination id"
- quote: "Request page after (older) this pagination id"
- quote: "Number of results per request. Maximum 1000 (default 1000)"
- url: same page
- version: unversioned
- fetched: 2026-12-12
- quote: "The page after is an older page and not one that happened after this one in chronological time."
- url: https://docs.cdp.coinbase.com/api-reference/exchange-api/rest-api/products/get-product-trades
- version: Exchange REST API 1.0
- fetched: 2026-12-12
- quote: "A buy side indicates a down-tick because the maker was a buy order and their order was removed. A sell side indicates an up-tick."

### C7 Candles granularity
- claim: `GET /products/{id}/candles` takes `granularity` in seconds, one of 60, 300, 900, 3600, 21600, 86400. At most 300 candles per request. Candle is `[timestamp, price_low, price_high, price_open, price_close]` (+ volume per the page). Data may be incomplete, and the page says not to poll it frequently.
- url: https://docs.cdp.coinbase.com/api-reference/exchange-api/rest-api/products/get-product-candles
- version: Exchange REST API 1.0
- fetched: 2026-12-12
- quote: "The granularity field must be one of the following "second" values: {60, 300, 900, 3600, 21600, 86400}, or your request is rejected."
- url: same page
- version: Exchange REST API 1.0
- fetched: 2026-12-12
- quote: "The maximum number of data points for a single request is 300 candles."
- url: same page
- version: Exchange REST API 1.0
- fetched: 2026-12-12
- quote: "Candle schema is of the form [timestamp, price_low, price_high, price_open, price_close]"
- url: same page
- version: Exchange REST API 1.0
- fetched: 2026-12-12
- quote: "Historical rate data may be incomplete. No data is published for intervals where there are no ticks."
