# mt5api-go

[中文说明](README.zh-CN.md) · [Apache-2.0](LICENSE)

An unofficial Go client for MetaTrader 5 WebTerminal. It connects over WebSocket without a desktop terminal or a broker DLL. Broker compatibility varies. This project is independent of MetaQuotes.

## Which SDK should I use?

Use **mt5api-go** for a Go application that connects to MT5 through WebTerminal. If you need **lower latency and more stable connections**, we recommend [**MT SDK**](https://github.com/Caedrin/mt5-sdk). It connects directly to MT4 and MT5 servers using their native protocols over TCP. Compare latency and disconnect rates from your deployment environment using the same broker endpoint.

| | mt5api-go (this project) | [MT SDK](https://github.com/Caedrin/mt5-sdk) |
| --- | --- | --- |
| Connection | MT5 WebTerminal over WebSocket | Native MT4 and MT5 protocols over TCP |
| Integration | Pure Go module | Linux or Windows shared library with a C ABI |
| Languages | Go | Go, Python, C#, Rust, C++, Node.js, Java |
| Trading | Market orders and position closing under Apache-2.0 | Read-only trial. Trading requires a commercial license. |

Both SDKs run without a desktop terminal. You can use either independently. For native SDK downloads and setup, see the [quick start](https://github.com/Caedrin/mt5-sdk#quick-start-3-minutes) and [API keys](https://mtsdk.dev).

## Start with a demo account

Use Go 1.22 or newer. In your application module, run

```sh
go get github.com/Caedrin/mt5api-go@latest
```

The package name is `mt5`. To try the [read-only example](examples/account/main.go), clone this repository and provide the trusted HTTPS WebTerminal page URL in `MT5_URL`, the numeric account ID in `MT5_LOGIN` and the password in `MT5_PASSWORD` through your local environment. From the repository root, run

```sh
go run ./examples/account
```

It reports the account currency and position count after synchronization. It sends no orders. Keep credentials and account dumps out of Git and issue reports.

## API guide

| Task | Entry points |
| --- | --- |
| Find a broker and open one client per account | `SearchBrokers`, `Connect`, `Client.Close` |
| Inspect contract specifications | `Symbols`, `Symbol`, `CachedSymbol`, `RefreshSymbol` |
| Subscribe to quotes or fetch candles | `StreamQuotes`, `HistoryBars` |
| Monitor funds and positions | `Account`, `WatchAccount`, `Positions` |
| Send market orders or close by ticket | `PlaceMarketOrder`, `ClosePosition` |
| Reconcile execution | `WatchDeals`, `OrderHistory`, `OrderHistoryByClientOrderID` |

Use the exact broker symbol, including any suffix. Quote streaming uses a separate connection. Feed fresh two-sided prices to `UpdateQuote` for local valuation and call `InvalidateQuotes` after a feed interruption. Check `Synced`, `Refreshing`, `Error` and `MissingQuotes` before using a snapshot. Stop-out estimates model one symbol at a time and may be unavailable.

## Connection and execution risks

- Prefer a trusted HTTPS WebTerminal URL with fallback disabled. For a fixed IP, specify the broker-provided `WebTerminal.AccessServerTLSName`. Legacy plain IP mode skips certificate verification, including during failover. Discovery queries mt5.mtapi.io and IP-only nodes may lack hostname verification.
- Market orders can execute without local quotes. Validate permissions, volume limits and steps before submitting. Omitting `Lots` in a close request closes the full position.
- Persist a unique `ClientOrderID` before sending. On `ErrOrderUnknown`, check history and positions before deciding what to do. Reusing an ID can duplicate an order. Deduplicate deal callbacks by account and deal ticket.

## Development

Run `go mod verify`, `go vet ./...` and `go test ./...`. The optional network latency test requires explicit opt-in via `MT5LAT=1`. Use only accounts and endpoints you are authorized to access.

Licensed under the [Apache License, Version 2.0](LICENSE).
