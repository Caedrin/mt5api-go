# mt5api-go

[English](README.md) · [Apache-2.0](LICENSE)

非官方的 MetaTrader 5 WebTerminal Go 客户端。通过 WebSocket 连接，无需桌面终端或券商 DLL。不同券商的兼容性可能不同。本项目独立于 MetaQuotes。

## 如何选择 SDK

如果你的 Go 项目通过 WebTerminal 接入 MT5，可以直接使用本项目 **mt5api-go**。如果你需要**更低的延迟和更稳定的连接**，推荐使用 [**MT SDK**](https://github.com/Caedrin/mt5-sdk)。它通过 TCP 原生协议直连 MT4 和 MT5 服务器。建议在实际部署环境中连接同一券商节点，对比延迟和断线频率。

| 对比项 | mt5api-go（本项目） | [MT SDK](https://github.com/Caedrin/mt5-sdk) |
| --- | --- | --- |
| 连接方式 | MT5 WebTerminal，使用 WebSocket | MT4 和 MT5 原生协议，使用 TCP |
| 集成方式 | 纯 Go 模块 | Linux 或 Windows 动态库，提供 C ABI |
| 支持语言 | Go | Go、Python、C#、Rust、C++、Node.js、Java |
| 交易功能 | Apache-2.0 开源版包含市价开仓和平仓 | 试用版只读，交易功能需商业授权 |

两个 SDK 均可独立使用，无需安装桌面终端。原生 SDK 的下载和接入步骤见 [MT SDK 中文文档](https://github.com/Caedrin/mt5-sdk/blob/main/README_ZH.md)，可在 [mtsdk.dev](https://mtsdk.dev) 申请 API 密钥。

## 从模拟账户开始

使用 Go 1.22 或更高版本，在自己的 Go 项目中安装依赖。

```sh
go get github.com/Caedrin/mt5api-go@latest
```

包名为 `mt5`。要运行[只读示例](examples/account/main.go)，请克隆本仓库，通过本地环境变量提供可信的 WebTerminal HTTPS 页面地址 `MT5_URL`、数字账号 `MT5_LOGIN` 和密码 `MT5_PASSWORD`，在仓库根目录执行以下命令。

```sh
go run ./examples/account
```

同步完成后示例会输出账户币种和持仓数量，不会下单。请勿把凭证或账户原始数据提交到仓库或公开问题中。

## 常用接口

| 用途 | 入口 |
| --- | --- |
| 搜索券商、连接与关闭账户 | `SearchBrokers`、`Connect`、`Client.Close` |
| 查询及缓存品种规格 | `Symbols`、`Symbol`、`CachedSymbol`、`RefreshSymbol` |
| 实时行情、历史 K 线 | `StreamQuotes`、`HistoryBars` |
| 资金和持仓 | `Account`、`WatchAccount`、`Positions` |
| 市价开仓、按票号平仓 | `PlaceMarketOrder`、`ClosePosition` |
| 成交监听与核对 | `WatchDeals`、`OrderHistory`、`OrderHistoryByClientOrderID` |

每个账户创建一个客户端。品种名需包含券商后缀。行情订阅使用独立连接，调用 `UpdateQuote` 传入有效双边报价以更新本地估值，行情中断时调用 `InvalidateQuotes`。读取资金前检查 `Synced`、`Refreshing`、`Error` 和 `MissingQuotes`。强平价按单个品种变动估算，部分场景无法提供。

## 连接与交易注意事项

- 优先使用可信 WebTerminal HTTPS 页面并关闭回退。固定 IP 连接请配置券商提供的 `WebTerminal.AccessServerTLSName`。旧版普通固定 IP 模式及其故障切换会跳过证书校验。节点发现会查询 mt5.mtapi.io，仅有 IP 的节点可能无法验证主机名。
- 市价单无需本地报价即可发送。提交前请检查交易权限、手数范围和步长。平仓请求省略 `Lots` 表示全平。
- 发单前持久化唯一的 `ClientOrderID`。遇到 `ErrOrderUnknown` 时先核对历史与持仓。同一编号重复提交可能产生重复订单。成交回调请按账户和成交票号去重。

## 开发与测试

运行 `go mod verify`、`go vet ./...` 和 `go test ./...`。仅在显式设置 `MT5LAT=1` 时启用可选的联网延迟测试。请仅使用获授权的账户和服务。

项目采用 [Apache License 2.0](LICENSE)。
