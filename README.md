# local-wb-endpoint
[![License: MITNC-1.0](https://img.shields.io/badge/License-MITNC--1.0-blue)](https://github.com/the-shop/mitnc/blob/main/LICENSE)


dsh-go 手机 App 插件：给 WorkBuddy（wb）起一个**固定端口的 OpenAI 兼容代理**，让酒馆（SillyTavern）里的 Base URL / Key 只填一次，引擎重启后不用再改。

## 解决什么问题

WorkBuddy 插件在引擎进程里起一个 OpenAI 兼容 shim，但端口和密钥都是随机的（`listen(0)` + `randomBytes(32)`），引擎一重启就变，酒馆渠道每次都得重填。

本插件自己起两个写死端口的 HTTP server，把酒馆发来的请求原样转发给当前真实的 shim，并在转发时补上真实的 `Authorization`：

| 渠道 | provider | 固定地址 |
| --- | --- | --- |
| 国内版 | `workbuddy` | `http://127.0.0.1:43871/v1` |
| 国际版 | `workbuddy-global` | `http://127.0.0.1:43872/v1` |

- **Key 随便填**：代理会用当前真实密钥覆盖，酒馆里填的 Key 被丢弃。
- **不用重启**：引擎重启后 shim 换了端口和密钥，代理每次请求重新读取。
- **不碰 wb 源码**：只读它的 adapter。

## 安装

```bash
dsh plugin --profile web add /path/to/local-wb-endpoint
```

装完按 App 提示重载插件 / 重启引擎。

## 使用

1. 装 / 重启引擎后，打开「固定端口代理」面板（对话详情页「插件」页签，或「全部功能」）。
2. 复制对应渠道的地址 → 酒馆 Base URL。
3. Key 填任意非空字符串（如 `x`）。
4. 模型名从 `/v1/models` 拉，或直接填 wb 里的模型 id。

胶囊「国内」「国际」可一键复制地址；面板里还有复制真实密钥的按钮，以及 5 秒刷新的端口状态。

## 实现要点

- 从 `ctx.llm.registration(provider).adapter` 读当前 shim 的 `baseUrl` 和 `token`。
- 逐跳头（connection / transfer-encoding 等）剥掉，`host` 改成上游的，`origin` / `referer` 删掉。
- SSE 流式逐块透传；客户端要非流式时，把 SSE 攒成完整 `chat.completion`（支持 content / reasoning_content / tool_calls 分片拼接 / usage）。
- 请求体先整个读下来（上限 64MB），判断客户端要不要流式。
- 端口被占时报错并显示状态，30 秒后自动重试。
- `GET /healthz` 代理自己答，shim 没起来也能看出端口通不通。
- 上游没就绪（wb 没启用 / 没登录）→ 503 + 中文提示。

## 兼容性

`engines.dsh`: `>=0.2.1-rc.2 <0.3.0-0`

> 依赖 WorkBuddy adapter 的内部字段，上游重构可能失效。

## 文件说明

| 文件 | 用途 |
| --- | --- |
| `lib/index.js` | 全部逻辑（两个固定端口代理 + 面板 / 胶囊） |
| `package.json` | 插件清单与 dsh-go 贡献点 |
| `cordis.patch.yml` | 把插件插入 profile |

## License

MIT
