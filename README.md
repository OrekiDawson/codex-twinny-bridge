<div align="center">

<img src="./configs/banner.png" alt="Codex Twinny Bridge" width="760">

# Codex Twinny Bridge

**把 Codex 留在自己的电脑上，也能从飞书继续开发。**

[![GitHub Release](https://img.shields.io/github/v/release/OrekiDawson/Twinny)](https://github.com/OrekiDawson/Twinny/releases)
[![MIT License](https://img.shields.io/github/license/OrekiDawson/codex-twinny-bridge)](./LICENSE)

[快速开始](#快速开始) · [使用与配置参考](./docs/usage.md) · [Agent 安装指南](./agent_installation_guide.md) · [English](./README.en.md)

</div>

## 为什么做 Twinny？

我想在离开电脑时也能跟进手上的开发任务，而不必把代码和工具搬到另一台服务器上。Twinny 把本机运行的 Codex CLI 接入飞书（Feishu）或 Lark，让我能在手机上交代工作、补充要求、查看进度，回到电脑后也能接着原来的 Codex 会话。

代码、工作目录和工具执行都留在本机，由 Codex 自己管理。Twinny 负责把聊天消息和 Codex 的原生交互可靠地接起来。

这个项目从 [Twinny](https://github.com/hachiwii/twinny) 开始。我喜欢它直接、自然的聊天式开发体验，也希望能把它和自己选择的 Codex 环境、模型及 API 供应商一起使用。

我希望 Twinny 尊重 Codex 原生的会话和任务体验：Codex 负责理解并执行工作，Twinny 专注于跨平台运行和远程交互。模型、第三方供应商和推理强度仍由使用者选择，实际能力也取决于所安装的 Codex 版本和供应商。

## 能做什么

- **远程继续开发**：在私聊或群聊中发送任务，查看 Codex 的进度和结果；支持排队、打断、追加指令及持续目标。
- **一个话题，一个开发现场**：通过飞书话题区分任务，切换工作目录，恢复本机的 Codex 会话，或从现有会话分出新的探索方向。
- **自选模型与 API**：指定 Codex CLI 路径和 `CODEX_HOME`，复用官方或兼容的第三方 API 配置。当前主干恢复会话时会读取 Codex 的有效模型、供应商与推理强度，并保留适用的同供应商显式模型覆盖。
- **按用途隔离环境**：为个人与协作任务配置不同 profile，也可以通过 `TWINNY_HOME` 运行多个独立实例。
- **常驻后台**：使用操作系统的服务管理机制运行，不必一直打开终端；支持定时任务及飞书文档评论触发。

### 与原版 Twinny 的区别

Twinny 保留了原版的聊天式开发流程，并围绕 Codex 增加环境选择、第三方供应商配置和本机服务管理。它不是模型或 API 中转站；更换供应商时，请确认对方支持 Codex 所需的协议和工具能力。

## 快速开始

### 1. 准备环境

- Node.js **22.18.0 或更高版本**，包含 npm。
- Codex CLI **0.153.4 或更高版本**。安装向导也可以在缺少 Codex 时协助安装。
- 一个飞书或 Lark 机器人应用，以及完成授权和事件订阅所需的权限。

| 平台 | 后台运行方式 |
| --- | --- |
| Linux | systemd user service |
| macOS | LaunchAgent；无 GUI 环境可选 LaunchDaemon |
| Windows | 用户级 Task Scheduler 计划任务 |
| WSL2 | 启用 systemd 时使用 user service，否则前台运行 |

### 2. 安装

**交给 Codex 安装**

如果电脑上已经有 Codex，可以把下面这段话发给它：

```text
阅读 https://github.com/OrekiDawson/codex-twinny-bridge/blob/main/agent_installation_guide.md，按照指南安装 Codex Twinny Bridge。保留我的现有 Codex 配置和会话，遇到需要本人授权的步骤时告诉我。
```

**手动安装**

在线安装：

npm 上的包为历史版本，以下命令安装的是旧版。当前版本和发行渠道以 [GitHub Releases](https://github.com/OrekiDawson/Twinny/releases) 为准。

```sh
npm install -g codex-twinny-bridge
codex-twinny-bridge install
```

离线安装时，先从 [GitHub Releases](https://github.com/OrekiDawson/Twinny/releases) 下载所需版本的完整 `.tgz` 包，再将文件路径替换为实际路径：

发行包包含 Linux x64、Windows x64 和 macOS Intel/Apple Silicon 的原生桥接程序。

```sh
npm install -g "./codex-twinny-bridge-VERSION.tgz" --offline --no-audit --no-fund
codex-twinny-bridge install
```

离线安装软件包不需要联网；配置飞书机器人和使用远程模型仍需要网络。普通用户只需 Node.js 和 npm，无需 pnpm。

安装向导会询问 Codex 程序路径、凭据方式与会话目录，并引导你完成飞书机器人注册、owner 授权及开发者后台配置。

默认使用 CC Switch 管理的 `~/.codex-3rdparty`；也可以通过 `CODEX_HOME` 或 profile 配置指定其他目录。`~/.codex` 留给 ChatGPT Desktop，项目工作目录通过 `-C` 单独指定。若使用免官方登录模式，所选目录的 `config.toml` 需要配置有效的 `model_provider`、供应商 `base_url` 和 `requires_openai_auth = false`。API 密钥按供应商要求配置并保存在本机，不要提交到仓库或 Issue。

机器人使用飞书/Lark 的事件长连接（WebSocket），无需为了接收消息额外开放公网回调端口。具体权限、事件订阅和菜单配置见 [飞书/Lark 应用配置](./docs/usage.md#飞书lark-应用配置)。

### 3. 开始聊天

安装完成后，先向机器人发送：

```text
/status
```

查看当前会话和模型后，就可以像平常聊天一样交代工作：

```text
检查当前项目中尚未完成的任务，先修复一个可以独立验证的问题。
```

需要让 Codex 围绕一个目标持续工作时，可以使用原生 Goal 指令：

```text
/goal 修复项目的登录流程并完成相关测试
```

在群聊中，owner 可以先用 `/activate owner_at host` 激活会话，并限制由 owner @ 机器人发送任务。只把执行权限较高的 profile 授权给可信的人和群聊。

## 常用指令

| 指令 | 用途 |
| --- | --- |
| `/help` | 查看指令帮助 |
| `/status` | 查看线程、模型、Token 和队列状态 |
| `/workspace` / `/cd` | 查看或切换工作目录（owner） |
| `/resume` | 恢复本机已有 Codex 会话（owner） |
| `/goal <目标>` | 设置并运行持续目标 |
| `/steer <消息>` | 向正在执行的任务补充指令 |
| `/queue <消息>` | 将任务加入队列 |
| `/stop` | 停止当前任务并清空队列 |
| `/thread <消息>` | 为新任务建立独立话题 |
| `/fork <消息>` | 从当前会话分出新的话题 |
| `/model <模型> <强度>` | 更改当前线程后续使用的模型 |
| `/compact` | 压缩会话上下文 |

更多指令、组合语法、群聊权限、定时任务和跨线程工具见 [完整使用参考](./docs/usage.md#用法)。

## 管理后台服务

```sh
codex-twinny-bridge status
codex-twinny-bridge doctor
codex-twinny-bridge restart
codex-twinny-bridge update
```

`status` 查看服务状态，`doctor` 排查配置和运行环境。也可以使用 `start`、`stop`、`uninstall` 管理服务。自定义实例需要在每次调用时使用相同的 `TWINNY_HOME`。

## 权限与隐私

Twinny 把聊天软件接到本地执行环境，因此授权对象应当是你信任的人。

`host` profile 当前使用 Codex 的 `danger-full-access` 沙箱设置，可在运行 Twinny 的系统用户权限范围内执行命令，不会因此获得系统管理员权限。协作时可以使用单独的 guest profile，并按需要限制文件、网络和工具访问。不要把 host profile 绑定到所有成员都能发任务的群聊。

飞书应用密钥与主配置分开保存在本机用户目录，路径随平台而异。支持遥测的构建会发送经处理的运行与可靠性数据，不包含对话正文、API 密钥或其他凭据。可在 `config.toml` 中关闭遥测：

```toml
[telemetry]
enabled = false
```

完整说明见 [安全与遥测](./docs/usage.md#安全说明)。

## 参与开发

欢迎提交 [Issue](https://github.com/OrekiDawson/codex-twinny-bridge/issues) 和 Pull Request。报告问题时，请提供版本、操作系统、脱敏后的错误信息和复现步骤；不要附上 API Key、机器人密钥或私有会话。

本项目采用 TypeScript 和 Node.js。开发环境可使用：

```sh
git clone https://github.com/OrekiDawson/codex-twinny-bridge.git
cd codex-twinny-bridge
pnpm install --frozen-lockfile
pnpm typecheck
pnpm test
pnpm build
```

使用 pnpm 10.17.1，与仓库工具链保持一致。

## 致谢与许可

感谢 [hachiwii/twinny](https://github.com/hachiwii/twinny) 的原作者和贡献者。本项目基于 Twinny 修改与再发行，遵循 [MIT License](./LICENSE)。

希望你可以少守一会儿终端，多留一点时间给生活。
