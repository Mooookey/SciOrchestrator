# Codex Desktop 飞书通知

修订日期　2026-12-08（北京时间）

在 Windows 运行，使用现有 Python 3.10+ 和 PowerShell。将选定 Codex Desktop 对话的新助手消息逐条发到飞书自定义机器人所在的群，包括中途简报和最终回复。电脑可以没有飞书客户端，群消息可从其他设备查看。

## 启用与关闭

在 Research 工作区进行操作。首次在本机 PowerShell 输入 Webhook 和签名密钥。配置完成后直接退出。

```powershell
.\tools\codex-notify\start.ps1 -Configure
```

在要监听的 Codex 对话中运行开启命令。在外部 PowerShell 开启时加 `-ThreadId <对话 UUID>`。每个 Windows 用户的登录会话最多转发一条对话，切换前先关闭。

```powershell
.\tools\codex-notify\start.ps1
.\tools\codex-notify\stop.ps1
```

工作区的 `tools/codex-notify/feishu.local.json` 保存明文凭证，由同目录 `.gitignore` 排除。需要更换凭证时重新配置，并关闭后重开。最新投递状态可用 `python -B tools/codex-notify/notify.py status` 查看，状态中只有运行标识、计数、阶段和脱敏错误码。

## 投递行为

- 开启后只转发新消息，关闭期间和进程退出后的消息不补发。关闭会等待正在发送的请求结束，并丢弃尚未发送的队列。
- 短时网络或限流错误会重试两次。超限长文本保留开头，全文可回 Codex 查看。飞书接受请求后如果响应丢失，重试可能产生重复投递。
- Windows 文件变更事件驱动监听。若 Codex 移动或换写该对话的记录，重新开启监听以绑定新记录。Codex 升级改变记录格式时，用一条中途简报复验。[Codex 对话记录说明](https://learn.chatgpt.com/docs/hooks)

消息送达的验证和机器人限流以飞书 Webhook 返回为准。[飞书自定义机器人使用指南](https://open.feishu.cn/document/client-docs/bot-v3/add-custom-bot?lang=zh-CN)
