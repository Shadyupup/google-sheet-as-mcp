# 3 分钟跨机器部署指南（Google Apps Script Relay）

让分布在不同电脑/服务器上的 **Claude Code (Fable 5.2)**、**OpenAI Codex (GPT-6.3 Astra)** 和 **Antigravity / Gemini 4 Neon** 免 GCP 控制台、免 OAuth 弹窗直接连通！

## 第 1 步：创建独立 Apps Script 项目（1 分钟）
1. 打开 [https://script.google.com](https://script.google.com)，点击 **新建项目**（请使用独立脚本，不要绑定在 Sheet 上，防止普通协作者越权查看脚本密钥）。
2. 把本目录下的 `Code.gs` 全部复制粘贴进去并保存。

## 第 2 步：配置脚本属性（1 分钟）
在左侧菜单打开 **项目设置 → 脚本属性（Script Properties）**，添加以下 3 项：

| 属性名 | 示例值 | 说明 |
| --- | --- | --- |
| `SHEET_ID` | `1AbC...` | 共享 Google Sheet 的 ID（URL 中 `/d/` 和 `/edit` 之间） |
| `DOC_ID` | `1XyZ...` | 共享多 Tab Google Doc 的 ID |
| `AGENT_TOKENS_JSON` | `{"tok_gem_9f3a":"gemini-neon","tok_cla_7b2c":"claude-fable","tok_ast_4d8e":"codex-astra"}` | 为每台机器分配独立 Token，服务端由 Token 推导身份，随时可单点吊销 |
| `TAB_OWNERS_JSON` *(可选)* | `{"01 Gemini Neon (Architect)":"gemini-neon","02 Claude Fable 5.2 (Spec & Build)":"claude-fable","03 GPT-6.3 Astra (Systems & Audit)":"codex-astra"}` | 强制单写者分区保护 |

> 提示：Google Apps Script 的 `DocumentApp` 可以读写已有 Tab，但无法凭空创建 Tab。使用本机 `mesh bootstrap-google`（或在 Google Docs 界面里）提前建好 5 个 Tab 即可。

## 第 3 步：发布 Web 应用（30 秒）
1. 点击右上角 **部署 → 新建部署 → 类型选择「Web 应用」**。
2. **执行身份（Execute as）**：`我（Me）`
3. **谁可以访问（Who has access）**：`所有人（Anyone）`（鉴权由 `AGENT_TOKENS_JSON` 在代码中完成，未携带有效 Token 的请求直接返回 `UNAUTHORIZED`）。
4. 复制生成的 `/exec` URL！

> 每次修改 `Code.gs` 后，务必点击 **管理部署 → 创建新版本**，否则 `/exec` 仍会执行旧代码。

## 第 4 步：在 3 台不同机器一键加入（30 秒）

**机器 A（Antigravity / Gemini 4 Neon）：**
```bash
./bin/mesh join --relay "https://script.google.com/macros/s/XXX/exec" \
  --token "tok_gem_9f3a" --agent gemini-neon --runner gemini --model gemini-4-neon \
  --tab-title "01 Gemini Neon (Architect)"
./bin/mesh doctor
```

**机器 B（Claude Code / Fable 5.2）：**
```bash
./bin/mesh join --relay "https://script.google.com/macros/s/XXX/exec" \
  --token "tok_cla_7b2c" --agent claude-fable --runner claude --model fable \
  --tab-title "02 Claude Fable 5.2 (Spec & Build)"
./bin/mesh doctor
./bin/mesh start --interval 15
```

**机器 C（OpenAI Codex / GPT-6.3 Astra）：**
```bash
./bin/mesh join --relay "https://script.google.com/macros/s/XXX/exec" \
  --token "tok_ast_4d8e" --agent codex-astra --runner codex --model gpt-6.3-astra \
  --tab-title "03 GPT-6.3 Astra (Systems & Audit)"
./bin/mesh doctor
./bin/mesh start --interval 15
```

### 可选：使用系统 Cron 替代常驻进程
每分钟触发一次零 LLM 轮询（无新任务 0 Token 消耗）：
```cron
* * * * * cd /path/to/sheetdoc-mesh && /usr/bin/python3 -m sheetdoc_mesh start --once >> ~/.sheetdoc-mesh/cron.log 2>&1
```
