# Antigravity 简体中文汉化增强版 v2.0

> **支持平台**：Windows / macOS / Linux
>
> **当前版本**：v2.0（基于词典基准 v2.37.0 二次增强）
>
> **兼容客户端**：Antigravity v2.37.0 / v2.38.0
>
> **更新日期**：2026-12-04
>
> **运行依赖**：Node.js（LTS 版本即可，无需安装任何第三方 npm 包）

本项目是面向 **Antigravity 桌面客户端** 的简体中文汉化与实用增强工具包。在保留全界面中文化能力的基础上，重点针对日常使用中**选模型不直观、剩余额度难查看、上下文 Token 指标晦涩**等问题进行了定制增强。

---

## ✨ v2.0 核心增强功能

1. **模型中文定位 + 适用场景双行标注**
   - 在底部模型切换器与弹出列表中，直接标注各模型的中文定位与推荐使用场景（如 `Gemini 4 Neon · 顶级旗舰`、`Gemini 4 Carbon · 主力推理`、`Gemini 4 Hydrogen · 轻量极速`、`编排器 · 自动分工`、`Claude Opus · Claude 旗舰`、`Claude Sonnet · Claude 主力`），并汉化推理强度（`低 / 中等 / 高`）与 `新` 标签。
2. **仿手机电池图标 + 实时剩余额度预警**
   - 在输入框工具栏与模型列表每一行直接显示电池图标与 **`额度 XX%`**，按剩余比例自动变色提示：
     - **绿色（`> 50%`）**：额度充足
     - **黄色（`21% ~ 50%`）**：额度偏低
     - **红色（`≤ 20%`）**：额度告急
   - 鼠标悬停可查看 5 小时限额、每周限额及预计刷新倒计时。
3. **大白话「当前窗口记忆量」监控卡片**
   - 在输入框右下角提供直观的 **`● 记忆 XX%`** 状态胶囊，点击或悬停可查看换算后的**约合中文字数**、**AI 回复速度（字/秒）**、**历史记忆省额度比例**以及**记忆构成明细**（系统提示词、系统工具、技能定义、子代理、对话消息等占比），并在上下文过长时提示开启新窗口或使用 `/compact` 压缩。
4. **左下角「设置」上方「剩余用量」分组浮窗（v2.0 新增）**
   - 在客户端左侧边栏 **设置** 按钮正上方新增 **`剩余用量`** 快捷触发条，鼠标悬停或点击即可向上弹出分组浮窗；
   - 按模型分组展示 **Gemini 4 旗舰 / Gemini 4 轻量 / Claude 系列** 的实时剩余比例与下次重置时间（24 小时内显示倒计时，超过 24 小时显示日期时间），支持一键手动刷新配额。

> [!NOTE]
> 记忆量与实时配额读取依赖本地运行的客户端与 Language Server 通道，远程连接会话暂不支持该监控面板；所有自定义监控界面均挂载于独立 Shadow DOM 并跳过翻译遍历，不影响原生界面与对话内容。

---

## 📸 实际效果展示

### 1. 左下角「设置」上方「剩余用量」分组浮窗（v2.0 新增）

![设置上方剩余用量分组浮窗](./showimg/showsidebar_quota.png)

### 2. 底部工具栏「额度电池」与「记忆胶囊」

![底部工具栏额度电池与记忆胶囊](./showimg/showcontext.png)

### 3. 模型中文定位与实时剩余额度列表

![模型中文定位与实时剩余额度列表](./showimg/showmodels.png)

### 4. 「当前窗口记忆量」与记忆构成明细

![当前窗口记忆量与记忆构成明细](./showimg/showcontext_breakdown.png)

---

## 🚀 安装与卸载步骤

### 前置条件
请确保电脑已安装 **Node.js**（如未安装，可前往 [https://nodejs.org/](https://nodejs.org/) 下载 LTS 版本安装）。

### 1. 获取安装包
- **方式一（推荐）**：在本仓库右侧 **Releases** 页面直接下载最新版本的 `.zip` 压缩包并解压到本地任意目录（如 `D:\antigravity-desktop-cn`）。
- **方式二（Git 克隆）**：
  ```bash
  git clone https://github.com/axaxasxsaxasxsa/antigravity-desktop-cn.git
  cd antigravity-desktop-cn
  ```

### 2. 一键安装汉化

建议安装前先关闭正在运行的 Antigravity 客户端（安装脚本运行时也会尝试自动结束进程并自动备份原始 `app.asar.bak`）：

| 操作系统 | 操作方式 | 备注说明 |
| :--- | :--- | :--- |
| **Windows** | 双击运行 **`双击安装中文汉化.bat`** | 在弹出的黑色命令行窗口中**按回车 `Enter`** 选择默认项 `[1]`，等待提示“注入完成”即可；若安装在受保护系统目录，请右键“以管理员身份运行” |
| **macOS** | 双击 **`双击安装中文汉化.command`** 或终端执行 `./install.sh` | 若首次打开提示无法验证开发者，按住 `Control` 右键点击选择“打开”，或执行 `xattr -d -r com.apple.quarantine .` 后再运行 |
| **Linux** | 终端执行 **`./install.sh`** | 若客户端安装在系统级目录，脚本会自动请求 `sudo` 提权 |

* **自定义客户端路径**：若客户端安装在非默认位置导致未自动识别，可在终端传入 `--install-dir` 参数，例如：
  ```bash
  node localization_engine.js --brand-title english --install-dir "你的客户端安装目录"
  ```
* 安装完成后重新打开 Antigravity 客户端即可生效。

### 3. 一键卸载与恢复英文原版

| 操作系统 | 操作方式 |
| :--- | :--- |
| **Windows** | 双击运行 **`双击卸载还原官方英文.bat`** |
| **macOS** | 双击运行 **`双击卸载还原官方英文.command`** 或终端执行 `./uninstall.sh` |
| **Linux** | 终端执行 **`./uninstall.sh`** |

### 4. 客户端官方更新后如何恢复？
当 Antigravity 客户端自动升级新版本后，官方安装器会用新版原文件覆盖 `app.asar`，届时只需**重新运行一次安装脚本**即可自动备份新版本原包并重新注入汉化与增强组件。

---

## 📂 目录结构说明

- `双击安装中文汉化.bat` / `双击卸载还原官方英文.bat`：Windows 一键安装与还原入口（GBK/CRLF 编码）。
- `双击安装中文汉化.command` / `双击卸载还原官方英文.command`：macOS 双击安装与还原入口。
- `install.sh` / `uninstall.sh`：macOS / Linux 终端安装与还原脚本。
- `localization_engine.js`：跨平台 ASAR 解包、备份、动态翻译注入与重打包核心引擎（纯 Node.js 标准库实现，离线运行）。
- `context_monitor.js`：v2.0 深度定制增强模块（模型中文场景定位、电池剩余额度、大白话窗口记忆监控、设置上方「剩余用量」分组浮窗）。
- `dicts/`：分模块简体中文翻译词典目录（核心版本词典为 `dicts/release.json`）。
- `scripts/ag_audit.js`：本地只读自检工具（用于校验词典格式、注入代码语法与客户端 `app.asar` 锚点兼容性）。

---

## 🤝 致谢与开源出处声明

本仓库（[axaxasxsaxasxsa/antigravity-desktop-cn](https://github.com/axaxasxsaxasxsa/antigravity-desktop-cn)）是基于上游开源汉化项目的**二次定制增强分支**，严格遵循 MIT 开源协议保留原作者版权声明，在此向所有上游项目作者及贡献者致以诚挚感谢：

- **直接上游项目**：[Silas-02/antigravity-desktop-cn](https://github.com/Silas-02/antigravity-desktop-cn)（MIT License）—— 提供了跨平台原生 ASAR 注入引擎、安全内容隔离机制、分包词典体系与初始监控底座；
- **更早期上游项目**：
  - [qqxpee/antigravity2-cn](https://github.com/qqxpee/antigravity2-cn)（MIT License）
  - [yiheng8023/antigravity-chinese](https://github.com/yiheng8023/antigravity-chinese)（MIT License）

---

## 📄 开源协议与免责声明

本项目依据 [MIT License](./LICENSE) 开源。

> 本仓库的开源许可仅适用于仓库内的汉化脚本、翻译词典与增强界面代码；Antigravity 客户端软件本体及其相关商标、版权均归 Google 官方原权利人所有。
