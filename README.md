# Bluesky 官方 API 研究采集器

独立的本地 Python 项目，使用官方认证搜索 API、SQLite 和本地 App Password。当前优先交付 Phase A 可运行预实验入口，验证正常分页、会话复用及小规模持续请求。离线测试通过不代表已取得真实研究样本；本次开发没有使用真实凭据，没有执行真实采集，50,000 条研究样本及完整研究时段覆盖尚未验收。

## 安装与启动

在 macOS 终端或 VS Code 终端进入项目目录。使用项目独立环境，不覆盖其他项目的环境：

```bash
cd "/Users/efjuemie/Documents/ChatGPT/Bluesky API Crawler"
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python pilot.py --stage A1 --plan
```

依赖版本锁定在 `requirements.txt`。优先兼容 Python 3.9；实际验证环境与完整检查结果见 `docs/development_report.md`。Windows 未实机验收；PowerShell 激活命令为 `.venv\Scripts\Activate.ps1`。

`--plan` 仅显示计划，不读取凭据、不联网。去掉 `--plan` 后仍须在终端输入“同意真实请求”才会读取本机凭据或登录。程序不会从聊天或命令行参数接收密码：

```bash
python pilot.py --stage A1 --configure --proxy-mode manual --proxy-url http://127.0.0.1:7890
```

第一次使用在终端本地输入 Handle 和隐藏的 App Password。密码以明文存入私有 `config/credentials.local.json`，会话另存 `config/session.local.json`；macOS/Linux 目录权限0700、文件0600。请保护这两个文件，不上传或转发。后续启动自动复用有效会话。不要输入主账号密码。

## 预实验阶段

每次命令只执行选定阶段，并重新请求该阶段及预算授权。默认本次总搜索预算20次、运行10分钟、请求间隔2秒；认证/自动资料读取/刷新另外观测计数。预算达到后保留已经提交的页，未完成窗口不称为完整。

| 阶段 | 运行内容 |
| --- | --- |
| A1 | 已知 `midterms` 一日窗口单页；重建客户端检查保存的会话恢复 |
| A2 | 2026-11-04 05:00 UTC之前的10、5、1分钟窗口，按正常cursor分页 |
| A3 | 低热度候选日及关键日的可编辑区间，按固定分钟窗口验证 |
| A4 | 独立测试库分别尝试200、1000条结构有效候选；共享本次总请求预算 |
| A5 | 多个独立原始查询、全局去重及三种来源CSV关联导出 |

```bash
python pilot.py --stage A2 --max-requests 20 --max-minutes 10
python pilot.py --stage A3 --low-start 2026-10-15T04:00:00Z --low-end 2026-10-15T05:00:00Z --slice-minutes 10 --plan
python pilot.py --stage A4 --max-requests 20
python pilot.py --stage A5 --query midterms --query "midterm election"
```

A3日期只是用户可调整的低热度候选，不保证实际低热度。A4可能在预算内无法达到目标，报告会显示实际数量；不要为补足数量自动扩大请求范围。A2历史385/200/38仅作参照，不是当前断言。403/429立即暂停访问，不换账号、代理或端点继续。

查询窗口与研究纳入范围独立：默认研究范围为 `[2026-10-01T04:00:00Z,2026-11-16T05:00:00Z)`，可用 `--study-start` / `--study-end`修改。查询返回的跨查询边界帖子仍保留，是否有效依照研究范围判定；例如05:00:00.967可能超过某个查询窗口，仍在研究期内。

阶段结束仅表示完成计划中的观测，不表示平台全量或真实验收通过。窗口不完整、目标未达、预算中断、访问暂停、网络失败及导出失败均返回非零退出码。A4未达到200条时不会继续1000条阶段；运行终态在导出前写入SQLite。

## 数据与导出

每次预实验写入全新 `projects/<测试项目>/<UTC时间戳>/`，包含SQLite和 `pilot_report.json`。A4两个测试库隔离；A5自动生成 `test-csv/`。正式项目必须以后显式新建空库，不能搬入预实验数据。

随时对已保存库进行本地导出，无需联网或凭据：

```bash
python -m collector.pilot_export projects/测试项目/运行目录/test.sqlite exports/新导出目录
```

输出 `posts.csv`（一URI一行）、`by_keyword/*.csv`（同帖可在多个关键词集合出现）、`post_keywords.csv`（URI×关键词长表），以及分页、窗口、运行、错误审计和含行数/校验值的清单。默认仅导出结构有效记录；`--all-records` 包括无效记录，`--run-id ID`限定运行。

CSV为UTF-8 BOM，默认对Excel公式前缀作可逆单引号防护。`--raw`保留原文，适合程序读取。当前预实验导出为CSV；XLSX、完整覆盖图及完整中文一键应用属于后续Phase B验收。

## 停止、恢复与验证

在终端按 Ctrl+C 停止；已提交页保留，报告记录停止原因。当前预实验命令下次建立新运行目录，不自动续接旧库；底层核心可以恢复已保存任务，完整可视化继续操作尚待Phase B。认证失效需要检查本机配置；403/429的全局暂停文件不会因为新项目而解除。请勿为了绕过限制删除暂停状态。

已人工检查官方访问条件、确认允许恢复后，可执行离线命令 `python pilot.py resume-access`。程序独占会话锁、检查服务器等待截止并要求输入“已复核官方条件并恢复”，留下私有恢复审计，再解除暂停；等待未结束或仍有采集进程时拒绝。该命令不读取凭据、不登录、不发送HTTP，后续采集仍须单独授权。

```bash
python -m pytest -q
```

测试默认使用合成fixture和临时目录，不读取真实凭据。数据库、导出、凭据、会话及日志被 `.gitignore` 排除。更详细操作见 `docs/user_guide_zh.md`。撤销应用密码：在Bluesky官方设置的App Passwords中撤销本应用使用的密码，并停止程序后删除本机凭据及会话文件。

## 官方依据

- [搜索接口lexicon](https://github.com/bluesky-social/atproto/blob/main/packages/bsky/lexicons/app/bsky/feed/searchPosts.json)
- [Python SDK会话说明](https://atproto.blue/en/latest/guides/authentication.html)
- [官方频率说明](https://bsky.network/docs/rate-limits/)

搜索分页终止、报告命中数和真实可遍历总量并不等价。结构有效候选也不代表主题相关性已经人工核验。
