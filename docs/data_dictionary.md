# Phase A 数据字典

此文档对应当前预实验 SQLite schema 2 和 CSV 实现，不表示任务书的完整 P0 已实现。数据库 `PRAGMA user_version=2`；运行时间用于审计，不能作为帖子发布时间。真实采集数据、凭据、会话和导出不应进入 Git。

## SQLite 表与关系

| 表 | 主键 / 主要列 | 当前语义 |
|---|---|---|
| `project_meta` | `key`, `value` | 预留项目元数据键值表。Phase A 未实现完整项目管理。 |
| `config_versions` | `config_id`; `snapshot_json`, `hash` | 白名单配置快照和 SHA-256；相同快照复用版本；无账号密码、代理凭据和会话。 |
| `runs` | `run_id`; `config_id`, `started_at`, `state`, `search_requests`, `reason` | 一次运行；搜索请求数不等于可观测 HTTP 总数。 |
| `keywords` | `keyword_id`; `q` | 稳定关键词 ID 和原始查询。相同 ID 不可改成另一查询。 |
| `tasks` | `task_id`; `run_id`, `keyword_id`, `q`, `since`, `until`, `lang`, `state`, `cursor`, `page_count`, `hits_first`, `hits_last`, `reason` | 一个运行内的关键词×UTC窗口×语言。保存服务端原始 opaque cursor；不从时间推算。当前 schema 未拆分逻辑/实际查询窗口或父子任务。 |
| `posts` | `post_uri`; `author_did`, `created_at_utc`, `valid`, `text_valid`, `data_json`, `observed_at` | 全库一 URI 一行；结构化全字段置于 `data_json`，常用字段单列索引。`observed_at` 为最新页入库时间。 |
| `post_keyword` | `(post_uri, keyword_id)`; `first_run`, `last_run`, `hit_count` | 全库来源关联。`hit_count` 计首次出现于不同 task 的次数，同 task 重复页不递增；不是原始返回次数。 |
| `post_hits` | `(post_uri, task_id)`; `run_id`, `page_id` | 每帖每任务保留首次来源页。不同窗口/运行有独立 task，因此可追溯；重复页仍在 `page_audit`，不会重复此关联。 |
| `page_audit` | `page_id`; `run_id`, `task_id`, `page_number`, `input_cursor_hash`, `output_cursor_hash`, `fingerprint`, `returned_count`, `task_new`, `global_new`, `hits_total`, `http_status`, `elapsed_seconds`, `observed_at`, `anomaly` | 每个成功保存页的审计。cursor 只输出摘要；`task_new` 为任务内首次 URI 数，`global_new` 为全库首次 URI 数，跨词重复正常。 |
| `page_time_bounds` | `page_id`（外键指向`page_audit`）; `first_created_at`, `last_created_at` | 按返回顺序保存本页首尾可解析声明时间，与页事务同提交。跨页顺序检查及重启恢复读取此不可变边界，不依赖可能被后续观测更新的`posts`。无可解析时间为NULL。 |
| `post_observations` | `observation_id`; `post_uri`, `post_cid`, `observed_at`, `data_json` | 当前合并后的记录发生变化时保留旧数据 JSON/CID；`observed_at` 是旧版本被替换的时间，不是旧版本首次采到时间。不是每次返回的完整观测序列。 |
| `invalid_records` | `record_id`; `page_id`, `data_json` | 缺失 URI 的规范化返回，保留审计，不计入 `posts`。非空但非法 URI 留在 `posts` 并标为无效。 |
| `errors` | `error_id`; `run_id`, `task_id`, `kind`, `created_at` | 脱敏错误分类；不保存请求密码、JWT、响应认证体。 |

SQLite 启用 WAL、外键、5秒 busy timeout。`posts(author_did,created_at_utc)`、`posts(created_at_utc)`、`post_hits(task_id,post_uri)`、`tasks(state,keyword_id)`、`page_audit(run_id,task_id)` 有索引。每页的帖子 UPSERT、来源、页审计及下一 cursor 在同一事务提交；异常整页回滚。每个 Store 独立连接，项目锁防并行写入。

schema 1→2迁移只新增`page_time_bounds`表，保留已有研究数据、游标和审计。旧版已提交页面没有可靠的原始首尾顺序，迁移不从最新帖子内容推造边界；只有schema 2新保存的页面参与跨页顺序检查。未知版本拒绝打开。

## 帖子字段（`posts.data_json` 与 CSV）

未返回的可选标量为 `null`，CSV 为缺失空字段；互动数 `0` 保持 `0`。JSON 数组字段为字符串 `[]` 表示没有观测到相应项；不能推断平台从未存在此项。CSV 本身不能区分空字符串和 NULL，需结合质量标记及 SQLite JSON 判断。

| 字段 | 类型 | 语义 |
|---|---|---|
| `post_uri` | 字符串 | 主键；合法格式 `at://<did>/app.bsky.feed.post/<rkey>`。 |
| `post_cid` | 字符串 / null | 返回内容版本 CID。 |
| `post_url` | 字符串 / null | 根据合法 URI 派生的 Bluesky 原文链接。 |
| `text` | 字符串 / null | 原始正文，保留 Unicode、表情、换行和空正文；不可读则 null。 |
| `created_at_raw` | 字符串 / null | `record.createdAt` 原值，完整保留声明时间精度。 |
| `created_at_utc` | ISO 时间 / null | 声明时间转换 UTC；不以 indexedAt 替代。 |
| `created_at_local` | ISO 时间 / null | 转换至配置时区，保留 offset。 |
| `minute_bucket_utc` | ISO 时间 / null | UTC 向下取分钟桶；当前保存在 JSON，Phase A 主表 CSV 未输出此列。 |
| `indexed_at` | 字符串 / null | 返回 `indexedAt` 原值，索引时间不等于声明发表时间。 |
| `indexed_delta_seconds` | 秒数 / null | 可解析的 indexedAt 减 createdAt；当前保存在 JSON，Phase A 主表 CSV 未输出此列。 |
| `time_quality` | 字符串 | `ok` 或逗号分隔质量标记，包含结构问题而不限于时间问题，见下表。 |
| `author_did` | 字符串 / null | 作者 DID，作者关联以此为准。 |
| `author_handle`, `author_display_name` | 字符串 / null | 采到时公开作者快照，可能变更。 |
| `author_created_at` | 字符串 / null | 搜索返回作者对象中的创建时间，可缺失。 |
| `author_labels_json` | JSON 数组字符串 | 搜索返回的公开作者标签。 |
| `like_count`, `reply_count`, `repost_count`, `quote_count` | 整数 / null | 当前观测计数，非选举时历史值。repostCount 不是逐条转发关系。 |
| `langs_json` | JSON 数组字符串 | record 声明语言；默认不据此预先排除其他语言。 |
| `hashtags_json` | JSON 数组字符串 | `{source,tag}` 对象；source 为 `facet` / `record` / `text`。当前保留来源重复，未跨来源统一去重；正文提取是简单 `#` 后非空白解析，可能含标点。 |
| `urls_json` | JSON 数组字符串 | facet link 与外链卡片原始 URL，按完全相同字符串去重，未做 URL 规范化。 |
| `mentions_json` | JSON 数组字符串 | facet mention DID，按完全相同字符串去重。 |
| `is_reply` | 布尔 | record.reply 是否存在。 |
| `reply_parent_uri`, `reply_root_uri` | 字符串 / null | 直接父帖 / 回复根帖 URI。 |
| `reply_parent_did` | 字符串 / null | 从合法父 URI 派生 DID。 |
| `is_quote` | 布尔 | 是否存在引用 URI。 |
| `quote_uri`, `quote_author_did` | 字符串 / null | 引用 URI 与从合法 URI 派生 DID，支持 recordWithMedia。 |
| `has_media` | 布尔 | 当前根据 record embed 类型判断图片、视频或 recordWithMedia；不下载媒体。 |
| `embed_type` | 字符串 / null | record.embed 的原始 `$type`。 |
| `valid` | 0 / 1 | URI、作者、正文记录、声明时间均可读且声明时间在全局研究 `[start,end)` 内。空正文可为结构有效。 |
| `text_valid` | 0 / 1 | `valid=1` 且正文去除首尾空白后非空；不代表主题相关性已审核。 |
| `keyword_ids_json` | JSON 数组字符串 | 导出时按选定运行从 `post_hits` 计算的稳定关键词 ID。 |
| `matched_keywords_json` | JSON 数组字符串 | 对应原始查询 q；搜索命中不保证正文包含字面关键词。 |
| `keyword_count` | 整数 | 所选导出来源范围内独立关键词数。 |
| `query_keyword` | 字符串 | 仅逐关键词 CSV 存在，表示本文件对应 q。 |

布尔字段在 JSON 是 true/false，经当前 CSV writer 输出 `True`/`False`；质量计数字段是 0/1。多关键词 CSV 中同帖可出现多次，跨文件汇总必须按 URI 去重。

## 质量标记与纳入口径

| 标记 | 含义 |
|---|---|
| `invalid_uri` | URI 不符合支持的帖子 URI 格式。 |
| `invalid_author` | 作者 DID 缺失或格式非法。 |
| `unreadable_record` | 正文字段不是字符串或缺失。空字符串本身不触发此标记。 |
| `missing_time` | createdAt 缺失。 |
| `invalid_time` | createdAt 不可解析或没有时区。 |
| `outside_study` | 声明时间在全局研究区间外，上界排除。 |

返回窗口外但全局研究窗口内的帖子仍可纳入。结构有效数是研究候选数，未做主题相关性或账号异常行为人工审核。`createdAt` 是客户端声明时间；保留毫秒不表示物理时钟准确到毫秒。

相同 URI 再次出现时，以新记录的非 null 值合并旧值；缺失可选标量不清空旧值。非空计数按当前观测覆盖，允许下降，不取最大值。数组/布尔/质量标记反映当前规范化结果；空数组也会覆盖旧值。可变字段是最新观测，运行过滤只限定来源，不能重建该运行历史内容快照。

## CSV 产物与状态解释

Phase A 实现 `posts.csv`（全局独立）、`by_keyword/*.csv`（逐词）、`post_keywords.csv`（来源长表）、`slice_coverage.csv`、`page_audit.csv`、`run_summary.csv`、`errors.csv` 和 `export_manifest.json`。当前未实现 XLSX、字段覆盖、每日/每分钟聚合、资料补采和完整项目管理；不能将离线 CSV 验收当作完整 P0 验收。

默认 UTF-8 BOM。面向 Excel 的防护会对危险公式前缀、控制字符前缀和原始首字符单引号添加一个单引号；原始研究 CSV 可选择关闭，清单记载防护规则。字段时间保持字符串。主表与关联表来自同一只读 SQLite 快照，输出目录通过临时目录原子完成，不覆盖现有目录。

`complete_reported` / `empty_reported` 仅表示返回分页与可用报告计数的当前判断，不是平台全量保证；`exhausted_unverified` 表示无报告计数可核验；`incomplete`、`partial`、`failed`、`paused_access` 不能解读为没有帖子。空白统计不能补为零。源表 `tasks.cursor` 属于服务端 opaque 分页状态，不应作研究字段解析。

## 分页时间顺序诊断

`page_audit.anomaly=nonmonotonic_declared_time`表示页内声明时间出现逆序；`nonmonotonic_declared_time_across_pages`表示上一已保存页面的最后可解析声明时间早于新页首个可解析声明时间。页面和来源照常保存，任务标记`incomplete`并停止该窗口。恢复使用`page_time_bounds`重新建立前页边界。服务端排序依据sortAt，可能与createdAt不同，因此这些是声明时间质量诊断，不表示帖子无效或平台数据错误。
