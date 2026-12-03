# 数据字典与导出口径

此文档对应当前 SQLite schema 6 和 CSV／XLSX 实现。数据库 `PRAGMA user_version=6`；运行时间用于审计，不能作为帖子发布时间。真实采集数据、凭据、会话和导出不应进入 Git。

## SQLite 表与关系

| 表 | 主键 / 主要列 | 当前语义 |
|---|---|---|
| `project_meta` | `key`, `value` | 预留项目元数据键值表。项目元数据；项目目录隔离。 |
| `config_versions` | `config_id`; `snapshot_json`, `hash` | 白名单配置快照和 SHA-256；相同快照复用版本；无账号密码、代理凭据和会话。 |
| `runs` | `run_id`; `config_id`, `started_at`, `state`, `search_requests`, `reason` | 一次运行；搜索请求数不等于可观测 HTTP 总数。 |
| `keywords` | `keyword_id`; `q` | 稳定关键词 ID 和原始查询。相同 ID 不可改成另一查询。 |
| `tasks` | `task_id`; `run_id`, `keyword_id`, `q`, `since`, `until`, `lang`, `state`, `cursor`, `page_count`, `hits_first`, `hits_last`, `reason`, `execution_state`, `coverage_quality`, `review_priority`, `chain_generation` | 一个运行内的关键词×UTC窗口×语言。原始 opaque cursor 只留在本地数据库／私有备份；导出保留旧列名但脱敏。父子关系和自然日由task_plans/daily_plans关联；原查询边界保留。 |
| `posts` | `post_uri`; `author_did`, `created_at_utc`, `valid`, `text_valid`, `data_json`, `observed_at` | 全库一 URI 一行；结构化全字段置于 `data_json`，常用字段单列索引。`observed_at` 为最新页入库时间。 |
| `post_keyword` | `(post_uri, keyword_id)`; `first_run`, `last_run`, `hit_count` | 全库来源关联。`hit_count` 计首次出现于不同 task 的次数，同 task 重复页不递增；不是原始返回次数。 |
| `post_hits` | `(post_uri, task_id)`; `run_id`, `page_id` | 每帖每任务保留首次来源页。不同窗口/运行有独立 task，因此可追溯；重复页仍在 `page_audit`，不会重复此关联。 |
| `page_audit` | `page_id`; `run_id`, `task_id`, `page_number`, `input_cursor_hash`, `output_cursor_hash`, `fingerprint`, `returned_count`, `task_new`, `global_new`, `hits_total`, `http_status`, `elapsed_seconds`, `observed_at`, `anomaly`, `attempt_id`, `chain_generation`, parse/quarantine counts | 每个成功保存页的审计。cursor 只保存摘要；`task_new` 为任务内首次 URI 数，`global_new` 为全库首次 URI 数，跨词重复正常。 |
| `page_captures`（schema5） | `page_id`，外键指向page_audit；`raw_count`, `captured_at`, `warning_scan_version` | 该页是否确实保存了原始API顺序及扫描警告。raw_count含重复／缺URI；warning_scan_version=1表示已扫描，0表示仅存原始顺序但未扫描。旧页无行，含义未知。 |
| `page_records`（schema5） | `(page_id,record_index)`；`post_uri`, `created_at_raw`, `indexed_at`, `record_json` | 每页0基API返回顺序，一返回位置一行；重复URI及缺URI也保留。原始声明／索引时间不被查询边界或新观测替代。 |
| `page_warnings`（schema5） | `warning_id`；`page_id`, `kind`, `count`, `created_at`, `details_json`，UNIQUE(page_id,kind) | 按页及警告类型聚合事件数与观测时间；details定位原始记录下标、逆序对和跨页来源。警告不作为分页阻断原因。 |
| `page_time_bounds` | `page_id`（外键指向`page_audit`）; `first_created_at`, `last_created_at` | 按返回顺序保存本页首尾可解析声明时间，与页事务同提交。跨页顺序检查及重启恢复读取此不可变边界，不依赖可能被后续观测更新的`posts`。无可解析时间为NULL。 |
| `post_observations` | `observation_id`; `post_uri`, `post_cid`, `observed_at`, `data_json` | 当前合并后的记录发生变化时保留旧数据 JSON/CID；`observed_at` 是旧版本被替换的时间，不是旧版本首次采到时间。不是每次返回的完整观测序列。 |
| `invalid_records` | `record_id`; `page_id`, `data_json` | 缺失 URI 的规范化返回，保留审计，不计入 `posts`。非空但非法 URI 留在 `posts` 并标为无效。 |
| `errors` | `error_id`; `run_id`, `task_id`, `kind`, `created_at` | 脱敏错误分类；不保存请求密码、JWT、响应认证体。 |

SQLite 启用 WAL、外键、5秒 busy timeout。`posts(author_did,created_at_utc)`、`posts(created_at_utc)`、`post_hits(task_id,post_uri)`、`tasks(state,keyword_id)`、`page_audit(run_id,task_id)` 有索引。每页的帖子 UPSERT、来源、页审计、原始记录顺序、捕获标记、警告及下一 cursor 在同一事务提交；异常整页回滚。每个 Store 独立连接，项目锁防并行写入。

schema 1→2迁移只新增`page_time_bounds`表，保留已有研究数据、游标和审计。旧版已提交页面没有可靠的原始首尾顺序，迁移不从最新帖子内容推造边界；从schema 2起确实保存过的页边界可用于跨页顺序检查。未知版本拒绝打开。

schema 3新增：

| 表 | 键 | 语义 |
|---|---|---|
| `daily_plans` | run_id×keyword_id×local_date | 每词自然日计划、UTC边界和根任务。 |
| `task_plans` | task_id | 父任务、自然日、深度、探测来源、规则版本及初始粒度。 |
| `run_control` | run_id | 冻结配置、累计活跃秒数和检查点。配置不含账号秘密。 |
| `request_metrics` | run_id | 探测、分页、逻辑调用、HTTP、登录、刷新、解析、隔离、提交、重试和等待计数。新增指标自schema6埋点起可核验；历史NULL表示未知，不补成0。 |
| `post_run_quality` | post_uri×run_id | 该URI在该研究运行中的结构／文本有效性，避免较晚不同研究区间覆盖旧运行的纳入口径。 |
| `run_events` | event_id | 运行事件及安全详细信息。 |
| `error_details`（schema4） | error_id，外键指向errors | 白名单安全诊断JSON，包括实际阶段、官方安全error code、HTTP、请求类别和可执行说明；errors导出以diagnostic_json附带。 |
| `request_attempts`（schema6） | `attempt_id`; run/task/page/代次/次数、`cursor_hash`、结果、HTTP与安全错误分类 | 一次已登记的搜索请求尝试及可选提交页映射。只保存游标SHA-256，不含原始游标、正文、认证头或异常原文。 |
| `access_waits`（schema6） | `wait_id`; run/task/attempt、reason、deadline、status、outcome | 429或有可信期限的临时服务器等待审计；记录自动授权与次数，不保存秘密。 |
| `quarantine_records`（schema6） | `quarantine_id`; page、页内记录序号、reason、field_path、record_sha256 | 异常记录的脱敏定位和摘要；异常正文片段不写入此表或默认导出。 |

旧v1至v5由Store迁移到当前schema6前创建数据库备份、事务建表、回填能核验的运行质量并校验外键及数据库完整性。schema4给旧错误回填legacy_unknown安全诊断，不推造历史官方错误码；原errors表不改列。导出以只读方式直接兼容旧库，不触发迁移；没有post_run_quality的旧库明确在清单标记`legacy_latest_post_quality`。

schema5仅新增原始页顺序与警告表，不改写旧`page_audit.anomaly`，不从已去重`posts`或`post_hits`补造旧页的原始记录顺序或警告次数。旧页即使有`returned_count`，也不代表已知其中每个返回位置或当时的警告数。旧库中没有page_captures行的页，或warning_scan_version=0的页，不能被统计为“已扫描且0警告”。

schema6保留schema5的页顺序和警告语义；新增请求尝试、等待、隔离记录及窗口质量字段，不从旧页推造缺失统计。旧库以只读方式导出时，新审计文件会标记`unavailable_legacy_schema`，manifest中的历史未知计数为NULL。

`page_records.record_json`保存公开PostView字段及公开record／author／embed，递归移除账号相关viewer状态；它不是包含认证头的HTTP响应字节副本。正常声明／索引时间字符串逐字保留；若时间字段是非字符串，标量列为NULL，原值仍可由record_json核对。原始记录顺序与去重主表分开，同一URI后续更新不会改变已保存页中的记录。新API页即使为空也有raw_count=0的捕获标记，与旧页未知不同。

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
| `minute_bucket_utc` | ISO 时间 / null | UTC 向下取分钟桶；CSV／XLSX均输出。 |
| `indexed_at` | 字符串 / null | 返回 `indexedAt` 原值，索引时间不等于声明发表时间。 |
| `indexed_delta_seconds` | 秒数 / null | 可解析的 indexedAt 减 createdAt；CSV／XLSX均输出。 |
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
| `alt_texts_json` | JSON数组字符串 | record图片／视频的可用alt text，包括recordWithMedia.media；未额外请求或下载媒体。 |
| `reply_parent_cid`, `reply_root_cid` | 字符串 / null | record.reply直接父帖及根帖CID。 |
| `topic_review_status` | 字符串 | 默认`unreviewed`，不把搜索命中自动认定为主题相关性审核通过。 |
| `source_count` | 整数 | 选定run／关键词内的post_hits任务来源数，跨词任务来源可重复；与独立URI数分开。 |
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

## CSV／XLSX 产物与筛选

正式调用：`collector.export.export_project(db_path, output_dir, formats=('csv',), run_id=None, keywords=None, start=None, end=None, valid_only=True, text_only=False, excel_safe=True)`。keywords为稳定keyword_id列表，日期为带时区ISO，半开区间[start,end)。旧`pilot_export.export_csv`命令及签名继续兼容。数据库在同一只读SQLite事务快照中完成所有来源、审计和CSV/XLSX，不对生产库做迁移／写入。文件先写临时目录，成功后发布到全新目标目录，异常清理临时文件，不覆盖已存在输出。

| 输出 | 口径 |
|---|---|
| `posts.csv`／`posts.xlsx` | URI唯一。关键词数组、keyword_count和source_count仅由所选run／关键词来源计算；valid/text_valid按所选run的post_run_quality，跨run选中范围任一运行有效即有效；内容本身为最新公开观测，并非历史内容快照。 |
| `by_keyword/*` | 每个关键词分别CSV／XLSX，一URI一行，加query_keyword。文件名安全化、稳定ID哈希防冲突，清单列映射。跨词相加须再按URI去重。空词集合仍有表头。 |
| `post_keywords` | 每URI×keyword_id一行，含q、first_run、last_run和任务source_count。 |
| `post_hits` | 保留所选帖子具体任务／页／运行来源。 |
| `slice_coverage` | 相交或对所选声明时间记录有贡献的原始查询任务，保持实际查询边界，并关联父子层级。旧`cursor`列保留但非空值写为`[REDACTED]`；另提供`cursor_present`和`cursor_hash`。 |
| `window_quality` | 每个所选任务的严格质量分类；页序、代次、HTTP状态、游标hash链、报告稳定性、实际来源数和隔离数参与分类，不以`complete_reported`状态单独证明耗尽。 |
| `recovery_audit` | 已批准的旧窗/原运行恢复事件及安全证据摘要、旧/新状态和页序；不导出事件JSON原文或原始cursor。 |
| `request_attempts` | 所选任务的搜索尝试、结果、诊断白名单字段和提交页映射；只含`cursor_hash`。 |
| `access_waits` | 所选运行/任务的429及临时等待开始、截止、结束、恢复结果和次数。 |
| `quarantine_summary` | 按任务、页面和隔离分类汇总数量、字段路径及解析计数；不含原始响应片段、正文或认证数据。 |
| `daily_coverage` | 自然日按所选日期范围裁剪，记录计划秒数、已报告核验秒数、是否连续及coverage_unknown／reported_verified；父窗口不重复计入叶覆盖。无日计划明确unknown。研究阶段仅对精确默认研究日期/时区模板附标签。 |
| `keyword_summary` | 按词独立帖子／作者／来源数、跨词重合、任务分页返回数、执行顺序相关global_new净新增、已报告完成窗口。页面统计保留整个相交来源任务，不把它当严格日期内样本量。 |
| `daily_counts`／`daily_keyword_counts` | 实际所选帖子按研究本地日期及各词独立URI分组。跨词总量重新去重，不简单求和；未返回或未覆盖日期不补零。 |
| `page_audit`／`errors` | 所选任务的成功页及安全错误；选中run的task_id为空的认证错误也导出。 |
| `run_summary`／`request_metrics` | 所选运行整体状态和请求计数，不能解释为仅时间过滤子集的请求量。旧库无计数表明确unavailable。 |
| `field_coverage` | 每导出字段非NULL数、总行数和比例；空字符串仍为非NULL。 |
| `time_quality` | 选中独立记录的声明时间／结构质量标记分布。 |
| `manifest.json`／`export_manifest.json` | 同一清单两种兼容名称；快照、数据库及导出schema、过滤器、文件行数／列、SHA256、逐词映射、partial和覆盖／缺失值口径；说明cursor脱敏、v6审计文件及历史未知计数。不含登录秘密。 |

日期过滤基于帖子声明时间，不能只按查询窗口截断来源：查询窗口外但声明时间符合导出范围的记录仍保留全部所选来源。审计的任务区间维持原值，日覆盖按过滤边界裁剪；清单明确两者差异。

游标属于可继续请求的本地运行状态。任何导出文件均不写出原始游标：`slice_coverage.cursor`为兼容保留列，非空值输出`[REDACTED]`；`cursor_present`表示是否存在非空游标，`cursor_hash`为UTF-8字节的SHA-256。页审计、尝试和恢复审计只输出hash或presence。导出创建新目录，不覆写或删除先前的导出副本；分享前应检查先前版本。

`window_quality.csv`按每个任务的保存页元数据调用同一严格分类器；实际数来自`post_hits`中的任务内独立URI计数，隔离数来自隔离审计。它不读取或扫描帖子正文。报告数缺失/变化、页链不连续、游标不一致、异常页和隔离记录会保持未核验/需复核状态。`cursor_exhausted`表示保存证据支持cursor耗尽，不表示平台全量或主题相关性完成。

`request_metrics.csv`保留数据库原列；manifest的`request_counters`给出可映射的来源字段、统计范围、语义和起始schema。`http_calls`是NetworkGate观测请求发送数，含认证/刷新及传输重试；`failed_calls`是收到HTTP错误状态的响应，不含无响应传输失败。没有独立可信来源的`transport_failures`固定为NULL，不从errors总数推算。schema6之前无法重建的解析、隔离、提交、重试和等待指标在manifest以NULL表示；已有历史计数不重置。NULL表示未知或未埋点，不能当作0。请求计数为所选来源运行的整次运行累计，不按关键词或日期过滤拆分。

CSV为UTF-8 BOM，标准csv writer保留换行、引号和Unicode。默认危险公式前缀及原有单引号添加一个单引号，可按规则还原；选择原始CSV时保持原文，适合程序读取。XLSX为openpyxl write-only流式，每个不可信文本单元格强制字符串，即使以`=`起头也不是公式；ISO时间／URI／DID保持字符串，互动NULL和0不混淆。每sheet最多1,048,576行（含表头），超限自动分sheet，各分卷均有表头并记清单。

XLSX单元格超过32,767个UTF-16码元或含XML不可表示字符时，不静默截断：写入`完整值见 long_values.jsonl #编号`，原值无损保存在JSONL（含数据集、行、列定位）并纳入校验清单。正常CSV保留完整长正文。XLSX-only也生成此完整来源JSONL。

`complete_reported`／`empty_reported`表示当前API报告判断，不能保证平台全量；`exhausted_unverified`表示报告缺失或各页计数变化，无法核验；`incomplete`／`partial`／`failed`／`paused_access`不能理解为无帖子。`partitioned`父任务已替换为子计划，不单独导致partial；尚未完成子窗口仍标partial。minute_bucket_utc是衍生分桶，不替代原始时间或保证物理时钟精度。

## 分页时间顺序诊断

新页面的声明时间逆序、关键字段缺失／无效及查询／研究边界异常保存在`page_warnings`，不写成新的`page_audit.anomaly`，不会仅因此停止正常cursor分页、拆分窗口或将任务改成incomplete。API返回顺序始终保留，不按createdAt重新排序。结构无效或研究区间外的记录仍按原有valid口径判断，警告本身不修改纳入标记。

| kind | count及定位含义 |
|---|---|
| `nonmonotonic_declared_time` | 本页相邻可解析声明时间之间，后者比前者晚的对数；跳过不可解析时间，details.pairs保存0基位置对。 |
| `nonmonotonic_declared_time_across_pages` | 最近已保存的可解析页末时间早于新页首个可解析时间时计1；details记录新页位置及previous_page_id。 |
| `missing_time`／`invalid_time` | 本页声明时间缺失／不可解析的返回记录数。 |
| `missing_indexed_at`／`invalid_indexed_at` | 本页索引时间缺失／不可解析的返回记录数。 |
| `invalid_uri`／`invalid_author`／`unreadable_record` | 对应结构质量问题的返回记录数，使用原有规范化质量标记。 |
| `outside_query`／`outside_study` | 声明时间在查询窗口／全局研究窗口外的返回记录数，两种边界分开判断。 |
| `malformed_optional_fields` | 无法正常规范化的返回记录数；原始公开记录仍保存在原位置。 |

每页同kind一条，count可以大于1；created_at是这批警告随页面保存的UTC观测时间，不能当作帖子发表时间。同一返回位置可同时触发多种警告，因此各kind计数之和不是独立帖子数，也不是独立异常记录数。已扫描页没有某kind才可视为该kind为0；未扫描旧页的计数保持未知。

声明时间排序诊断使用“UTC整秒＋完整小数部分”精确键，去除小数尾零使`.1`与`.100`等价；offset等价、不同小数位以及同一微秒内的纳秒递增均可正确审计。原始字段、页边界仍保留全部小数位，重启后跨页比较同样适用。此精确键仅用于声明时间顺序；研究纳入／查询边界及indexed_delta_seconds仍沿用datetime计算的微秒精度。任何精度字段都不表示真实物理时钟达到相应准确度。

分页阻断与警告独立：重复cursor、重复页指纹、空页仍有cursor及连续两页task_new=0等仍随可保存的页面写入对应anomaly并停止该窗口；无法识别的响应结构则保持failed，不伪造可解析页审计。分页异常与声明时间警告同时出现时，保留警告和原始页，但由分页异常优先决定任务状态。连续无新增按本任务独立URI计算，含缺URI页；其计数由page_audit恢复，跨探测／分页调用和重启有效，不拿全项目跨关键词重合误判。

旧`page_audit.anomaly=nonmonotonic_declared_time`或`nonmonotonic_declared_time_across_pages`仍原样保留，迁移不会静默继续。只有针对指定旧任务／末页、通过证据一致性检查并记录明确人工核验，才可解除这一历史误阻断；不能借此放行真实分页异常、访问限制或覆盖差异。恢复后有cursor按原cursor继续，无cursor本地完成计数判定，不重新请求已经提交的最终页。
