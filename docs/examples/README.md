# 合成导出示例

`synthetic_export/`完全由本地fixture生成：3独立URI、4关键词来源、2页；CSV及XLSX来自同一SQLite快照。没有真实平台请求、用户凭据、真实账号或真实研究样本。正文含中文、表情、换行、引号和公式前缀，用来检查文件保真与Excel安全。

`manifest.json`列出筛选、列、行数、校验值及逐词文件映射。所有topic_review_status均为unreviewed；示例没有自然日计划，所以daily_coverage明确标记coverage_unknown，不能解释为完整研究覆盖。
