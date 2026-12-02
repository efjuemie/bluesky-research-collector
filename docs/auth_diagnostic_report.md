# 第二阶段认证诊断与专项试采

本报告区分用户历史故障、离线修复验证和开发时意外联网。真实账号认证尚未重新验收，不能把新增Mock测试通过称为真实认证已恢复。

## 历史两次故障对照

主代理本轮直接核对了两个指定的脱敏历史报告：

| 报告 | 安全错误类型 | 登录HTTP | 搜索HTTP | 可确定的结论 |
| --- | --- | ---: | ---: | --- |
| `projects/phase-a-test/20261202T080003842219Z/pilot_report.json` | `authentication_401` | 1 | 0 | 创建会话阶段收到401，未进入搜索 |
| `projects/phase-a-test/20261202T081350380311Z/pilot_report.json` | `authentication_401` | 1 | 0 | 第二次也在创建会话阶段收到401，未进入搜索 |

历史报告没有保存足够的官方错误码来区分App Password失效、输入、Handle格式或其他账号认证要求。**确定的服务器故障现象是createSession 401；真实根因尚未确定。** 不以第一次错误替代第二次检查，不断言用户密码错误。未改动用户现存私有文件，没有使用用户真实凭据进行新测试。


主代理另按T0明确要求做了一次只读本地字段自检，仅输出布尔：必要字段齐全、Handle已规范、App Password字段非空、service_url为允许的官方地址，全部为true；凭据文件权限0600，目前无session。未打印或发送秘密。因而不能把历史401归因为当前Handle多余@或当前空字段；字段存在不证明密码有效，也不能重建历史输入状态。此次有明确授权的离线检查与意外合成代理测试完全分开。

已确认的软件问题包括：终端此前只显示CollectorError；Handle只去首尾空白、未移除前缀@；`--configure`在验证前覆盖原凭据并清除旧会话；安全错误包装丢失发生阶段和可安全识别的官方代码。这些问题已用离线测试复现并增量修复，不能证明它们就是历史401的实际原因。

## 变更与安全边界

- `CollectorError.diagnostic`给出stage、safe_error_kind、HTTP状态、白名单官方error code、请求类别、host/path、是否允许重试和中文本地操作说明。未知代码置空，服务端message、SDK异常原文、body、headers和JWT不进入报告或终端。
- 登录区分`auth_create_session`、`auth_restore_session`和`search`。401不自动重试密码、无效会话不自动createSession；失败登录不进入search。网络错误尽可能按类型链区分DNS、TLS、代理、超时。
- Handle去首尾空白与一个前导@，拒绝空值、URL及非法字符；密码不擅自修剪，空值或全空白直接拒绝。
- `--configure`及UI安全更新接口先用候选凭据验证创建会话，成功后才在会话独占锁内保存候选凭据／会话；认证失败保持原配置与旧session不变。账号或密码显式更新不复用旧会话。两份私有文件各自原子写入，磁盘写入失败仍需要本地检查文件状态，不宣称跨文件事务。
- 沿用实际SDK0.0.75支持的Request/httpx参数、代理和证书检查。密码请求仍严格限制官方HTTPS createSession精确目标，307/308保护未弱化；合法refresh/search PDS行为保留。
- 403／429／明确challenge跨项目、跨重启保持暂停。临时502/503/504携明确等待头时也持久保存`server_retry_wait`；仅此临时等待到期可自动解除，403/429/challenge仍须显式人工恢复。长有限Retry-After不截短；NaN/Inf等无效值不转换成无限等待。发送前及限速等待结束后重新检查全局暂停。

## 实际可执行入口

默认离线诊断不登录、不联网，不打开credentials/session读取值，只核查存在与权限，读取脱敏历史报告和不含账号秘密的访问暂停状态：

```bash
.venv/bin/python pilot.py diagnose
```

字段是否齐全、App Password是否为空在显式真实登录／候选配置验证时检查，不在默认离线诊断中读取密码。锁文件存在不能证明锁正在被占用；实际启动时以OS独占锁结果为准。

真实A1仍需用户在本机明确输入授权词、使用正常访问条件；候选密码在本机隐藏输入，不写命令行：

```bash
.venv/bin/python pilot.py --stage A1 --configure --proxy-mode manual --proxy-url http://127.0.0.1:7890
```

近万条专项先离线展示单个明确窗口与预算。默认T3为历史一小时窗口，先确认普通分页行为；不会自动扩展到更大窗口、不会自动把9999升级为可靠阈值：

```bash
.venv/bin/python pilot.py --stage T3 --max-requests 150 --plan
```

只有研究者已复核A1–A5、访问条件允许，才显式执行；每次仍需输入授权词：

```bash
.venv/bin/python pilot.py --stage T3 --prior-stages-reviewed --max-requests 150 --max-minutes 15 --proxy-mode manual --proxy-url http://127.0.0.1:7890
```

需验证更高报告量时，另行用`--key-start`、`--key-end`指定研究期内一个窗口，先`--plan`审阅再单次授权。T3报告保留每页hitsTotal、HTTP状态、页数、独立数、游标终态、原始计划、重复率、耗时和停止原因。10000疑似饱和结果不认定可靠；即使正常结束，`validated_max_hits`仍为空，等研究者复核真实证据，不修改正式配置。

## 离线验证与意外请求披露

认证专项测试：

```bash
.venv/bin/python -m pytest tests/test_auth_diagnostics.py -q
```

新增32项测试验证401阶段／代码白名单／脱敏、Handle、空凭据、候选失败保留旧文件、代理参数、无效会话不自动重登、锁释放、长等待重启恢复、真实SDK刷新401标记auth_refresh、T3受控报告、终端中文诊断及恢复session刷新401经worker持久化后仍进入CLI报告等。原有86项保留；schema增量导致的旧迁移版本断言由持久化负责代理同步。完整最终数量以项目统一回归结果为准。

开发中发生一次隔离失误：代理参数测试将MockTransport与`proxy=http://127.0.0.1:7890`同时传给httpx，代理mount覆盖顶层MockTransport，实际发出**1次createSession，收到401，搜索0次**。使用的账号和密码全部是测试临时目录中的合成fixture，未读取或发送用户凭据、session或JWT，未执行真实数据采集。此请求属于意外外发，不能记成Mock请求或真实认证成功。

发现后已向主代理报告并由主代理告知用户。测试factory先记录代理参数供断言，再移除代理和环境代理、强制MockTransport；全库`tests/conftest.py`默认阻断socket.connect和connect_ex，连127.0.0.1代理也阻断。只有测试显式申请其临时本地服务器端口才允许该精确loopback端口，不会全局放开本机网络。新增回归故意重建proxy mount覆盖场景，确认底层socket被阻止、无法发送请求。

本轮受控真实A1/T3执行次数为0；意外合成认证请求为1；新增真实有效候选为0。真实账号认证恢复、近万条可靠分页、50,000真实研究样本及全研究期覆盖均**待用户授权后的实测**。
