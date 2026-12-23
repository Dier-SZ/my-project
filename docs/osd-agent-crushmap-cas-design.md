# OSD Agent 使用 prior_version 提交 CRUSH Map 的改造方案

**状态**　设计提案，待目标 Ceph 构建和隔离集群验证。Agent 源码基线为 `unified-cache-management@4d103cf63813`。下文以 Ceph 上游 `main` 的行为为参考，部署时以现场版本为准。

## 1. 目标和适用范围

将一次 Root 创建、Rule 创建和多个 OSD 的位置变更合并成一次带版本条件的 CRUSH Map 写入。每个 OSD Agent 可以并行计算候选图。MON 只接受基于当前版本的变更，后提交者遇到冲突时从最新图重新计算。方案复用现有 `MonClient`，无需修改 `ceph-mon`，也无需引入 etcd 或 RADOS 锁池。

**决策边界**　如果要求从创建 Root 到创建 Ceph Pool 期间都不能插入其他 Agent 的写操作，应将这段完整流程交给同一管理进程串行执行，并收敛其他写入口。本文的版本条件只保护 CRUSH Map。即使所有 Agent 都遵守协议，Pool 命令仍可以在两次提交之间执行。

| 业务需求 | 本方案提供的保证 | 还需处理的事项 |
| --- | --- | --- |
| 同一次创建的 Root、Rule 和成员一起可见 | 一张候选图一次提交，其他读者可见旧图或新图 | 各 Agent 本地视图接收新版本的时间可能不同 |
| 两个 Agent 从同一版本修改不同 Root | 过期且内容不同的候选图会被拒绝 | 后提交者重新读取、校验和生成候选图 |
| 两个 Agent 迁移同一个 OSD | 防止旧整图覆盖新整图 | 必须保留首次观察到的归属，防止重试改变业务意图 |
| Rule 与绑定它的 Pool 同时创建或删除 | 各条命令独立生效 | 单写入口或独立业务协调，失败后核对实际依赖 |
| 外部工具无条件替换整图 | 无法阻止持有权限的调用方绕过版本条件 | 限制整图写权限并审计运维脚本 |

## 2. 现有路径与改动位置

[当前 OSD Agent](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/src/KVOSDAgent.cc#L852) 使用单实例的任务队列。一个任务内部的 `mon_command_sync()` 调用按顺序执行，不同 DPU 的任务可以交错。MON 从一次请求解析出一个命令映射和一个 `prefix`，把多个 JSON 字符串放进 `vector<string>` 无法得到批量事务。[Monitor 命令分发](https://github.com/ceph/ceph/blob/main/src/mon/Monitor.cc#L3393)

例如，A 刚创建空的 A-root，B 完成 B-root 的 OSD 迁移后扫描全局空 Root。此时 B 可能把 A-root 当作冗余资源删除。若 B 在扫描后、删除前又遇到新建的关联 Pool，影响还会扩大。将 A 的操作合并提交可消除这个中间状态，但合法的空 Root 和故障遗留资源仍然存在，必须同时约束清理范围。

| 源码入口 | 现有行为 | 改造要求 |
| --- | --- | --- |
| [创建 Root](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/src/KVOSDAgent.cc#L852) | 分别调用 `add-bucket`、`rule create-simple`、`moveOsd` | 在独立候选图上执行全部步骤，验证通过后写一次 |
| [移动 OSD](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/src/KVOSDAgent.cc#L2310) | 逐个 remove、add，最后触发全局清理 | 对整批成员先校验，再修改候选图。单个失败丢弃整批候选图 |
| [删除 Root](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/src/KVOSDAgent.cc#L974) | 成员不属于目标时只记警告，随后仍按名称移除 | 发现归属冲突立即停止。仅移除授权的成员或关联 |
| [独立移除 OSD](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/src/KVOSDAgent.cc#L1304) | 按本 Agent 的 OSD ID 发送 `osd crush rm` | 走同一版本检查路径，固定原始位置和设备身份 |
| [空 Root 清理](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/src/KVOSDAgent.cc#L2465) | 扫描除 default 外的空 Root，沿引用删除 Pool、Rule、Root | 从创建路径移除全局自动删除。回收改为独立、显式指定目标的任务 |
| [Pool 创建](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/src/KVOSDAgent.cc#L1173)、[Pool 删除](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/src/KVOSDAgent.cc#L1248)、[OSD out](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/src/KVOSDAgent.cc#L1286) | 单独发送 MON 命令 | 保持独立，按第 7 节处理依赖和部分成功 |
| [空 Root 查询](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/src/KVOSDAgent.cc#L1335) | 查询 `osd ls-tree` | 保留现有查询语义。执行删除时检查候选图的直接子项，包含空子桶 |

## 3. 版本协议与并发推演

### 3.1 两次请求的输入输出

| 阶段 | 命令 JSON | 数据和状态 |
| --- | --- | --- |
| 读基线 | `{"prefix":"osd getcrushmap"}` | `outbl` 返回二进制图，`outs` 返回同一快照的十进制 CRUSH 版本 |
| 条件写入 | `{"prefix":"osd setcrushmap","prior_version":100}` | `inbl` 传入完整二进制候选图。100 为示例，实际取本轮基线版本。保留返回码和状态文本 |

MON 在同一读取分支编码图并返回版本。Agent 要将两者作为一个不可拆分的快照传递。禁止先取图、再单独读取最新版本拼装请求。OSDMap epoch 还会随其他状态变化，不能代替 `crush_version`。[读取实现](https://github.com/ceph/ceph/blob/main/src/mon/OSDMonitor.cc#L5780) · [MonClient 回调](https://github.com/ceph/ceph/blob/main/src/mon/MonClient.cc)

上游 MON 发现存在待提交的 CRUSH 变更时先等待，随后解码候选图并检查 `prior_version`。版本不匹配且内容不符合重复提交条件时，返回 `-EPERM` 和版本差异说明。若请求版本恰好落后一版，且按相同特性编码后内容与现图一致，MON 可能按重发返回成功。通过版本检查后还需通过特性、Rule 和集群配置要求的校验。[条件写入实现](https://github.com/ceph/ceph/blob/main/src/mon/OSDMonitor.cc#L12535)

### 3.2 两个 Agent 修改不同 Root

```mermaid
sequenceDiagram
    participant A as Agent A
    participant M as Ceph MON
    participant B as Agent B
    A->>M: getcrushmap
    M-->>A: V100
    B->>M: getcrushmap
    M-->>B: V100
    Note over A: 本地加入 A-root、A-rule、osd.1
    Note over B: 本地加入 B-root、B-rule、osd.2
    A->>M: setcrushmap 基于 V100
    M-->>A: 成功，当前 V101
    B->>M: setcrushmap 基于 V100
    M-->>B: 版本冲突
    B->>M: getcrushmap
    M-->>B: V101，已含 A 的变更
    Note over B: 复核 osd.2 归属，重新分配空闲 ID
    B->>M: 在 V101 上加入 B 的变更
    M-->>B: 成功，当前 V102
```

在没有其他写入的例子中，V102 同时包含两个 Root。B 必须丢弃第一次分配的桶 ID、Rule ID 和二进制数据。两次本地计算可能选中相同的空闲 ID。**只把旧请求的版本从 100 改为 101 再发送，会合法地覆盖 A 的结果。**

### 3.3 两个 Agent 争用同一 OSD

假设 V100 中 `osd.7` 位于 S-root，A 要移到 A-root，B 要移到 B-root。A 成功后 B 在 V101 看到 `osd.7` 已经位于 A-root。B 若直接按“移到 B-root”重算，版本检查会允许这次新请求。为此，把“从 S-root 移出”作为整个操作的固定前提，B 返回归属冲突，由业务方决定是否重新发起迁移。

| 最新状态 | 本次处理 |
| --- | --- |
| 原设备已在预期目标，Rule 和全部目标条件吻合 | 视为目标已满足，跳过写入 |
| 原设备仍在预期来源，其他对象发生无关变更 | 允许基于新图重算 |
| 来源变成第三个 Root、出现多父关联或同名对象身份变化 | 拒绝自动迁移，不删除任何关联 |
| 读取不到设备身份或依赖信息 | 区分查询失败与确认不存在，查询失败时停止写入 |

当前 [C 接口](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/include/KVAgent.h#L92) 只传入 KV Pool 名和 OSD ID 列表。第一阶段在同一次异步任务内固定首轮前提，保护范围从第一次读取开始。如果还要防止排队期间或跨进程重试时改变意图，调用方需提供预期来源、设备 UUID 或资源代次，并为操作保留稳定标识。仅凭名称和可复用的数字 ID 无法识别删除后按原名、原 ID 重建的全部情况。

## 4. Agent 内部实现

### 4.1 保持调用方接口稳定

沿用 [异步入队和参数拷贝](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/src/KVOSDAgent.cc#L1379) 及 [单实例 worker](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/src/KVOSDAgent.cc#L1529)。对成功入队的每个请求只回调一次，所有内部重算都在同一任务内完成。入队失败直接返回错误。禁止在 worker 内再次调用异步入口并等待同一队列。

建议将下列职责分开，名称为拟议的内部接口。首版可以保留在 Agent 内部，纯图修改逻辑单独测试。

| 职责 | 输入 | 输出与约束 |
| --- | --- | --- |
| `FetchCrushSnapshot` | 当前 Agent 的已认证连接 | 同一响应的版本和原始字节，关联 FSID。读取失败时禁止构造空白图 |
| `CapturePreconditions` | 初始图、业务请求、OSD 身份及必要的依赖查询 | 一次冻结来源、预期对象、允许改变的关系。首轮缺失也要记录 |
| `BuildCandidate` | 本轮快照、固定前提、业务意图 | 独立的候选图、变更摘要，或“已满足”“业务冲突”。不发 MON 写命令 |
| `CommitCrushSnapshot` | 与本轮快照绑定的版本和候选字节 | 成功、明确版本冲突、明确拒绝、结果未知。保存原始错误信息 |
| `ApplyCrushMutation` | 创建、移除或删除任务 | 驱动有界重试并汇总最终结果 |

### 4.2 扩展 MON 命令封装

当前 [mon_command_sync](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/src/KVOSDAgent.cc#L2261) 在函数内部创建空 `inbl`。保留已有三参数入口，让它转发空输入给四参数实现。新实现把输入缓冲区移交给 `start_mon_command`，并为每轮调用分配新的输出对象。

```cpp
// 建议的重载签名。原三参数接口继续服务现有无负载命令。
int32_t mon_command_sync(std::vector<std::string> cmd,
                         ceph::bufferlist inbl,
                         ceph::bufferlist* outbl,
                         std::string* outs);
```

- 读取版本时去除首尾空白，以十进制完整解析，检查空值、负值、溢出、非法尾缀和现场类型范围。区分合法数值 0 与解析失败。任何解析失败都终止本轮，禁止省略版本后重发。
- 使用 Ceph 的二进制解码器构造本轮私有 `CrushWrapper`，校验异常和输入完整性。避免原地修改 Dispatcher 共享的 `OSDMap` 或浅拷贝其内部指针。构造写命令时让 `prior_version` 保持 JSON 整数类型。
- 获取连接快照时短暂持有 `state_lock`，网络等待、退避和用户回调期间释放。每轮重查停止标志和目标集群身份。若 Agent 重建后无法确认是原 FSID，停止本次任务。
- [SyncContext](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/src/KVOSDAgent.cc#L2236) 当前引用栈上的同步对象和结果，等待使用 `cv.wait`。重试次数上限不能限制单次阻塞时间。若增加超时，先把回调、输出缓冲区和同步状态改为共享生命周期，处理迟到回调，禁止仅将等待改成 `wait_for` 后直接返回。

### 4.3 保持编码和拓扑语义

使用目标版本的 [CrushWrapper](https://github.com/ceph/ceph/blob/main/src/crush/CrushWrapper.h) 作为适配层。按实际头文件和 [Agent 链接配置](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/CMakeLists.txt#L99) 编译、链接最小读改写程序，确认 `libceph-common.so.2` 导出所需符号。以下方法是上游候选接口，不能据此假定现场库可直接链接。

| 步骤 | 候选接口或数据 | 必须验证的行为 |
| --- | --- | --- |
| 解码和编码 | `decode`、`encode` | 与目标集群的特性兼容，解码、无修改重编码、再次解码后语义相同 |
| 创建桶 | `add_bucket`、名称和类型映射 | 正确解析 root 类型，使用现场默认算法和散列设置，检查同名冲突 |
| 创建 Rule | `add_simple_rule` | 校验 TAKE 指向、选择方式、故障域和规则类型，按当前图分配空闲 ID |
| 添加或迁移 OSD | `insert_item`、`create_or_move_item` 等 | 核实权重和位置变更差异，避免多父关联意外丢失，更新父级统计 |
| 删除 | `remove_rule`、受限范围的成员移除 | 通用 `remove_item` 可能移除多处关联。只对已验证的单归属对象使用全局移除 |
| 输出前检查 | 类型、名称、Rule 步骤、成员关系、权重和辅助结构 | 按现场版本要求完成索引整理、设备类影子树更新及一致性校验 |

MON 的读取路径按 quorum 特性编码，整图写入路径会保留通过校验的输入数据。不能直接套用 Agent 发送 OSDMap 时的全特性掩码，也不能把默认特性设为 0。先在支持的 Ceph 版本上确定兼容编码策略，验证原有 tunables、设备类、选择参数、权重集和无关规则完整保留。遇到无法保真的特性，拒绝整图写入。[MON 校验与写入](https://github.com/ceph/ceph/blob/main/src/mon/OSDMonitor.cc#L12579)

## 5. 本地变更规则

### 5.1 创建 Root、Rule 和添加成员

1. 校验 KV Pool 名、列表长度、重复 ID 和 OSD 是否已注册。保留现有 `osd ls` 或等效查询。需要判断身份复用时补充读取 OSD UUID。注册状态来自 OSDMap，其变化不一定触发 CRUSH 版本变化。
2. 沿用 [名称生成规则](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/src/KVOSDAgent.cc#L89)。例如 KV Pool 为 `alpha`，命名空间为 `ns1`，对应 `alpha-root`、`alpha-rule` 和 `alpha-ns1-5-pool`。数字 5 是 KV Pool 名的字节数。客户端依赖该名称和 Rule 的 TAKE 步骤解析命名空间成员。[客户端解析](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/src/KVOSDClientAgent.cc#L375)
3. Root 不存在时创建。已存在时校验桶类型和归属。Rule 不存在时按现有语义建立，存在时检查完整规则，不能仅凭名称认定幂等。已有合法成员保留，输入列表按添加或迁移意图处理，禁止把未列出的成员一律删除。
4. 现有 [Rule 创建](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/src/KVOSDAgent.cc#L925) 指定 `host`，上游默认使用 `firstn` 和 replicated 类型。现有 [成员查询](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/src/KVOSDAgent.cc#L2291) 假定代理 OSD 直接挂在 Root 下。首版保持既有规则，分别验证客户端成员解析和实际 CRUSH 放置结果。如集群需要按 host 放置且树中没有 host 层，应单独评审拓扑调整。[上游 Rule 创建](https://github.com/ceph/ceph/blob/main/src/mon/OSDMonitor.cc#L13562)
5. 逐个比对预期来源。已在目标的成员保留原权重，新增及实际迁移按现有 [add 命令](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/src/KVOSDAgent.cc#L2356) 的权重 1.0 对齐。若改为保留迁移前的非默认权重，应单独确认兼容性。校验完成后才修改候选图。
6. 生成语义差异清单，只允许请求指定的 Root、Rule、成员及必要的父权重和派生结构变化。出现无关删除、Rule 重编号或设备类丢失时拒绝提交。无差异直接成功。

### 5.2 删除成员、Rule 和 Root

1. 先查目标 Root、Rule 和直接子项，完整校验所有待移除设备。任一设备属于另一 Root 时整批退出。已确认缺失且没有其他归属的成员可按删除已完成处理。
2. 仅从候选图移除本次指定的成员。仍有其他成员或子桶时保留 Root 和 Rule，只提交成员变化。Root 有空子桶时，`osd ls-tree` 无输出也不能作为删除依据。
3. 若目标 Root 已空，检查所有引用，包括其他 Rule 的 TAKE 和 Pool 对目标 Rule ID 的绑定。依赖存在或查询失败时拒绝本次整体删除，保留已发布图，必要的单独移除应作为明确的独立请求。这个选择改变了原来可能先移除成员再删除失败的行为。
4. 对无引用、归属明确且有显式删除意图的对象，先在候选图删除 Rule，再删除 Root，一次提交。禁止复用正在删除且仍可能被 Pool 引用的 Rule ID 来更换规则含义。
5. 遇到 Root 或 Rule 仅部分存在的遗留状态，先核对剩余对象是否属于本次请求。无法证明时上报人工核对。删除路径禁止自动删除同名重建资源，创建路径禁止顺带删除 Pool。

## 6. 重试、故障和返回语义

下面是控制流伪代码。示例上限为 5 次尝试，包含首次执行。实际值应按管理操作延迟预算调整。

```text
intent = 固定调用参数和目标集群身份
expected = 未初始化
for attempt in 1..5:
    若正在停止，退出并返回关闭状态
    base = 从同一次成功响应读取图和 crush_version
    facts = 获取本次操作所需的设备身份和 Pool 引用
    若读取或解析失败，立即返回错误
    若首次执行，冻结 expected，后续不得覆盖
    plan = 根据 intent、expected、base、facts 复核业务条件
    若存在归属、身份或依赖冲突，返回业务错误
    若全部目标条件已满足，返回成功
    candidate = 从 base 重新解码并应用 plan
    校验差异和编码，失败则丢弃 candidate 并返回
    result = 用 base.version 和 candidate 执行一次 setcrushmap
    若 MON 明确确认成功，结束本次变更
    若结果未知，记录待核对状态，停止后续写操作
    若不是明确的版本冲突，原样返回失败原因
    若仍有尝试额度，执行可中断的随机退避
return -EAGAIN
```

| 事件 | 建议处理 |
| --- | --- |
| 上游 `-EPERM` 且状态文本明确报告本次 `prior_version` 与当前版本不同 | 归类为版本冲突。丢弃旧候选图，在重试额度内重新读取。记录两侧版本 |
| 只有 `-EPERM`、`-EACCES` 或不认识的报错 | 保留原始错误，不把权限不足当作可重试冲突。适配现场错误格式后再启用自动分类 |
| 同名异义、来源变化、依赖占用 | 可分别映射为 `-EEXIST`、`-ESTALE`、`-EBUSY`。业务方核对后重新决定意图 |
| 读取超时 | 尚未发送写入时可在预算内重读。区分已有未确认写入的恢复任务 |
| 写入后超时、断链、进程退出 | 结果未知，停止依赖该结果的 Pool 创建、删除及补偿。记录操作 ID、基线、目标和变更摘要 |
| 重读显示目标状态完全满足 | 可标记“目标已满足”，不据此断言一定由本次请求写成。若还需后续步骤，先复核对象身份和引用 |

如果回包丢失时仍读到旧版本，旧写入可能尚在途中。禁止据此断言失败、提交反向补偿或开始删除。若最新版本已超过旧基线，上游版本条件将拒绝旧基线的不同内容再次生效，但仍需核对业务对象是否被其他操作改变。跨重启恢复要求管理层或 Agent 在发送前持久化意图、基线版本和预期归属。仅靠当前整数回调无法恢复这些信息。

## 7. Pool 与 CRUSH 的协同

Pool 的创建、删除和 Rule 绑定保存在 OSDMap 中。仅改变 Pool 时，CRUSH 版本可能保持不变。读取 Pool 依赖后再提交整图仍有竞争窗口。MON 的规则校验能拒绝部分非法图，但无法证明某个 Pool 的业务归属或操作顺序。

| 流程 | 步骤 | 中途失败后的处理 |
| --- | --- | --- |
| 创建命名空间 | 提交 Root、Rule、OSD 变更 → 复核目标 Rule → 创建或核对 Pool → 回读 Pool ID、Rule ID 和成员 | Pool 创建失败时保留合法拓扑。重试前确认同名 Pool 的类型和绑定，禁止无条件删除刚创建的 Root |
| 删除命名空间 | 核验删除授权、Pool ID、名称和 Rule → 删除指定 Pool → 确认结果 → 重新读图和依赖 → 按版本删除无引用资源 | Pool 删除结果未知时停止。若 Rule 又被引用，保留它和 Root，单独记录待清理状态 |
| 只迁移成员 | 确认原归属 → 本地迁移 → 条件提交 → 校验客户端成员视图 | 不触发 Pool 删除。旧 Root 变空时只报告候选资源 |

**严格禁止整个流程交错时的部署方式**　将上述流程封装为一个管理任务，由固定的一个进程、一个串行队列执行。所有 DPU 将变更请求转到此入口，普通 Agent 继续独立处理心跳、认证和视图。限制直接写权限，包含旧 Agent 和运维脚本。切换管理进程前必须确认旧实例不能继续写入，并核对结果未知的在途命令。单个进程内分别入队多个子任务仍可能交错。该方式提供执行顺序，步骤间仍可能失败，其他读者也可能看到 Pool 尚未完成的状态。

## 8. 验证计划

### 8.1 构建和协议检查

使用生产匹配的 Ceph 源码、生成头文件、编译选项和动态库。在隔离测试集群确认 Agent 身份可读图并有条件写入整图。整图写权限比单对象管理命令影响范围大，若权限无法按现场要求授予，应使用专用管理身份和集中入口。

- 实测同一次 `getcrushmap` 的 `outbl`、`outs`，比较解码后资产和同一时点的只读查询。验证错误版本、空版本、异常二进制、未知特性均不会触发无条件提交。
- 在独立候选图上覆盖已有 Root、已绑定 Rule、非默认权重和设备类。对比原命令路径与新路径的最终拓扑和客户端视图，检查非目标资产无语义变化。
- 专门验证旧基线的不同候选图被拒绝、相同内容重发的实际返回、权限拒绝的实际错误。对现场版本未验证的响应一律停止，禁止回退到无版本写入。

### 8.2 可复现的双 Agent 验收

复用 [crush-smoke](https://github.com/zenvior88/unified-cache-management/blob/4d103cf63813a302b968a7418d1bf85aee3b392b/kv_semantics/agent/tools/crush-smoke.cc#L188) 的异步调用方式，增加仅测试使用的同步点。准备独立的 A、B 两个进程、不同的 KV Pool 和已注册的测试 OSD。使用独立测试 FSID，禁止在业务集群执行删除用例。

1. 两个进程在首轮生成候选图后、发出请求前暂停。确认基线相同，候选图内容不同，快照分别保存。
2. 放行 A 并等待明确提交成功。只放行 B 的首轮写，断言该次写入被拒绝，A 的拓扑仍然存在。
3. 放行 B 的重试，确认它读取包含 A 的版本，并重新计算桶和 Rule ID。核对最终图同时包含 A、B 的全部成员，原有其他资源不变。交换提交顺序重复。
4. 将两个进程改为迁移同一 OSD 到不同 Root。第二个请求应返回归属冲突，不能在重试中把第一个请求的成员迁走。

可使用以下只读命令对照测试前后状态。版本判定同时保留 Agent 的 MON 原始状态文本。

```bash
ceph osd crush dump --format json
ceph osd crush rule dump --format json
ceph osd pool ls detail --format json
ceph osd dump --format json
```

| 追加场景 | 验收条件 |
| --- | --- |
| 最后一个成员校验失败、编码失败 | 未发送整图写入，无已创建一半的 Root |
| 相同目标重复创建，或同名 Rule 指向不同 Root | 前者核对后幂等成功，后者拒绝，没有重复 Rule |
| 已有其他空 Root，关联 Pool 仍在使用 | 创建和迁移均不会删除无关资源 |
| 新建 Pool 与删除 Rule 竞争 | 保留错误或待核对状态，不把两个步骤报告为整体成功。严格模式下验证队列中无其他管理任务插入 |
| 连续版本冲突直到达到上限 | 返回明确的重试耗尽状态，业务回调仅一次，其他任务可继续执行 |
| MON 已提交但丢弃响应，随后 Agent 重启 | 通过操作记录和最新图核对结果，不盲目重放删除，无迟到回调访问失效内存 |
| 大图、多 Agent 同时更新 | 统计图大小、编码时间、MON 请求耗时、冲突率和任务排队 P99，确认满足管理面延迟预算 |

## 9. 实施顺序与回退

1. **先验证协议。** 记录现场 Ceph 版本及源码提交，跑通读图、无损编解码、条件写入和竞态验证。缺失所需符号或权限时暂停上线。
2. **消除误删路径。** 移除全局自动清理，修正归属不匹配仍继续删除的行为。先用只读方式生成候选差异，核查预期资源范围。
3. **统一切换写入口。** 暂停管理变更，排空老任务，保留当前图、版本、Pool 绑定及待核对操作。统一切换创建、删除、独立移除路径，禁止旧版自动清理与新版并行运行。
4. **观察。** 按 FSID、操作 ID、Agent 实例、尝试次数、基线和响应版本记录摘要，区分权限拒绝、版本竞争、业务冲突与结果未知。避免记录密钥和完整图。整图传输、校验和重算有开销，不能仅凭写请求数减少就断言性能提升。
5. **回退。** 先停止新请求并核对未确认写入。需要恢复某项拓扑时，从最新图生成定向修复并继续携带当前版本。禁止给历史备份换上最新版本后整图覆盖。若必须恢复原命令路径，先限制到一个写入口并保持全局自动清理关闭。

验收时应确认两个写者的独立变更均已保留，归属冲突能够被识别，失败路径不会删除无关资源，客户端能按预期解析新图。若还要求跨 Pool 与 CRUSH 的全流程互斥，需额外通过第 7 节的串行入口验收。
