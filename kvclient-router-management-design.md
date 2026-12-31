# KV Client 路由管理模块设计

## 1. 定位和边界

Router 根据 KVNS 和有序的二进制 Key 返回每个输入对应的全局 NodeId。每个 Snapshot 按值持有一个 Router。建表后路由表只读，节点的控制面状态和连接可用性分别由视图模块和 ConnectionManager（CM）管理。

| 模块 | 输入与责任 | 输出 |
| --- | --- | --- |
| ViewManager | 聚合配置或远端结果，或从 KVC1 读取全局视图。校验后调用 Router::BuildConfigured | 带路由表的本地 Snapshot，依次通知 Transport 和 CM |
| Scheduler | 普通任务出队时向 CM 获取 Snapshot，解析 Key、KVNS 和偏移，按 KVNS 调用路由 | 按节点分组的 SubTask 及原始下标 |
| Router | 依据当前策略和 KVNS 的成员表选择节点 | 与输入等长且同序的 NodeId 数组 |
| Transport、Worker、SendPipeline | 投递节点队列、按命令和 KVNS 组织批次、请求选路、发送和回填 | 每个原始输入的执行结果 |
| CM | 维护可选 Snapshot、连接和 QP，在指定节点内选择路径 | 对应节点的可用连接、QP 及发送限制 |

M800 的 `GetCustomInfo/GetAllView` 由 ViewServer 指定全局 NodeId。Scheduler 直接生成一个子任务，跳过业务 Key 解析和 Router 分片。具体流程见[视图管理模块设计](kvclient-view-management-design.md)。

## 2. 数据结构定义

### 2.1 共享类型和策略

`GlobalView`、`NodeView`、`Snapshot` 和 `SnapshotRef` 统一使用[视图管理的数据结构定义](kvclient-view-management-design.md)。Router 读取其中的节点目录和 KVNS 成员列表。每个进程使用相同路由参数独立建表，KVC1 文件不传递表或策略配置。

```cpp
using ResolvedKey = kv::BinaryKey;  // 8 字节，保留所有字节
enum class RouterType { RingHash, Maglev, ContiguousBlockAffinity, BatchTopKAffinity };

struct RouterConfig {
    RouterType type{RouterType::RingHash};
    RouterType fullSpreadType{RouterType::RingHash};
    std::size_t maglevTableSize{65537};
    std::size_t blockCount{1};
    std::size_t topK{1};
};

struct RouterImpl {
    struct VirtualNode {
        uint64_t position;            // 容纳 CRC32 产生的位置
        NodeId node;
    };
    using Ring = std::vector<VirtualNode>;
    RouterConfig config;
    std::unordered_map<KvnsId, Ring> dhtViews;
    std::unordered_map<KvnsId, std::vector<NodeId>> tables;
};
```

`ViewConfig::routing` 保存策略，`ViewConfig::virtualNodes` 单独保存每节点虚拟点数。四种策略共用一个 Router 和一套接口，不需要新旧 Router 适配层。RingHash 存环，Maglev 存稠密表，BatchTopKAffinity 存规范化的成员列表，ContiguousBlockAffinity 使用所选基础策略的存储结构。

### 2.2 类图

```plantuml
@startuml
!pragma layout smetana
title Snapshot、Router 与执行中任务的引用关系
class ViewManagerImpl {
  +Build(shared, candidate)
}
class ViewConfig {
  +virtualNodes
  +routing : RouterConfig
}
class Snapshot {
  +globalEpoch
  +RouteKeys(kvns, keys, nodes)
  +SetNodeViewState(node, state)
}
class Router {
  +Build(view, virtualNodes, out)
  -BuildConfigured(view, virtualNodes, config, out)
  +RouteKeys(kvns, keys, nodes)
}
class RouterImpl {
  -dhtViews
  -tables
  +BuildRing(kvns, nodes, virtualNodes)
  +Locate(ring, point)
}
class ConnectionManager {
  +NotifyViewUpdate(snapshot)
  +GetSnapshot(epoch, out)
}
class SchedulerImpl {
  +SelectSnapshot(record)
  +Split(record)
}
class "SchedulerImpl::Record" as Record
ViewManagerImpl *-- ViewConfig
ViewManagerImpl ..> Snapshot : 构建并发布
Snapshot *-- GlobalView
Snapshot *-- Router : 按值持有
Router *-- RouterImpl
RouterImpl *-- RouterConfig
ConnectionManager --> Snapshot : 最新版本与缓存
SchedulerImpl ..> ConnectionManager : 出队时选版本
SchedulerImpl *-- Record
Record --> Snapshot : 持有至任务完成
Record --> Task
Task *-- SubTask
@enduml
```

### 2.3 策略配置

`ReadRouting` 从配置中读取选项。下表给出常用键。保留 `client.` 前缀、已有驼峰别名、`client.router.type` 和 `client.routerType`。策略名称忽略大小写并将连字符归一化为下划线。未知类型返回配置错误。

| 配置项 | 默认值 | 规则 |
| --- | --- | --- |
| `hash_table.type` | `ring_hash` | 可选 `maglev`、`contiguous_block_affinity`、`batch_topk_affinity`。RingHash 和 Maglev 也分别接受 `ring_hash_full_spread` 和 `maglev_full_spread` |
| `dht.virtual.node.num` | 20 | 正整数，优先于 `ring_hash.virtual_node_count` |
| `maglev.table_size` | 65537 | 使用质数，非质数回退默认值，超出 uint32 范围拒绝 |
| `contiguous_block_affinity.full_spread_type` | `ring_hash` | 只能选择 RingHash 或 Maglev |
| `contiguous_block_affinity.block_count` | 1 | 每个连续分组的 Key 数，生效值至少为 1 |
| `batch_topk_affinity.top_k` | 1 | 生效值限制在 1 到当前 KVNS 成员数之间 |

示例采用连续块亲和，每四个 Key 共享由首个 Key 选出的节点。

```ini
hash_table.type=contiguous_block_affinity
contiguous_block_affinity.full_spread_type=ring_hash
contiguous_block_affinity.block_count=4
dht.virtual.node.num=20
```

## 3. 接口定义和上下游契约

### 3.1 构建与成员资格

```cpp
class Router final {
public:
    Router() noexcept;
    ~Router();
    static Status Build(const GlobalView&, std::size_t virtualNodes, Router& out);
    Status RouteKeys(KvnsId, Range<const ResolvedKey>, std::vector<NodeId>& out) const;

private:
    friend struct ViewManagerImpl;
    static Status BuildConfigured(const GlobalView&, std::size_t virtualNodes,
                                  const RouterConfig&, Router& out);
    std::unique_ptr<RouterImpl> impl_;
};
```

`Build` 使用默认 RouterConfig。`ViewManagerImpl::Build` 调用 `BuildConfigured`，先在临时 RouterImpl 中完成所有 KVNS 的表，成功才替换输出。任一 KVNS 构建失败都不得发布部分候选。原有路由表继续供已绑定的任务使用。

1. 节点目录应已完成跨集群身份映射和冲突检查。同 KVNS 的各集群成员合并，Router 不再按来源分层。多集群静态和动态采用相同的节点映射，扁平静态保留原始 ID。静态 GlobalEpoch 固定为 0，不参与 Key 哈希。
2. 拒绝零虚拟点数、空视图、缺少成员关系、空成员列表和引用未知节点。进入归一化的成员按 NodeId 升序排序、去重并过滤 `UINT64_MAX` 哨兵。未知引用可能在归一化之前被视图校验拒绝。归一化后为空也必须失败。
3. **Up 和 Down 都加入路由表。** 即使某 KVNS 所有合法成员均为 Down，仍可建表。节点状态变化本身不移动 Key。Transport 收到新版本通知时仅激活 Up 队列，Down 队列不发送新请求，已选中该节点的业务请求可能等待或失败。不得临时将 Key 转发到其他节点。
4. 控制面仅有 Up、Down 两种状态。连接及 QP 排空属于下游实现。视图模块可在同步保护下调用 `SetNodeViewState`，Router 保持原表，Transport 等下一次新版本通知才更新队列。期间状态字段与实际可发送性可能不同。

### 3.2 RingHash 算法

- 使用 CRC32-IEEE。虚拟点输入为 ASCII 字符串 `vn-<index>#node-<nodeId>`，两个数字均为无前导零的十进制数，index 从 0 开始。KVNS 决定使用哪张环，点名中不含 KVNS。
- 按归一化成员顺序和递增 index 生成位置。位置碰撞时在原点名末尾依次附加 `#1`、`#2` 等再哈希。最多尝试 4096 个盐值，仍冲突则构造失败。分配前检查乘法溢出、容器上限及点数是否超过 UINT32_MAX。
- 按 `(position, nodeId)` 升序排列。查询输入为原始 8 字节 ResolvedKey 后接 4 字节小端 KvnsId，含零字节。对这 12 字节计算 CRC32，使用 `lower_bound` 找到第一个位置大于等于哈希值的点，超过末点则回绕到首点。

**回绕样例**

假定全局成员为 11 和 12，测试配置每节点仅一个虚拟点，KvnsId 为 42。点 `vn-0#node-11` 位于 3021798642，点 `vn-0#node-12` 位于 756395336。全零 Key 拼接 `2A 00 00 00` 后的 CRC32 为 3025832245，超过末点，回绕后得到节点 12。若 12 为 Down，Router 仍返回 12。

### 3.3 其他策略的路由语义

| 策略 | 建表和查询方法 | 稳定性条件 |
| --- | --- | --- |
| Maglev | 对每个成员的十进制 ID 分别加前缀 `maglev-offset#node-`、`maglev-skip#node-` 计算 CRC32。表长为 M，起点取模 M，步长取模 M−1 再加 1。依成员顺序轮流填充空位，查询取 Key 与 KvnsId 拼接后的 CRC32 模 M | 成员、表长和 Key 相同时落点一致 |
| ContiguousBlockAffinity | 对该 KVNS 内保序的输入按 blockCount 连续分块，使用每块首个 Key 通过基础策略选出节点，整块沿用，尾块可以不足一块 | 改变批次边界或顺序可能改变非首个 Key 的落点 |
| BatchTopKAffinity | 将批次长度、输入下标、各 Key 及 KvnsId 按顺序累计到 CRC32 指纹。按指纹给各节点打分，按分数和节点 ID 升序选前 K 个，再用带 `batch-topk-key#` 前缀的 Key 与 KVNS 哈希在其中选择 | 同一有序批次可复现，改变批次内容或顺序可能改变落点 |

不同进程须保持集群名称、节点映射、KVNS、策略和参数一致。改变策略或虚拟点数量可能大范围改变缓存落点。使用批次亲和时，跨请求复用同一 Snapshot 也不能保证任意重新分批后相同 Key 都落到同一节点。

### 3.4 选版、分组和回填

`Snapshot::RouteKeys` 直接委托内部 Router。未构建时返回 NOT_INITIALIZED，非空范围缺少数据返回 INVALID_ARGUMENT，未知 KVNS 返回 NOT_FOUND，不跨 namespace 回退。已知 KVNS 的空输入返回空数组。成功时输出长度和顺序与输入一致，失败时调用方不得消费旧输出。

1. 普通业务任务提交后先排队。TaskLooper 出队后调用 `ConnectionManager::GetSnapshot`。未指定版本取 CM 当前已发布版本，显式指定则查缓存，找不到即失败。GlobalEpoch 只判等。CM 接受通知与该版本可供选取是两个时间点。
2. `SchedulerImpl::Record::snapshot` 固定执行期间的 SnapshotRef。解析和重映射完成后，按最终 KvnsId 分组，各组内保留原顺序。逐组调用 RouteKeys，按下标写回全长 owners 数组，然后按 NodeId 生成子任务。
3. `SubTask::originalIndices` 保留原请求下标。例如 owners 为 `[11,12,11]` 时，节点 11 的下标为 `[0,2]`，节点 12 为 `[1]`。Worker 只把命令和 KVNS 等条件相容的条目打包。CompletionLooper 按 BatchSlice 和原下标回填，任务结果携带选中的 epoch。
4. Worker 构造 `PathRequest{nodeId, command, keepAliveTarget}`，经 SendPipeline 请求 CM 在该节点内选连接及 QP。普通业务及视图查询不固定 endpoint，KeepAlive 可指定路径。节点队列不活跃时，视图查询快速失败且 Worker 不重试，交给 ViewServer 确认排空后尝试另一节点。
5. `FinalizeTask` 释放 Record 中的引用。Wait 超时只消费任务 ID，不能提前释放执行引用。CM 可按 LRU 淘汰历史版本，旧 Router 随其 Snapshot 的最后一个引用释放。持有旧路由表不保证对应节点的队列和连接仍可用。

## 4. 主要流程时序图

### 4.1 首版构建和通知

```plantuml
@startuml
title 本进程构造首版路由表
participant KvClientInstance as C
participant ViewManager as M
participant LocalViewExchange as X
participant Router as R
participant Transport as T
participant ConnectionManager as CM
participant Scheduler as S
C -> M : 启动本地首版构建
activate M
alt 静态或动态 Master
  M -> M : 从配置形成全局节点目录和 KVNS 成员
else 动态 Slave
  M -> X : 读取该作业首次有效共享文件
  X --> M : 返回全局逻辑视图或错误
  break 缺少有效首版
    M --> C : 初始化失败
  end
end
M -> R : 按本地策略为各 KVNS 建表
activate R
R -> R : 校验并归一化全部成员，保留 Down
R --> M : 返回构造结果
deactivate R
break 任一 KVNS 构建失败
  M --> C : 终止启动，不发布候选
end
M -> T : 先建立节点队列，按状态决定是否激活
T --> M : 接受后才继续通知
M -> CM : 提交包含 Router 的同一份 Snapshot
CM --> M : 受理成功
opt 动态 Master 已启用同机共享且全部本地监听器接受
  M -> X : 写入配置首版的全局视图与 GlobalEpoch
  X --> M : 成功后 Slave 可独立建表，失败则保留待写副本
end
M --> C : 本地首版处理完成
deactivate M
C -> CM : 等待首次发布可选版本
C -> S : 开始受理任务
@enduml
```

任一 listener 返回失败就终止后续通知，ViewManager 不推进发布版本，也不共享该候选。CM 自行维护业务可选版本。动态 Master 在 Scheduler 启动前先尝试共享配置首版，Slave 可据此独立构建 Router。Scheduler 启动成功后，Master 开始计时，首个刷新间隔到期后才查询 DPU，后续按[视图管理设计](kvclient-view-management-design.md)定时刷新并更新共享文件。

### 4.2 业务请求路由与结果回填

```plantuml
@startuml
title 业务任务出队后固定版本并按节点分片
participant "业务调用方" as U
participant Scheduler as S
participant ConnectionManager as CM
participant Snapshot as V
participant Router as R
participant "Transport / Worker" as W
participant SendPipeline as P
participant CompletionLooper as L
U -> S : 提交业务请求并入队
S --> U : 返回任务 ID
S -> S : 出队，读取用户指定版本或选择最新版本
S -> CM : 获取已发布的 Snapshot
CM --> S : 返回引用，由 Record 保持
S -> S : 解析 Key，保序地按 KVNS 分组
loop 每个 KVNS
  S -> V : 传入该组有序 Key
  V -> R : 使用本快照中的路由表
  R --> V : 按输入顺序返回各节点 ID
  V --> S : 返回当前分组的节点数组
  S -> S : 按分组下标还原到原请求位置
end
S -> W : 按 NodeId 投递带原始下标的子任务
loop 每个可发送节点
  W -> P : 请求当前节点的连接和批量限制
  P -> CM : 选择连接、QP 并检查可用额度
  CM --> P : 返回路径和限制
  P --> W : 返回本批次允许的条数
  W -> P : 组包并发送，跟踪每个子任务的结果区间
end
L -> L : 扫描已完成批次，按原始下标回填
L -> S : 报告每个子任务完成
S -> S : 最后一个子任务完成后释放执行引用
U -> S : 等待任务结果
S --> U : 返回所选版本和原序结果
@enduml
```

图中展示成功路径。调用方可在取得 TaskId 后立即等待。任一组路由失败时，Scheduler 在投递前结束该任务。选路后若连接不可用，CM 和 Transport 按请求类型处理，Router 不再为本次请求改选节点。

### 4.3 路由更新时序

```plantuml
@startuml
title 已出队任务继续使用旧表，排队任务在出队时选版
participant ViewManager as M
participant Transport as T
participant ConnectionManager as CM
participant "任务 A 的 Record" as A
participant "任务 B 的 Record" as B
participant "旧 Snapshot 的 Router" as RA
participant "新 Snapshot 的 Router" as RB
A -> CM : 任务 A 出队，选择当前版本
CM --> A : 持有旧 Snapshot 的引用
note over B : 任务 B 已入队，尚未绑定版本
M -> RB : 在新候选中构建独立的路由表
RB --> M : 全部 KVNS 建表成功
M -> T : 更新节点队列
T --> M : 同步通知成功
M -> CM : 提交新候选
CM --> M : 接受通知
CM -> CM : 更新连接计划并发布新版本
A -> RA : 继续使用已绑定的旧路由表
RA --> A : 返回旧表对应的节点
B -> CM : 任务 B 出队，未指定版本
CM --> B : 持有新 Snapshot 的引用
B -> RB : 根据新表选择节点
RB --> B : 返回新表对应的节点
A -> A : 任务完成，释放旧引用
@enduml
```

若 B 在 CM 完成新版本发布前出队，仍可能取得旧版本。若 B 显式指定旧版本且仍在缓存内，则继续使用旧表。原地更新节点状态不会执行图中的建表和通知步骤。

## 5. 拆分实现 Shard

| Shard | 独立开发范围 | 验证方式 |
| --- | --- | --- |
| R1 成员校验 | 归一化、引用检查和错误返回 | 使用内存视图覆盖重复、哨兵、未知节点、空成员、全部 Down |
| R2 环构造 | 命名、CRC32、冲突加盐、排序、容量限制 | 固定节点集打乱输入顺序，比较点集。注入碰撞检查盐值和上限 |
| R3 查询 | 二进制 Key 编码、lower_bound 及回绕 | 复算第 3.2 节样例，覆盖精确命中、单节点、空输入、未知 KVNS |
| R4 策略 | 配置解析、Maglev、连续块亲和与 Batch TopK | 检查默认值、配置别名、非法组合、非质数表长、尾块和批次顺序影响 |
| R5 快照 | 按值构建 Router、委托查询 | 先构造可用表，再注入新构建失败，验证旧表不变。模拟主从各自重建并比较路由 |
| R6 调度 | 出队选版、保序分组、分片回填 | 伪造 CM 和完成顺序，测试跨 KVNS、重复节点、反序回包、路由失败零派发 |
| R7 路径 | Transport 激活、连接和 QP 选择 | 模拟队列停用、连接丢失、额度不足、状态原地变化延迟生效，以及视图查询不走 Router |
| R8 生命周期 | 并发发布、缓存和执行引用 | 排队期间换版、显式版本已淘汰、Wait 超时、任务完成释放、无并发状态读写冲突 |
| R9 性能 | 分别量化四种策略的建表与查询成本 | 改变 KVNS、成员、虚拟点、表长和批次规模，记录耗时、内存峰值、刷新期间查询延迟和落点变化比例 |
