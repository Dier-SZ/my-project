# KV Client 视图管理模块设计

## 1. 定位和边界

每个 ViewServer 管理一个集群，ViewManager 将各集群的节点与 KVNS 成员关系聚合为 GlobalView，构造带路由表的 Snapshot，按注册顺序通知本进程的 Transport 和 ConnectionManager（CM）。各接收方决定是否持有 SnapshotRef。ViewManager 保留集群结果、已发布版本和必要的共享文件重试数据，不长期持有已发布的 SnapshotRef。

| 运行模式 | 首个本地 Snapshot | 后续数据来源 | 首版不可用时 |
| --- | --- | --- | --- |
| 静态 | 配置，GlobalEpoch 固定为 0 | 无刷新 | 初始化失败 |
| 动态 Master | 用所有配置集群构建 bootstrap，各 sourceEpoch 为 0。本地通知成功后立即写入共享文件 | Scheduler 启动成功后开始计时，首个刷新间隔到期时查询 M800 DPU，之后定时刷新 | 配置无效则启动失败，远端不可达时可继续用配置视图 |
| 动态 Local-Slaver | 同一次 TP 作业的有效 KVC1 文件 | 定时读取该文件 | 初始化直接失败，上层稍后重新初始化 |

动态模式下只有 Master 通过视图查询访问各集群。每个进程独立构造 [Router](kvclient-router-management-design.md)，各自管理业务连接。CM 选择 endpoint 和 QP，独立维护连接健康。ViewServer 只指定查询节点。这里覆盖 M800 和同机 TP，不涉及 M900 协议、跨机复制、主从选举或切换。下文描述目标设计，新增的配置、查询命令与生命周期接口需由相应模块实现。

## 2. 数据结构定义

### 2.1 视图、配置与快照

以下为接口与字段摘要。本文统一定义 GlobalView，路由模块直接引用。SourceView 内部使用集群本地节点 ID，发布给业务模块的视图使用全局节点 ID。

```cpp
using SourceId = uint32_t;
using GlobalEpoch = uint32_t;
using KvnsId = uint32_t;
using NodeId = uint64_t;

enum class ViewRole { Master, LocalSlaver, RemoteSlaver };
enum class ViewMode { Static, Dynamic };
enum class NodeState : uint32_t { Up, Down };

struct NodeView {
    NodeId nodeId;
    Target nodeType;
    uint64_t nodeVersion;
    std::string viewServer;
    NodeState state;
    std::vector<NodeEndpoint> endpoints;
};

struct GlobalView {
    std::unordered_map<NodeId, NodeView> nodeViews;
    std::unordered_map<KvnsId, std::vector<NodeId>> kvnsViews;
};

struct SharedView {
    GlobalEpoch globalEpoch;
    GlobalView view;
};

struct SourceView {
    SourceId id;
    uint64_t epoch;                      // 即该集群的 sourceEpoch
    GlobalView view;
};

struct SourceConfig {
    SourceId id;                         // 由 name 计算
    std::string name;
    Target target;
    std::vector<NodeEndpoint> seeds;     // 已有入口的地址信息
    GlobalView bootstrap;                // 新增，含本地节点目录及 KVNS 成员
    std::size_t viewQueryBufferSize{};    // 新增，本集群对齐后的容量
};

struct ViewConfig {
    ViewMode mode;
    ViewRole role;
    std::vector<SourceConfig> sources;
    GlobalView staticView;               // 扁平静态配置或多集群映射结果
    std::size_t virtualNodes;
    std::chrono::minutes refreshInterval;
    std::chrono::minutes refreshTimeout;
    std::string masterFile;
    std::optional<std::string> exchangeName;
    RouterConfig routing;
};

struct SnapshotDiff {
    std::vector<NodeView> addViews;
    std::vector<NodeView> updateViews;
    std::vector<NodeId> deleteNodeIds;
};

struct Snapshot {
    GlobalEpoch globalEpoch;
    GlobalView view;
    Router router;                       // 按值持有，建好后只读
    Status Compare(const Snapshot& previous, SnapshotDiff& out) const;
    Status RouteKeys(KvnsId, Range<const ResolvedKey>, std::vector<NodeId>&) const;
    Status SetNodeViewState(NodeId, NodeState);
};
using SnapshotRef = std::shared_ptr<Snapshot>;
```

### 2.2 单集群查询与内存所有权

```cpp
struct M800ViewQueryResult {
    uint64_t sourceEpoch;
    std::vector<NodeView> nodeViews;
    std::unordered_map<KvnsId, std::vector<NodeId>> kvnsViews;
};

// V1 帧头按小端序逐字段编解码，不依赖 C++ 结构体的内存对齐。
struct ViewQueryResponseHeader {
    uint64_t magic;            // 帧起始标记，内存中的 8 个字节为 M800VIEW
    uint32_t formatVersion;    // 回写协议版本，V1 固定为 1
    uint32_t headerBytes;      // 帧头字节数，V1 固定为 48
    uint64_t taskNonce;        // 回显本次请求序号，用于识别迟到的响应
    uint64_t sourceEpoch;      // 集群版本，首次生效须大于 0
    uint64_t payloadBytes;     // 紧跟帧头的单集群视图负载字节数
    uint64_t payloadChecksum;  // 仅对负载计算的 XXH64 校验值
};

constexpr uint64_t kViewQueryMagic = 0x574549563030384DULL;
constexpr uint32_t kViewQueryFormatVersion = 1;
constexpr uint32_t kViewQueryResponseHeaderBytes = 48;

class Scheduler;
struct ViewQueryCompletion {
    std::atomic<bool> settled{false};  // 一次提交对应一个信号，只能从 false 变为 true
};

struct ViewQueryWriteBuffer {
    MemAddr memory{};                     // hostAddr 供 CPU 读，deviceAddr 供 AIV 注册
    std::size_t capacity{};               // 单集群整帧容量，单位为字节
    std::vector<RegisteredMemory> registrations; // 注销时交还 Provider
    kv::Buffer buffer{};                   // 注册范围和本地 MRHandle
};

struct ViewQueryTaskContext {
    SourceId sourceId;                     // 本地归属
    NodeId targetNode;                     // 全局 ID，未绑定 endpoint
    std::optional<uint64_t> previousEpoch; // 可选版本提示
    TimePoint deadline;                    // 该集群共用的单调时钟截止时间
    uint64_t taskNonce;                    // 每次尝试独立
    std::shared_ptr<ViewQueryWriteBuffer> writeBuffer;
    std::shared_ptr<ViewQueryCompletion> completion;
};
```

在 `InputRequest::input` 的变体中加入 `ViewQueryTaskContext`，给 `Task` 增加 `std::optional<ViewQueryTaskContext> viewQuery`。在 `SubBatch` 中只增加编码所需的查询参数，包括子命令、taskNonce 和 previousEpoch。沿用 `ResolvedIo::buffer` 传递注册范围，所有权由 Task 中的强引用保障。普通 IO 不填视图上下文。

### 2.3 类图

```plantuml
@startuml
!pragma layout smetana
title 视图聚合、查询资源与快照归属
class ViewManager {
  +Init(config)
  +InitQueryResources(scheduler, provider)
  +Start()
  +StartRefresh()
  +Stop()
}
class ViewManagerImpl {
  -lastGlobalEpoch
  -pendingSharedView
  +Refresh()
}
class ViewServer {
  -config : SourceConfig
  -lastGood : SourceView
  +GetAllView(out, deadline)
}
interface ViewAdaptor {
  +GetAllView(targetNode, previousEpoch, deadline, out)
}
class DPUViewAdaptor {
  +Init(config, scheduler, provider)
  +Close()
}
class ViewQueryWriteBuffer {
  +memory : MemAddr
  +capacity
  +registrations
  +buffer : Buffer
}
class ViewQueryTaskContext {
  +targetNode
  +deadline
  +taskNonce
}
class Scheduler {
  +SubmitViewQueryAsync(request, taskId)
  +Wait(taskId, timeoutMs, result)
}
class Snapshot {
  +globalEpoch
  +SetNodeViewState(node, state)
}
interface TransportProvider
ViewManager *-- ViewManagerImpl
ViewManagerImpl "1" *-- "0..*" ViewServer
ViewManagerImpl ..> LocalViewExchange : 本进程共享文件接口
ViewManagerImpl ..> Snapshot : 构建并同步通知
Snapshot *-- GlobalView : 全局 ID
Snapshot *-- Router
ViewServer *-- SourceView : lastGood
SourceView *-- GlobalView : 本地 ID
ViewServer *-- ViewAdaptor
ViewAdaptor <|.. DPUViewAdaptor
DPUViewAdaptor --> ViewQueryWriteBuffer : 每集群一块
DPUViewAdaptor ..> TransportProvider : 分配与注册
DPUViewAdaptor ..> Scheduler : 提交与等待
Scheduler ..> Task
Task *-- ViewQueryTaskContext : 视图任务
ViewQueryTaskContext --> ViewQueryWriteBuffer : 保活
ViewQueryTaskContext --> ViewQueryCompletion : 排空信号
@enduml
```

## 3. 接口定义和上下游契约

### 3.1 配置解析与首版视图

配置采用 `key=value`。保留 `ReadView` 的模式、角色、集群名、周期及路由配置。新增节点和 KVNS 字段由配置解析器展开到每个 `SourceConfig::bootstrap`，同一组节点既用于首版建路由表，也用于 Transport 建队列、CM 建连。只有 IP 的 seed 缺少节点身份及成员关系，不能单独构成多集群首版。

| 全局字段 | 含义 |
| --- | --- |
| `view.mode` | 0 静态，1 动态。保留既有缺省推断，出现 view.server.count 时默认动态，多集群静态须显式填 0 |
| `role` | 动态 Master 使用 `Master`（默认），同机 Slave 使用 `Local-Slaver`。保留已有 `Remote-Slaver` 枚举 |
| `view.server.count` | 多集群配置的集群数，大于 0，索引从 0 连续递增 |
| `refresh.interval.minute` | 正整数，默认 5 分钟。Master 启动定时刷新后等待一个完整间隔再执行首轮，此后从每轮结束时重新计时。Slave 初始化时读取首版，随后按此间隔轮询 |
| `refresh.timeout.minute` | 每个集群独立的查询超时，正整数，默认 5 分钟 |
| `view.exchange.name` | 同机 TP 的 Master 与所有 Slave 使用同一非空值，每次作业启动生成新名称 |
| `view.query_buffer_size` | 新增，可选。各 M800 集群回写容量下限，字节数，省略按节点规格计算 |
| `dht.virtual.node.num` | 默认 20，大于 0。其他策略字段见路由管理文档 |

下表的字段以 `source.<i>.` 为前缀。示例中的新增字段给出本设计的解析约定，不能直接交给只支持旧配置的解析器。

| 集群字段 | 约定 |
| --- | --- |
| `view.server.name` | 稳定的集群名称，多集群中不可为空或重复 |
| `view.server.type` | `CephMonitor` 映射为 M800，动态查询走 DPU 的 KV 命令 |
| `view.server.node.count` | 新增，bootstrap 节点数量，必须大于 0 |
| `view.server.node.<j>.id` | 新增，集群内唯一的十进制 LocalNodeId，允许跨集群重复 |
| `view.server.node.<j>.ips` | 新增，逗号分隔的 IP 地址，至少一个，同一节点不得重复 |
| `view.server.node.<j>.port` | 新增，服务端口，范围 1～65535，示例为 RoCE 服务 |
| `view.server.node.<j>.kvns` | 新增，逗号分隔的 KVNS 名称，解析后反向组成每个 KVNS 的成员列表 |

启动时验证索引、地址、端口、身份和成员引用。bootstrap 节点初始为 Up，集群版本为 0。静态多集群也解析上述字段。原有扁平静态入口从 `transportConfigs` 直接构建 `staticView`，沿用原始 NodeId。动态 Slave 只需要共享入口、轮询、路由与本机传输配置，不发起远端查询。

#### 动态 Master 示例

以下为视图和路由配置片段。各进程还需按部署配置本机 Provider、设备及源网口。两个集群均含本地节点 11，并共同服务于 `cache`。

```ini
view.mode=1
role=Master
refresh.interval.minute=5
refresh.timeout.minute=1
view.exchange.name=tp-job-20261231-001
hash_table.type=ring_hash
dht.virtual.node.num=20
view.server.count=2
source.0.view.server.name=m800-prod-a
source.0.view.server.type=CephMonitor
source.0.view.server.node.count=2
source.0.view.server.node.0.id=11
source.0.view.server.node.0.ips=10.10.0.11,10.10.1.11
source.0.view.server.node.0.port=6000
source.0.view.server.node.0.kvns=cache,model
source.0.view.server.node.1.id=12
source.0.view.server.node.1.ips=10.10.0.12,10.10.1.12
source.0.view.server.node.1.port=6000
source.0.view.server.node.1.kvns=cache,model
source.1.view.server.name=m800-prod-b
source.1.view.server.type=CephMonitor
source.1.view.server.node.count=1
source.1.view.server.node.0.id=11
source.1.view.server.node.0.ips=10.20.0.11
source.1.view.server.node.0.port=6000
source.1.view.server.node.0.kvns=cache
```

#### 同机 Slave 示例

```ini
view.mode=1
role=Local-Slaver
view.exchange.name=tp-job-20261231-001
refresh.interval.minute=5
hash_table.type=ring_hash
dht.virtual.node.num=20
```

#### 多集群静态示例

```ini
view.mode=0
view.server.count=2
source.0.view.server.name=m800-prod-a
source.0.view.server.type=CephMonitor
source.0.view.server.node.count=1
source.0.view.server.node.0.id=11
source.0.view.server.node.0.ips=10.10.0.11,10.10.1.11
source.0.view.server.node.0.port=6000
source.0.view.server.node.0.kvns=cache
source.1.view.server.name=m800-prod-b
source.1.view.server.type=CephMonitor
source.1.view.server.node.count=1
source.1.view.server.node.0.id=11
source.1.view.server.node.0.ips=10.20.0.11
source.1.view.server.node.0.port=6000
source.1.view.server.node.0.kvns=cache
```

### 3.2 集群身份与版本

| 对象 | 计算方法与约束 |
| --- | --- |
| SourceId / ViewServerId | `XXH32(view.server.name, 0)`。校验名称和结果均唯一。集群改名将改变身份和路由落点 |
| GlobalNodeId | 对十进制 `sourceId_localNodeId` 字符串算 `XXH32(text, 0)`，零扩展存入 64 位 NodeId。不同身份映射冲突时拒绝候选视图 |
| KvnsId | `kv::HashNamespace(name)`，即 `XXH32(name, 5381)`。DPU 返回同语义的 32 位数值，客户端不对返回值二次哈希。相同 ID 跨集群合并成员，业务侧最终解析到该 ID |
| GlobalEpoch | 静态固定为 0。动态按 SourceId 数值升序，将十进制 `sourceId_epoch` 以逗号拼接，无空格或尾逗号，计算 `XXH32(text, 0)`。Slave 沿用文件中的结果 |

以上示例的 A、B 集群 SourceId 分别为 3971913057、1055269521。两个本地节点 11 分别映射为 949498453 和 945870369。`cache` 的 KvnsId 为 228868734。动态首版的哈希输入为 `1055269521_0,3971913057_0`。若只有 A 获得版本 7，则变为 `1055269521_0,3971913057_7`。

GlobalEpoch 只判等，不按大小确定新旧。ViewManager、共享读取、CM 缓存和指定版本的请求均按相同值识别同一版本。接受不同版本组合发生 32 位碰撞时漏发更新或复用同一缓存项的风险。首次发布用空的 `optional<GlobalEpoch>` 表示尚未发布，不能用数值 0 表示缺失。

### 3.3 ViewServer 与 ViewAdaptor

```cpp
Status ViewServer::GetAllView(SourceView& out, TimePoint deadline);
// M800 单次尝试的目标契约，替换仅传 endpoint 的接口。
virtual Status GetAllView(NodeId targetNode, std::optional<uint64_t> previousEpoch,
                          TimePoint deadline, SourceView& out) = 0;
```

1. 动态 Master 将每个集群的 bootstrap 作为 `lastGood`。ViewManager 按集群串行刷新，到达某集群时才计算 `deadline = steady_clock::now() + refreshTimeout`。集群内所有尝试共用此截止时间。若有 M 个集群，查询总预算最多约为 M 倍单集群超时，另计调度和聚合开销。
2. ViewServer 将本集群节点随机打乱，每个节点只占一个候选位置，包含 Down。把本地 ID 映射为全局 NodeId。只提交目标节点，CM 在该节点选择任意可用 endpoint 和 QP。目标队列不活跃时快速失败。不同节点提供同一集群的完整视图。
3. 首个有效结果即结束该集群的尝试。相同版本直接复用原结果，即使内容不同也忽略。低版本视为失败。只有更高版本经完整校验后才替换 `lastGood`，即使内容不变也要重新聚合。首次生效的远端版本必须大于 0，DPU 重启后也需保持单调性，内容变化必须递增版本。
4. 失败时仅在仍有预算且回写区已可复用时换节点。全失败记录来源、目标、错误和耗时，保留原结果，继续下一集群。故障只记日志，不增加 SourceHealth 或 stale 字段。适配器失败不改输出。单个集群成功即可推进聚合，其余集群沿用各自的 `lastGood`。
5. 单集群成功后立即提交 `lastGood`。即使后续身份合并、建表或通知失败，也不回退该结果。下轮仍用它聚合并与**上次已发布**的 GlobalEpoch 比较。无效组合持续存在时需要相关集群发布更高版本修复。

### 3.4 DPUViewAdaptor 视图查询任务

动态 Master 的每个 M800 ViewServer 通过自己的 DPUViewAdaptor 独占一块 RDMA Write 区域。集群内不同节点和刷新轮次串行复用。静态模式和 Slave 不分配此区域。回写区和进程间共享视图文件各有独立的生命周期。

#### 按 1000 个节点预留容量

`ViewServer::Init` 在创建适配器前按本集群的规格计算一次容量。即使配置中只有两个启动节点，也按 1000 个节点预留。节点数超过 1000 时按实际配置数量计算。运行中只要整帧能放入缓冲区，就允许接收超过 1000 个节点的视图。

V1 的容量还取决于每个节点的地址数量和集群内的 namespace 数量。设 `N = max(1000, bootstrap.nodeViews.size())`，`E` 取本集群所有启动节点中最大的 endpoint 数，`K` 取本集群配置的不同 KvnsId 数量。计算时按每个节点都有 `E` 个 IPv6 地址、每个 namespace 都包含全部 `N` 个节点预留。

| V1 组成 | 预留字节数 | 计算依据 |
| --- | ---: | --- |
| 帧头和负载公共字段 | 56 | 48 字节帧头和两个 4 字节计数（nodeCount、kvnsCount） |
| 节点目录 | `N × (28 + 32 × E)` | 每节点固定字段 28 字节，每个 IPv6 endpoint 最多 32 字节 |
| namespace 及成员 | `K × (8 + 8 × N)` | 每个 namespace 的 ID 和计数占 8 字节，每个成员 ID 占 8 字节 |

```text
requiredBytes = 56 + N * (28 + 32 * E) + K * (8 + 8 * N)
capacity      = alignUp(max(requiredBytes, configuredBytes), pageSize)
```

`configuredBytes` 取可选的 `view.query_buffer_size`，省略时为 0。该值只能增加预留量。`pageSize` 取运行环境的内存页大小。所有乘法、加法和向上对齐都要检查溢出，失败时在分配和注册前返回配置错误。将 `capacity` 写入 `SourceConfig::viewQueryBufferSize`，实际申请、MR 注册和任务下发均使用该值。

按第 3.1 节动态 Master 示例、4 KiB 页且未配置额外容量计算，两个 ViewServer 合计预留 **176 KiB**，不含注册元数据和共享文件。

| 集群 | N | E | K | 完整帧预算 | 对齐后申请 |
| --- | ---: | ---: | ---: | ---: | ---: |
| `m800-prod-a` | 1000 | 2 | 2 | 108072 B | 110592 B（108 KiB） |
| `m800-prod-b` | 1000 | 1 | 1 | 68064 B | 69632 B（68 KiB） |

若部署预期的 endpoint 或 namespace 数量超过启动配置，按预期上限代入公式，用 `view.query_buffer_size` 提高预留量。运行中 DPU 按实际编码长度检查容量，超出时返回 `VIEW_QUERY_BUFFER_TOO_SMALL`，禁止截断或部分写入。ViewServer 保留 `lastGood`，不得在任务仍在途时更换回写地址。

#### 从 ViewServer 到 DPU 的地址传递

```cpp
Status Scheduler::SubmitViewQueryAsync(const ViewQueryTaskContext& request, TaskId& taskId);
Status Scheduler::Wait(TaskId taskId, uint64_t timeoutMs, TaskResult& result);
```

`Command::GetCustomInfo` 携带 M800 全量查询子命令 `GetAllView`。每次尝试生成一个非零 64 位 taskNonce，同一 KVClient 内各 ViewServer 共用序列。previousEpoch 是可选提示，使用独立存在位区分缺省与 0。成功响应始终含完整视图。TaskId 只在本地等待时使用。

| 阶段 | 责任和传递字段 |
| --- | --- |
| 申请与注册 | Provider 初始化后注入 Scheduler 和 TransportProvider。适配器按容量申请独立区域并调用 `RegisterRegions`，保存注册记录。AIV 采用 `Malloc(capacity, MemType::Share, memory)`，用 `MemoryType::DEVICE` 和映射的 `deviceAddr` 注册，CPU 从 `hostAddr` 读。CPU RoCE 注册 HOST 或 HOST_PINNED 主机范围 |
| 受理 | 适配器独占 Ready 区域，清除旧 magic，创建 nonce 和完成信号。Scheduler 识别查询输入，逻辑条目数为 1。受理成功返回 TaskId，明确未受理时归还缓冲区，不调用 Wait |
| 定向派发 | `SchedulerImpl::PrepareViewQuery` 在清空 `record.request` 前把上下文转入 `Task::viewQuery`，保留强引用。填充 `Task::io[0].buffer` 和一个 `SubTask`，设置全局 nodeId、`originalIndices={0}` 和单条结果槽。跳过业务 SelectSnapshot、Resolve、Split 和 RouteKeys，复用 Dispatch |
| 组包与选路 | Worker 通过 `PathRequest{nodeId, GetCustomInfo, {}}` 选路径，保留原有 SubTask 和 PathRequest 字段。单独构造 `SubBatch`，`realIoNum=1`、`retriesLeft=0`。从 Task 复制 nonce、previousEpoch，`batch.io.data[0]->buffer` 指向该条注册描述符。忽略业务 key、offset、kvns，不与其他任务合批 |
| 取密钥 | `BufferManager::Encode` 和 `hostwire::Encode` 均为此子命令允许一个 dataRkey。独立判断是否需要数据密钥，保持现有 Load/Store 的 Data 分类。Provider 的 `AcquireCommandResources` 按 handle 校验范围及传输上限，固定注册，按实际选中端口解析 `dataRkeys[0]` |
| 命令与回写 | `kv_protocol` 与 `kv_codec` 补充 SQE 编码和 CQE 解码。DPU 按容量检查完整帧，全部分段写完才返回成功 KV CQE。命令状态写入 WriteRsp，完整数据写入专用视图区 |
| 完成 | `WriteRspLooper` 确认命令和设备访问完成，`CompletionLooper` 回填结果，Scheduler 在确认排空后发布独立 settled 信号并完成任务。适配器校验后深拷贝为 M800ViewQueryResult，再生成 SourceView |

地址在客户端和线上有不同的表示。下列伪代码中的命令字段表示逻辑含义，实际 Opcode、子命令号、字段偏移和长度上限需与 DPU 共同确认。

```cpp
// 适配器保存本区域的注册记录，Provider 内部管理各端口的 MR。
writeBuffer->buffer = kv::Buffer{registered.region, registered.handle};

// Scheduler 只复制描述符，Task 中的查询上下文负责保活。
task.io[0].buffer = task.viewQuery->writeBuffer->buffer;

// Worker 选定路径后，Codec 使用两套独立的回写描述符。
const auto& buf = batch.io.data[0]->buffer;
sqe.response_buffer_addr = replyAddress;       // BufferManager 的 KV CQE 槽
sqe.response_mr_key = keys.replyRkey;          // CQE 区域的访问密钥
sqe.view_buffer_addr = buf.region.addr;        // 注册时使用的地址
sqe.view_buffer_length = buf.region.size;      // 校验长度字段可表示整块容量
sqe.view_buffer_mr_key = keys.dataRkeys.data[0]; // 当前发送端口的 rkey
```

不得把本地对象指针、MRHandle、tokenId 或首张网卡的固定 rkey 直接发给 DPU。需在 RoCE 建连时协商该命令，支持时将 `NegotiatedPath::maxIo[GetCustomInfo]` 设为 1。未协商、无匹配注册、超出路径或协议长度限制时返回明确错误。Host 到服务端的 TCP 控制连接仍需可达，单独验证 NPU 侧 RoCE 连通不足以证明建连成功。

分配或注册失败时，先注销已注册部分再释放，保留该集群的初版或最近成功视图并记日志，下轮重试初始化。未确认注销成功时保留资源。不能在 Provider 尚未就绪的配置解析阶段注册。

#### 等待与读取条件

刷新线程仅调用一次 `Wait(taskId, remainingMs, result)`。提交前预算耗尽则跳过。受理后即使已过期也以最小正值 1 ms 消费 TaskId 并丢弃逾期结果，0 表示 SDK 默认超时。不要在任务派发线程或完成线程阻塞等待。

**仅在 Wait 返回值、result.status 和 entryStatus[0] 均成功，已观察到 settled 且未逾期时，才从 memory.hostAddr 读取。** Provider 必须保证数据对 CPU 可见，必要时完成设备同步。单独的 RDMA 发送完成不代表 KV 命令成功。TaskResult 只携带状态和诊断信息，集群版本来自回写帧。解析结果独立拥有数据，不能引用可复用的区域。

#### 回写缓冲区的固定布局

![M800 RDMA Write 回写缓冲区布局，按地址依次为 48 字节帧头、P 字节单集群视图和未使用空间](assets/m800-view-query-buffer.svg)

以 `writeBuffer->memory.hostAddr` 为偏移 0，令 `P = payloadBytes`。有效帧长为 `48 + P` 字节，负载结束即为帧结束。`[48 + P, capacity)` 为未使用空间，不参与校验和解码。

**帧头与负载**

偏移和长度均以字节为单位。DPU 逐字段编码，Client 按下列偏移读取。所有多字节整数使用小端序，字段之间没有填充，禁止将缓冲区直接强转为 C++ 结构体。

```text
offset  size  field            // 字段含义
0       8     magic            // 帧起始标记，固定为 0x574549563030384D
8       4     formatVersion    // 回写协议版本，V1 固定为 1
12      4     headerBytes      // 帧头长度，V1 固定为 48，也是负载起始偏移
16      8     taskNonce        // DPU 回显的请求序号，须与本次提交值一致
24      8     sourceEpoch      // 目标集群的版本，0 无法推进 bootstrap
32      8     payloadBytes     // 负载长度 P，不含帧头
40      8     payloadChecksum  // 负载校验值，XXH64(payload, 0)
48      P     payload          // 单集群完整视图，从节点数开始
```

`magic` 的实际字节为 `4D 38 30 30 56 49 45 57`。`payloadChecksum` 仅覆盖负载，不覆盖帧头中的 `sourceEpoch` 等字段。Client 与 DPU 必须采用相同的布局，V1 解码器拒绝任何头长不等于 48 的响应。

**负载内部布局**

节点、命名空间及其成员分别按本地 ID 升序编码。地址按记录顺序保存，CM 自行选路。`repeat` 表示按前面的计数连续编码，不额外占用字节。

```text
M800ViewQueryPayload {
    uint32 nodeCount;            // 下方节点记录的数量
    repeat nodeCount {           // 每个节点包含 28 字节固定字段和变长地址列表
        uint64 localNodeId;      // 集群内唯一的节点 ID，供命名空间成员引用
        uint32 nodeType;         // 节点类型，M800 编码为 0
        uint64 nodeVersion;      // 该节点的版本号，与集群视图版本分别记录
        uint32 nodeState;        // 控制面节点状态，0 为 Up，1 为 Down
        uint32 endpointCount;    // 当前节点的地址记录数，至少为 1
        repeat endpointCount {   // 每个 IPv4 地址记录占 20 字节，IPv6 占 32 字节
            uint32 addressFamily; // IP 地址族，4 为 IPv4，6 为 IPv6
            uint32 addressBytes;  // 紧随其后的地址字节数，IPv4 为 4，IPv6 为 16
            bytes  address;       // 按网络字节序存放的原始 IP 地址，无终止符
            uint32 port;          // 服务端口，范围为 1 到 65535
            uint32 protocol;      // 传输协议，0 为 UB，1 为 RoCE，2 为 TCP
        }
    }
    uint32 kvnsCount;            // 所有节点记录之后的命名空间记录数
    repeat kvnsCount {           // 每个命名空间包含 8 字节固定字段和变长成员列表
        uint32 localKvnsId;      // 与 HashNamespace 同语义的 32 位 ID
        uint32 memberCount;      // 该命名空间的成员节点数，至少为 1
        repeat memberCount {
            uint64 localNodeId;  // 成员节点 ID，须能在上方节点目录中找到
        }
    }
}
```

解码时显式转换枚举，发起视图查询的路径须支持 RDMA Write。`localNodeId` 和 `localKvnsId` 转入本地类型前必须检查范围，禁止截断。`NodeView.viewServer` 由本地 `SourceConfig.name` 补齐。

**解码顺序**

1. 确认任务成功且回写已排空，再检查 `capacity >= 48`。读取固定帧头，核对 magic、版本、头长和任务序号。
2. 先验证 `payloadBytes <= capacity - 48`，再取 `[48, 48 + payloadBytes)` 上的全部字节，计算 `XXH64(payload, 0)`。与 `payloadChecksum` 不符时丢弃整帧，保留 `lastGood`。
3. 从负载读取节点数，遍历完所有节点及地址后再读取命名空间数。逐项读取前先验证剩余长度，按 `count <= remaining / 最小记录长度` 限制分配，变长字段逐个检查。要求完整消费负载，拒绝未知枚举、空目录、无地址节点、重复节点或 KVNS 定义、空成员列表和悬空引用。同一 KVNS 内重复的成员由 Router 排序去重。
4. 所有校验通过后，从帧头取得 `sourceEpoch`，与解码出的节点目录和成员列表一起提交。`SourceView` 中的节点和成员都使用集群本地 ID。全局节点映射、GlobalEpoch、Router、连接状态和进程指针均不写入本帧。

**单节点联调样例**

集群 `m800-prod-a`，`taskNonce=42`，`sourceEpoch=7`，节点 11 为 Up、M800、`nodeVersion=3`，唯一地址为 `10.10.0.11:6000/roce`。为便于核对字节，此例直接指定线上 KvnsId 为 1001，仅包含节点 11，与第 3.1 节的配置示例独立。

| 绝对字节范围（左闭右开） | 内容 | 字节数 |
| --- | --- | --- |
| `[0,48)` | 帧头，含请求序号、集群版本、负载长度和校验值 | 48 |
| `[48,52)` | 节点数 1 | 4 |
| `[52,80)` | 节点 11 的固定字段，含 endpoint 数 | 28 |
| `[80,100)` | IPv4 endpoint，地址为 `0A 0A 00 0B`，端口为 `70 17 00 00` | 20 |
| `[100,112)` | namespace 数 1、32 位 ID 1001、成员数 1 | 12 |
| `[112,120)` | 成员节点 11 | 8 |

因此 `payloadBytes=72`，有效帧长为 120 字节，`payloadChecksum=0x160ec5dd865ddca5`。若可写容量只有 119 字节，DPU 通过 KV CQE 返回容量不足，不执行部分写入。Client 保留旧视图，记录可用容量和错误。DPU 记录所需容量，以便扩大配置并重新初始化。

#### 回写缓冲区的生命周期与错误处理

**等待超时会消耗 TaskId，设备仍可能写入。** 受理前为每次尝试创建独立的 `ViewQueryCompletion`，初始 `settled=false`。Scheduler 在该次尝试的全部设备写入及本地访问结束后，以 release 语义置位并唤醒等待者。受理后若派发失败且确认没有下发 IO，也要置位。即使等待方已超时，完成路径仍持有该信号和缓冲区。适配器以 acquire 语义检查信号，不对同一 ID 再次调用 `Wait` 或 `GetFinished`。`Check`、请求取消、超时和 nonce 匹配均不能证明设备已停止访问。

| 状态 | 允许的操作 | 转移条件 |
| --- | --- | --- |
| `Ready` | 独占缓冲区并提交 | 受理成功进入 `InFlight`，明确未受理则保持 `Ready` |
| `InFlight` | 等待一次任务结果 | 成功且已排空进入 `Completed`。失败且已排空直接回 `Ready`。尚未排空进入 `Quarantine` |
| `Completed` | 校验并深拷贝响应 | 无论解码成功或失败，读者退出后回 `Ready` |
| `Quarantine` | 只检查本次 `settled`，禁止读取、清空、重提、注销和释放 | 确认排空后丢弃旧响应，回 `Ready` |

`Close` 先禁止新提交，等待刷新线程退出及未决访问排空，再调用 `UnregisterRegions` 注销所有注册，最后释放内存。排空期间 Scheduler 的完成路径和 Provider 必须仍可运行。排空或注销未确认时保留资源并报告错误，禁止提前释放。

| 失败位置 | 诊断分类 | 处理 |
| --- | --- | --- |
| 初始化 | `VIEW_QUERY_BUFFER_ALLOC_FAILED`、`VIEW_QUERY_BUFFER_REGISTER_FAILED` | 回收已初始化资源，保留该 source 的初始视图 |
| 提交或等待 | `VIEW_QUERY_TASK_SUBMIT_FAILED`、`VIEW_QUERY_WAIT_TIMEOUT`、`VIEW_QUERY_STATUS_FAILED` | 不读内存，保留底层错误，按排空状态处理 |
| 响应 | `VIEW_QUERY_BUFFER_TOO_SMALL`、`VIEW_QUERY_STALE_WRITE`、`VIEW_QUERY_CHECKSUM_MISMATCH`、`VIEW_QUERY_RESPONSE_INVALID` | 分别报告容量不足、nonce 不符、校验和错误、格式或成员非法。整帧丢弃 |

### 3.5 ViewManager 生命周期和发布

```cpp
explicit ViewManager(std::unique_ptr<LocalViewExchange> local = nullptr);
Status Init(const ViewConfig&);
Status InitQueryResources(Scheduler&, TransportProvider&); // 动态 Master 的资源准备
Status RegisterViewUpdateListener(ViewListener&);
Status Start();         // 构造并通知本地首版，动态 Master 随即发布配置视图到共享文件
Status StartRefresh();  // Scheduler 启动成功后开启定时循环，首次到期才执行刷新
Status Stop();
```

- `Init` 校验并建立逻辑状态。KvClientInstance 初始化 BufferManager、Provider、CM、Transport，依次注册 Transport、CM。允许同类多个对象，启动前重复注册同一对象返回 OK 且只调用一次。禁止 listener 重入 ViewManager。
- `Start` 构造首版。聚合后先校验成员和全局身份，调用 `Router::BuildConfigured` 构建候选表。按顺序在当前线程同步调用 `Status ViewListener::NotifyViewUpdate(SnapshotRef)`。首个失败即中断，不推进已发布版本，不回滚此前已接受的接收方。重试同一候选时接收方需允许重复通知。首版失败向初始化调用方返回错误。
- 全部回调成功后记录已发布 GlobalEpoch。**启用同机共享的动态 Master 在 `Start()` 内立即调用 `LocalViewExchange::Publish` 写入 bootstrap**，完成本次写入尝试后再返回。写失败保留待写副本并继续启动。静态模式和 Slave 均不写共享文件。
- CM 接受通知后可异步准备连接并更新自身缓存。KvClientInstance 等待 CM 首次发布后启动 Scheduler。CM 已发布不代表所有路径均已连通。
- **动态 Master 首轮按定时器触发。** `Scheduler::Start` 成功后，KvClientInstance 调用 `ViewManager::StartRefresh()` 启动后台定时循环。刷新线程先等待一个完整的 `refresh.interval.minute`，到期后才调用 `Refresh()` 查询 DPU。等待期间 Master 使用 bootstrap 提供服务。若 Scheduler 启动失败或首次到期前收到停止请求，则不提交查询。
- 首轮与后续轮次共用同一个串行循环。每轮完成查询、聚合、本地通知和必要的共享写入后，无论成功或失败，都等待配置间隔再开始下一轮。待写文件即使没有新版本也要重试。每个 ViewManager 同时最多执行一轮，无额外触发或补跑。Slave 已在 `Start()` 读取首版，`StartRefresh()` 只启动周期轮询。静态模式不调用 `StartRefresh()`。
- `Stop` 先阻止新刷新和提交，唤醒刷新线程并等待其退出，等待回调退出，完成各适配器 Close。排空期间保持完成路径可运行。其后依次停止 Scheduler、Transport、CM，再关闭 Provider 并释放关联资源。排空失败时保留必要的完成路径和资源，报告错误后允许重试关闭。支持重复 Stop，析构后不再通知。

**允许的原地修改**仅限视图模块依据控制面信息调用 `SetNodeViewState` 更新 Up 或 Down，未知节点返回 NOT_FOUND。Snapshot 的所有状态读写使用同一同步机制，例如每个 Snapshot 的读写锁，读取、比较、复制和序列化时也须遵守。禁止在锁外长期借用可变化的状态。成员、endpoint、路由表与版本仍随新 Snapshot 替换。CM 连接健康变化不会写回节点状态。

原地修改只影响该 Snapshot 的状态字段，不改变 lastGood、GlobalEpoch 或已保存的 SharedView，不触发通知、Router 重建或文件重写。Transport 在下一次新版本通知时才更新队列，期间可能继续向刚标记 Down 的节点发送，或暂时不能向刚恢复 Up 的节点发送。SnapshotDiff 以节点 ID 判断增删，以节点类型和 IP、端口集合判断连接变更，忽略地址顺序。连接和 QP 排空由下游负责。

### 3.6 同机 TP 的 LocalViewExchange

```cpp
Status Publish(const SharedView&);
Status Read(SharedView&, std::optional<GlobalEpoch> knownEpoch = std::nullopt);
```

每个 TP 作业启动时生成唯一的 `view.exchange.name`，同一作业所有进程共享。名称长度 1～128，仅含字母、数字、点、下划线和连字符。各进程须能访问同一挂载点，使用相同有效 UID。路径为 `/dev/shm/kvclient-<uid>-<name>`。作业退出后由作业管理方清理，避免新作业读到旧文件。

**首次共享直接使用配置视图。** Master 聚合所有配置集群的节点和 KVNS 成员关系，各集群的 sourceEpoch 均为 0，GlobalEpoch 按第 3.2 节的动态规则计算。首版建表完成且本地监听器全部接受后，Master 将这份 SharedView 写入 KVC1 文件。Slave 读取文件即可独立建表，无需等待 DPU 返回正版本。

**后续刷新只发布通过本地通知的新版本。** 各集群独立更新 lastGood，未取得更高版本的集群保留原结果。GlobalEpoch 未变化且没有待写副本时，保留现有文件。写入失败时保留本地版本与待写的逻辑 SharedView 副本，不持有 SnapshotRef。下一轮即使所有查询都失败，也重试待写副本。期间若有更新的本地发布，用最新副本替换待写副本。构造或通知失败的候选不得替换待写副本。

KVC1 使用空白分隔的十进制数和 `std::quoted` 字符串。按计数依次读取以下记录，各节点的 endpoint 及属性紧随所属记录。文件只含全局逻辑数据，无 Router、指针、内存注册句柄或 DPU 回写帧。

```text
KVC1 globalEpoch nodeCount kvnsCount
  nodeId nodeType nodeVersion state "viewServer" endpointCount
    "ip" port protocol numaNode "hcaName" hcaPort attrCount
      "key" "value"
  kvnsId memberCount globalNodeId ...
```

写入同目录临时文件，全部写完并成功关闭后通过 rename 原子替换。失败删除临时文件，旧文件继续可读。Slave 打开普通文件，校验属主、非空和 64 MiB 上限，使用同一文件描述符检查版本并读取正文。已有版本与文件头相同则跳过。解析时校验记录数、枚举、成员及剩余字节，随后在本进程构建 Router 并通知 listener。启动时缺失或无效直接失败，由上层重试初始化。运行时读取、建表或通知失败不推进本地版本。

## 4. 主要流程时序图

### 4.1 配置首版与启动顺序

```plantuml
@startuml
title Master 先共享配置首版，首个刷新间隔到期后查询 DPU
participant KvClientInstance as C
participant ViewManager as M
participant DPUViewAdaptor as A
participant TransportProvider as P
participant LocalViewExchange as X
participant Transport as T
participant ConnectionManager as CM
participant Scheduler as Q
C -> M : 解析并校验配置，建立各集群的初始结果
C -> P : 准备业务缓冲区并初始化 Provider
C -> CM : 启动连接管理
C -> T : 启动传输
C -> M : 依次注册 Transport 和 CM 两个监听器
opt 动态 Master
  C -> M : 注入查询所需的 Scheduler 和 Provider
  loop 每个 M800 集群
    M -> A : 按至少 1000 个节点核算容量
    A -> P : 分配内存并注册
    P --> A : 保存注册记录，失败则清理并等待重试
  end
end
C -> M : 启动并构造本进程首版
activate M
alt 动态 Slave
  M -> X : 读取本次作业的共享文件
  X --> M : 返回完整视图或错误
  break 缺失或无效
    M --> C : 初始化失败，由上层稍后重试
  end
else 静态或动态 Master
  M -> M : 聚合配置，按模式设置 GlobalEpoch
end
M -> M : 校验并构建首版路由表
M -> T : 先创建节点队列
T --> M : 接受后继续
M -> CM : 提交首版候选
CM --> M : 接受通知
opt 动态 Master 已启用同机共享且全部本地监听器接受
  M -> X : 将全部配置集群的 bootstrap 写入 KVC1 临时文件
  X -> X : 写完并关闭后原子替换共享文件
  alt 写入成功
    X --> M : 配置首版已可供 Slave 读取
  else 写入失败
    X --> M : 返回错误
    M -> M : 保留待写副本，继续启动
  end
end
M --> C : 本进程首版处理完成
deactivate M
C -> CM : 等待首个可选 Snapshot
CM --> C : 首版已发布
C -> Q : 启动任务调度
Q --> C : Scheduler 已可受理任务
alt 动态 Master
  C -> M : 调用 StartRefresh，启动后台定时循环
  M --> C : 开始计时，Master 使用配置首版提供服务
  ... 等待一个完整的刷新间隔 ...
  M -> M : 定时器首次到期，执行首轮 Refresh
  loop 逐个集群独立计时
    M -> A : 由 ViewServer 选择节点并查询完整视图
    A -> Q : 提交定向查询并等待完成
    Q --> A : 返回命令状态
    A --> M : 经 ViewServer 更新 lastGood，失败保留原值
  end
  opt GlobalEpoch 变化
    M -> M : 按第 4.3 节建表并通知，成功后更新待写副本
  end
  opt 已启用同机共享且存在待写副本
    M -> X : 发布最新本地视图，或重试未写成功的配置首版
    X --> M : 成功清除待写副本，失败留到下一轮
  end
  M -> M : 首轮结束后等待配置间隔，再进入下一轮
else 动态 Slave
  C -> M : 启动定时轮询，间隔到期后再读共享文件
else 静态模式
  C -> C : 初始化完成，不启动刷新线程
end
@enduml
```

图中 Master 和 Slave 分支对应不同进程。**Slave 在配置首版写入成功后即可初始化**，无需等待 Master 的 Scheduler 启动或首轮 DPU 查询完成。若启动时文件尚不可用，Slave 初始化直接失败，由上层重试。若文件已被动态版本替换，Slave 直接使用当前有效版本。Master 本地提供服务仍需等待 CM 发布首版及 Scheduler 启动成功。

本地首版建表、通知或 Scheduler 启动失败时，停止后续启动步骤并回收资源。后台首轮查询、聚合或通知失败时，Master 继续使用已发布的本地视图，按第 4.3 节规则在下一轮重试。若仅文件写入失败，保留本地新版本和待写副本。

### 4.2 单个节点的查询与回写

```plantuml
@startuml
title 单个 ViewServer 向一个节点查询全量视图
participant ViewServer as S
participant DPUViewAdaptor as A
participant Scheduler as Q
participant "Transport / Provider" as T
participant DPU as D
participant "本集群注册内存" as B

S -> A : 查询指定全局节点，传入上次版本和集群截止时间
activate A
A -> A : 独占 Ready 缓冲区，创建 nonce 和完成信号
A -> Q : SubmitViewQueryAsync(request, taskId)
Q --> A : 受理状态和 taskId
break 明确未受理
  A --> S : 归还缓冲区，返回错误
end
A -> Q : Wait(taskId, remainingMs, result)
activate Q
Q -> T : 携带 io[0].buffer 派发一个子任务
break 节点队列不活跃
  T --> Q : 未下发，快速失败并确认排空
  Q --> A : 结束等待，返回单条失败结果
  A --> S : 有预算时可尝试下一节点
end
T -> T : CM 选连接与 QP，Provider 按端口取密钥
T -> D : 发送 nonce、版本提示、CQE 与视图回写描述符
alt 任务成功且未超时
  D -> D : 计算负载 XXH64 并填入帧头
  D -> B : RDMA Write 48 字节帧头和完整负载
  D --> T : 写入完成后返回成功 KV CQE
  T -> T : 确认 CPU 可见且无后续写入
  T --> Q : 完成子任务
  Q -> Q : 发布 settled 和任务结果
  Q --> A : Wait 成功，任务成功
  A -> B : 检查帧头和长度，读取有效负载
  B --> A : 本次响应字节
  A -> A : 比较负载 XXH64 和 payloadChecksum
  alt 校验通过
    A -> A : 解码并深拷贝，归还缓冲区
    A --> S : 完整 SourceView
  else 校验失败
    A --> S : 丢弃整帧，归还缓冲区
  end
else 等待超时且仍有在途写入
  Q --> A : TIMEOUT，ID 已消费
  A --> S : 隔离缓冲区，本轮保留 lastGood
  D -> B : 可能迟到的写入
  T --> Q : 确认全部访问已结束
  Q -> Q : 置位独立的 settled 信号
  A -> A : 观察到 settled 后恢复 Ready，丢弃旧结果
else 命令失败或容量不足
  D --> T : KV CQE 返回错误
  T --> Q : 上报命令状态
  Q --> A : 返回失败状态
  A --> S : 不读缓冲区，按排空状态处理
end
deactivate Q
deactivate A
@enduml
```

`Wait` 与异步派发可以重叠。图中 DPU 到内存的箭头传输完整视图，Scheduler 到适配器的返回箭头仅传递完成状态。超时后由完成路径独立结束旧任务，适配器在下一次尝试或关闭时检查排空信号。图中的迟到写入用于说明隔离期间可能发生的情况，不要求出现一次写入才能解除隔离。

### 4.3 聚合、通知与文件重试

配置首版的共享写入见第 4.1 节。以下流程在定时器每次到期时执行。例如 `refresh.interval.minute=5`，Master 在 10:00:00 启动定时循环，首次 DPU 查询在 10:05:00 发起。若首轮于 10:05:08 结束，则第二轮在 10:10:08 开始。Slave 独立轮询，不参与 Master 的计时。

```plantuml
@startuml
title 每个集群独立计时，本地发布完成后再共享
participant "Master ViewManager" as M
participant ViewServer as S
participant Router as R
participant Transport as T
participant ConnectionManager as CM
participant LocalViewExchange as X
participant "Slave ViewManager" as L
loop 按集群串行刷新
  M -> S : 为当前集群设置独立截止时间
  activate S
  S -> S : 随机尝试节点，含 Down，成功即停止
  S --> M : 高版本立即更新 lastGood，失败保留旧结果
  deactivate S
end
M -> M : 按 SourceId 排序计算 GlobalEpoch
opt 不同于上次本地发布版本
  M -> R : 聚合校验通过后构建本地路由表
  R --> M : 构建结果
  opt 建表成功
    M -> T : 先通知节点队列变化
    T --> M : 返回处理状态
    opt Transport 接受
      M -> CM : 再提交通知
      CM --> M : 返回受理结果
      opt 全部回调成功
        M -> M : 记录发布版本，启用共享时保存最新待写副本
      end
    end
  end
end
opt 有待写副本，包括首次写入失败的 bootstrap
  M -> X : 写入临时文件并原子替换
  X --> M : 成功清除待写副本，失败留到下轮
end
loop 已启动的 Slave 定时轮询
  L -> X : 按已发布的 GlobalEpoch 检查文件
  X --> L : 新全局视图、无变化或读取错误
  opt 取得有效新版本
    L -> L : 本地建表并依次通知本进程 Transport 和 CM
  end
end
@enduml
```

例如 A 从 7 升至 8，B 仍为 0。若 Transport 拒绝通知，则 A 的 lastGood 为 8，本地发布仍对应 (7, 0)，CM 未收到本轮候选。下轮即使 A 返回同版本，也应继续尝试发布 (8, 0)。若本地发布成功但文件替换失败，Master 保持 (8, 0)，Slave 暂用旧版，下轮仅重试共享写入或改写更新的已发布版本。

## 5. 拆分实现 Shard

| Shard | 实现边界 | 独立验证与验收条件 |
| --- | --- | --- |
| V1 公共模型 | 节点、成员、SnapshotDiff 和状态访问 | 纯内存测试增删、地址重排、状态并发读写、未知节点错误和原地变更不触发队列更新 |
| V2 M800 帧 | 独立编解码与容量计算 | 复算 120 字节样例和两个 1000 节点预算，覆盖 119 字节容量、截断、错误 nonce、错误校验和、非法枚举、计数溢出、悬空引用 |
| V3 资源和适配器 | 独占注册范围、Wait、解码及 Close | 用假 Provider 和 Scheduler 验证同集群复用、集群间隔离、部分注册失败、超时迟到写、排空前禁止复用及注销、深拷贝后可覆盖缓冲区 |
| V4 节点选择 | 单个 ViewServer 的候选和预算 | 注入随机序列、时钟和适配器，验证 Down 在候选内、不按地址循环、首个有效版本即停、隔离时跳过余下节点 |
| V5 聚合与版本 | 本地 ID 映射、KVNS 合并、lastGood 与发布版本 | 固定哈希向量，模拟两集群同节点号、来源名冲突、0→0、0→7、7→6、同版本异内容、仅升版本、全局碰撞去重、建表失败后重试 |
| V6 快照构造 | 聚合结果传入 Router，按值持有 | 替身注入未知节点及构造失败，确认不发布，旧任务路由表保持可用 |
| V7 通知 | 注册与同步调用顺序 | 两个同类型对象都收到同一引用，重复注册只调用一次，首个错误中断，下一轮可重试，析构后无回调 |
| V8 同机共享 | KVC1 编解码、原子替换与重试 | 临时目录验证本地首版通知失败不写文件，成功后 Slave 可直接从配置首版建表。首轮 DPU 全失败保留原文件，部分集群升级后原子替换。模拟短写和重命名失败，验证无新版本也重试、只写最新已发布副本、同版本跳过及跨作业隔离 |
| V9 生命周期 | 启动、单线程循环、停机回收 | 用假时钟验证先尝试写配置首版，再启动 Scheduler。启动失败、首个间隔到期前或等待期间停止时均无查询。首次到期只触发一轮，下一轮从上轮结束时重新计时。检查各集群独立超时和重复 Stop。静态和 Slave 不写文件、不分配查询内存，缺失文件时 Slave 初始化失败 |
| V10 配置 | 新增节点字段与原有扁平入口 | 分别解析三段视图配置，校验每个 KVNS 的成员和 32 位 ID，静态全局版本为 0，拒绝重复集群、重复本地节点、非法端口和容量溢出 |
| V11 任务与传输 | Scheduler、Worker、协议、Provider、DPU | FakeProvider 验证单 IO、无业务路由、无 Worker 自动重试、路径密钥、CQE 和数据地址分离、命令不支持、队列快速失败。真机验证多端口、分段回写、CPU 可见性、超时排空和容量上限 |
