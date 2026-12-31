# KV Client 视图管理模块设计

本文定义 KVClient 的视图初始化、M800 全量查询、跨集群聚合与不可变 Snapshot 发布。动态模式下，Master 从 DPU 获取单集群视图，Slave 从共享内存读取聚合视图。

## 1. 定位和边界

视图管理模块负责从静态配置或一个以上动态 View Server 获取节点成员关系，合并来源、分配全局 NodeId、维护全局 epoch、构造带 Router 的不可变 Snapshot，并向 ConnectionManager、Transport 和其他 listener 发布同一个候选 Snapshot。ViewManager 不持有发布后的 Snapshot，接收方自行持有和管理生命周期。

模块不负责 key 到 Node 的具体路由算法、连接建立、QP 选择、普通业务请求调度或响应聚合。M800 的视图查询会复用 Scheduler 的任务提交、Wait 和 RDMA Write 回写通路，但这是 ViewAdaptor 使用 Scheduler 的内部依赖，ViewManager 不感知任务、RDMA 或回写细节。每个 ViewServer 对应一个独立集群，多个 ViewServer 可以属于相同或不同 Target 类型，ViewManager 负责聚合所有集群视图。M900 适配器暂不进入第一阶段实现。

## 2. 数据结构定义

### 视图与单集群查询的数据模型

```cpp
enum class ViewRole { Master, Slave };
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

enum class SharedViewState : uint32_t { Empty, Writing, Ready };

struct SharedViewHeader {
    uint64_t magic;
    uint32_t formatVersion;
    SharedViewState state;
    uint64_t generation;
    uint64_t payloadSize;
    uint64_t payloadChecksum;
    GlobalEpoch globalEpoch;
};

// One source is one independent cluster. The source epoch belongs to that cluster only.
struct SourceView {
    SourceId sourceId;
    uint64_t sourceEpoch;
    GlobalView view;
};

struct SourceHealth {
    SourceId sourceId;
    bool stale;
    uint64_t lastSuccessTimeMs;
    ErrorCode lastError;
};

// M800's complete view query result after Scheduler/RDMA details are hidden by the adaptor.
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
    uint64_t sourceEpoch;      // 该集群的视图版本，允许为 0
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

// 每个 M800 ViewServer 独占一块内存。同一区域可有多张网卡的注册记录。
struct ViewQueryWriteBuffer {
    std::byte* address{nullptr};                  // CPU 读取回写帧的本地首地址，偏移 0
    std::size_t capacity{0};                      // 注册区域总字节数，含未使用空间
    std::vector<RegisteredMemory> registrations;  // 同一区域在各网卡上的本地注册记录
};

// 本地任务描述符。一次查询持有一个独立的完成信号和缓冲区引用。
struct ViewQueryTaskContext {
    SourceId sourceId;
    NodeId targetNode;
    NodeEndpoint endpoint;
    std::optional<uint64_t> previousEpoch;
    TimePoint deadline;
    uint64_t taskNonce;
    std::shared_ptr<ViewQueryWriteBuffer> writeBuffer;
    std::shared_ptr<ViewQueryCompletion> completion;
};
```

### 配置与快照

```cpp
struct SourceConfig {
    // Stable identity of one ViewServer/cluster, not a view version.
    SourceId id;
    std::string name;
    Target target;
    std::vector<KvnsId> bootstrapKvnsIds;
    std::vector<NodeView> bootstrapNodes;
    std::unordered_map<KvnsId, std::vector<NodeId>> bootstrapKvnsMembers;
    std::vector<NodeEndpoint> seeds;
    std::size_t viewQueryBufferSize{0};  // 本集群按 1000 节点核算并对齐后的实际容量
};

struct ViewConfig {
    ViewMode mode;
    ViewRole role;
    std::vector<SourceConfig> sources;
    GlobalView staticView;
    size_t virtualNodes;
    std::chrono::milliseconds refreshInterval;
    std::chrono::milliseconds refreshTimeout;
    std::string sharedMemoryName;
    size_t sharedMemorySize;
    std::chrono::milliseconds sharedMemoryPollInterval;
};

struct SnapshotDiff {
    std::vector<NodeView> addViews;
    std::vector<NodeView> updateViews;
    std::vector<NodeId> deleteNodeIds;
};

struct Snapshot {
    // xxHash-based change fingerprint, not an ordering/version number.
    GlobalEpoch globalEpoch;
    GlobalView view;
    std::shared_ptr<const Router> router;
    std::vector<SourceHealth> sourceHealth;
};
using SnapshotRef = std::shared_ptr<const Snapshot>;
```

### 视图查询类图

```plantuml
@startuml
title M800 单集群查询的资源归属
class ViewManager {
  +Init(config)
  +Start()
  +Stop()
}
class ViewServer {
  -config : SourceConfig
  -lastGood : SourceView
  +GetAllView(out, deadline)
}
interface ViewAdaptor {
  +GetAllView(endpoint, previousEpoch, out)
}
class DPUViewAdaptor {
  +Init(config, scheduler, provider)
  +Close()
}
class ViewQueryWriteBuffer {
  +address
  +capacity
  +registrations
}
class ViewQueryTaskContext {
  +targetNode
  +endpoint
  +deadline
  +taskNonce
}
class ViewQueryCompletion
class Scheduler {
  +SubmitViewQueryAsync(request, taskId)
  +Wait(taskId, timeoutMs, result)
}
interface TransportProvider
class SourceView
class GlobalView
class Snapshot
ViewManager "1" *-- "0..*" ViewServer
ViewServer "1" *-- "1" ViewAdaptor
ViewAdaptor <|.. DPUViewAdaptor
DPUViewAdaptor "1" --> "1" ViewQueryWriteBuffer : 独占使用
DPUViewAdaptor ..> TransportProvider : 注册和注销
DPUViewAdaptor ..> Scheduler : 提交和等待
Scheduler --> ViewQueryTaskContext : 受理后持有
ViewQueryTaskContext --> ViewQueryWriteBuffer : 保活
ViewQueryTaskContext --> ViewQueryCompletion : 排空通知
ViewServer --> SourceView : 最近成功结果
SourceView *-- GlobalView : 本地 ID
ViewManager ..> Snapshot : 构造并发布
Snapshot *-- GlobalView : 全局 ID
@enduml
```

`SourceHealth` 只用于描述 ViewServer 拉取状态，包含 `SourceId`、`stale`、最近成功拉取时间和最近一次错误分类。它由 ViewServer 生成，不属于 ViewAdaptor 返回的 `SourceView`。它不表达 TCP/RoCE 连接状态，不参与 Router 选路，也不因 stale 状态变化单独触发 Snapshot 发布。

`SourceId` 与 `ViewServerId` 使用同一个稳定身份字段，表示一个 ViewServer 及其对应集群，不表示视图版本。`SourceId` 必须由 ViewConfig 显式配置，在同一个 ViewManager 内唯一，不能由 seed、IP、endpoint、数组下标或启动顺序生成。`SourceView::sourceEpoch` 才表示对应集群上报的视图版本。它不能与另一个 ViewServer 的 epoch 相加、比较或直接复用。ViewManager 按 `ViewServerId` 的稳定字节序排序，使用每个 source 的 `sourceEpoch` 进行字符串直接拼接，再对拼接结果计算 xxHash，所得值作为 `GlobalEpoch`。因此 `GlobalEpoch` 是弱变化指纹，只用于快速判断视图是否可能发生变化，不保证大小关系，也不能用于判断视图新旧。字符串直接拼接可能产生编码碰撞，且内容变化但 sourceEpoch 不变时无法由该值识别，因此实现不能把 GlobalEpoch 作为严格一致性证明，仍需基于规范化 source 内容判断是否发布 Snapshot。单个 source 的有效更新会触发新 Snapshot 发布。

`M800ViewQueryResult` 是协议适配层内部的完整结果，包含节点目录、namespace 成员列表和该 M800 集群的 sourceEpoch。ViewManager 只接收 `SourceView`。

ViewManager 聚合节点时使用 `(SourceId, LocalNodeId)` 作为内部节点身份主键，并将其确定性映射为稳定的 `GlobalNodeId`。同一个 source 内的 LocalNodeId 必须唯一。GlobalNodeId 不根据 endpoint 动态生成，因此 endpoint 变化不会导致节点身份漂移。

`GlobalNodeId` 使用 `xxhash64(fixedEncode(SourceId, LocalNodeId))` 生成。ViewManager 在构造 candidate 时维护映射表并检测碰撞。不同节点产生相同 GlobalNodeId 时，candidate 校验失败并拒绝发布，不通过随机分配或 endpoint 替代来解决碰撞。

`ViewServer` 保留最近一次成功结果 `lastGood`，当本轮所有地址失败时继续提供最近成功视图并标记 source stale。临时失败不会单独触发 Snapshot 发布。恢复成功并取得完整视图后，按 source 更新规则重新聚合并发布 Snapshot。`Snapshot` 发布后严格不可变。节点状态变化时重新构造候选快照，旧任务继续使用原快照。

静态模式和动态 Master 的首个 Snapshot 包含所有配置集群的 bootstrap 视图，各集群 `sourceEpoch=0`。动态 Slave 只接受共享内存中的有效首版，缺失时拒绝服务。

## 3. 接口定义和上下游契约

### ViewAdaptor

```cpp
class ViewAdaptor {
public:
    virtual ~ViewAdaptor() = default;
    virtual Status GetAllView(const NodeEndpoint&, std::optional<uint64_t> previousEpoch,
                              SourceView&) = 0;
};
```

`Init`、`Close` 和 RDMA 注册属于 M800 适配器。ViewServer 和适配器共享该集群的本地调用上下文 `ViewQueryAttempt{targetNode, deadline}`。ViewServer 在串行调用前填入目标节点和本轮绝对截止时间，适配器在提交时按值复制，两者均不让异步任务引用该临时上下文。`GetAllView` 每次只查一个 endpoint，失败时保持输出参数原值。

第一阶段只要求完整视图拉取。`previousEpoch` 是优化提示，不是提交条件。没有值时必须拉取完整视图。有值时适配器可以向 DPU 查询更新，或直接重新拉取完整视图。即使底层将来支持增量，适配器也必须在返回前合并为完整 `SourceView`，ViewManager 不处理协议增量。

### DPUViewAdaptor 视图查询任务

**动态 Master 初始化时，每个 M800 ViewServer 独立预留一块能容纳 1000 个节点完整视图的 RDMA Write 回写内存。** 同一集群的多个节点、多个 IP 和后续刷新轮次串行复用该区域。每次查询只取目标集群的完整视图，包含所有节点和所有 namespace 的成员关系。该区域与 Master 向 Slave 发布聚合视图的共享内存分开管理。

#### 按 1000 个节点预留容量

`ViewServer::Init` 在创建适配器前按本集群的规格计算一次容量。即使配置中只有两个启动节点，也按 1000 个节点预留。节点数超过 1000 时按实际配置数量计算。运行中只要整帧能放入缓冲区，就允许接收超过 1000 个节点的视图。

V1 的容量还取决于每个节点的地址数量和集群内的 namespace 数量。设 `N = max(1000, bootstrapNodes.size())`，`E` 取本集群所有启动节点中最大的 endpoint 数，`K` 取本集群配置的不同 KvnsId 数量。计算时按每个节点都有 `E` 个 IPv6 地址、每个 namespace 都包含全部 `N` 个节点预留。

| V1 组成 | 预留字节数 | 计算依据 |
| --- | ---: | --- |
| 帧头和负载公共字段 | 56 | 48 字节帧头和两个 4 字节计数（nodeCount、kvnsCount） |
| 节点目录 | `N × (28 + 32 × E)` | 每节点固定字段 28 字节，每个 IPv6 endpoint 最多 32 字节 |
| namespace 及成员 | `K × (12 + 8 × N)` | 每个 namespace 的 ID 和计数占 12 字节，每个成员 ID 占 8 字节 |

```text
requiredBytes = 56 + N * (28 + 32 * E) + K * (12 + 8 * N)
capacity      = alignUp(max(requiredBytes, configuredBytes), pageSize)
```

`configuredBytes` 取可选的 `view.query_buffer_size`，省略时为 0。该值只能增加预留量。`pageSize` 取运行环境的内存页大小。所有乘法、加法和向上对齐都要检查溢出，失败时在分配和注册前返回配置错误。将 `capacity` 写入 `SourceConfig::viewQueryBufferSize`，实际申请、MR 注册和任务下发均使用该值。

按下文动态 Master 示例、4 KiB 页且未配置额外容量计算，两个 ViewServer 合计预留 **176 KiB**，不含注册元数据和共享内存。

| 集群 | N | E | K | 完整帧预算 | 对齐后申请 |
| --- | ---: | ---: | ---: | ---: | ---: |
| `m800-prod-a` | 1000 | 2 | 2 | 108080 B | 110592 B（108 KiB） |
| `m800-prod-b` | 1000 | 1 | 1 | 68068 B | 69632 B（68 KiB） |

若部署预期的 endpoint 或 namespace 数量超过启动配置，按预期上限代入公式，用 `view.query_buffer_size` 提高预留量。运行中 DPU 按实际编码长度检查容量，超出时返回 `VIEW_QUERY_BUFFER_TOO_SMALL`，禁止截断或部分写入。ViewServer 保留 `lastGood`，不得在任务仍在途时更换回写地址。

#### 初始化与资源归属

1. `KvClientInstance` 在 Provider 就绪后向 M800 适配器工厂注入 Scheduler 和 TransportProvider。`ViewServer::Init` 创建自己的 `DPUViewAdaptor`，由它按本集群计算出的 `capacity` 分配页对齐、CPU 可读、支持远端写的主机内存。
2. 通过 `TransportProvider::RegisterRegions` 注册该范围，保存全部注册记录。一个地址可在多张网卡注册。传输层按实际发送路径解析对应的远端地址和访问凭据，禁止直接将本地指针、`MRHandle` 或 `tokenId` 当作远端密钥。路径无法访问该区域时拒绝提交到设备。
3. 分配或注册失败时先注销已成功的注册，再释放内存。该 source 保留 bootstrap 并标记 stale，后续刷新先重试初始化。初始化成功后进入 `Ready`，等 Scheduler 开始接收任务后再发起首轮查询。静态模式和动态 Slave 不申请该内存。

#### 提交与等待契约

```cpp
// Scheduler 内部拟新增的定向提交入口。
Status SubmitViewQueryAsync(const ViewQueryTaskContext& request, TaskId& taskId);
// 复用 Scheduler 的一次性等待接口。
Status Wait(TaskId taskId, std::uint64_t timeoutMs, TaskResult& result);
```

建议使用 `Command::GetCustomInfo` 携带 M800 全量视图查询子命令 `GetAllView`。子命令编码和回写格式需由 Client 与 DPU 共同实现。一次请求对应一个定向子任务，跳过业务 key 解析和 Router 分片，不与普通 KV 请求合批。由 ViewServer 选择目标，Scheduler 和 Transport 必须保留指定的节点及 endpoint，不能自行切换到另一节点。

| 任务字段 | 传递与使用规则 |
| --- | --- |
| `sourceId`、`targetNode`、`endpoint` | 从集群节点目录解析目标全局 NodeId 和有序地址。提交前校验目标路径属于该 source。完成时核对任务与路径绑定，从本地上下文取得 SourceId。响应不携带集群身份，部署需确保 endpoint 归属正确 |
| `previousEpoch` | 可选提示，存在位与数值分开编码。缺省和显式 0 均允许，成功时均返回全量结果 |
| `taskNonce` | 同一 KVClient 的各 ViewServer 从统一序列分配每次尝试的非零 64 位序号，响应必须回显。`TaskId` 仅供本地等待使用 |
| `writeBuffer` | 提交时持有地址、容量和注册记录。传输层向 DPU 发送当前路径的 `remoteAddress`、`remoteKey` 和 `capacity`，不传本地对象 |
| `deadline`、`completion` | 本地单调时钟截止时间和独立的排空信号，二者均不序列化 |

1. 适配器取得 `Ready` 缓冲区，清除旧头部的 magic，生成 nonce，提交任务。受理失败且保证未下发时直接归还缓冲区。受理成功时 Scheduler 复制任务上下文，返回有效 `TaskId`，在所有物理尝试结束前持有缓冲区引用。同一任务的物理重试也必须串行，上一尝试可能继续写入时禁止重发。
2. 适配器在刷新线程调用一次 `Scheduler::Wait(taskId, timeoutMs, result)`，不占用负责派发或完成通知的线程。等待预算使用本轮剩余毫秒数。提交前预算耗尽则不提交。提交后即使预算已耗尽也用最小正值 1 ms 消费 ID，丢弃逾期结果。`timeoutMs=0` 会选择默认超时，不能用于表达截止。
3. DPU 从同一版集群视图编码负载，检查容量后计算 `XXH64(payload, 0)` 并填入帧头。全部 RDMA Write 分段写完后才能返回成功的 KV 命令 CQE。查询失败或容量不足通过 KV CQE 返回错误，由 Transport 解码并传递给 Scheduler。单独的 RDMA 发送完成不能作为命令成功的依据。Transport 必须保证数据先于完成通知对 CPU 可见，必要时完成设备同步。Scheduler 还须确认该任务及重试都不会再写该区域，才向等待方报告成功。
4. **仅当 `Wait` 返回值和 `result.status` 都成功、单条命令状态也无错误、已观察到 `settled=true` 且未逾期时，适配器才能从 `writeBuffer->address` 读取帧。** `TaskResult` 仅携带任务状态和诊断信息。`queryResult` 和 `TaskResult::epoch` 均不提供集群视图或 `sourceEpoch`。适配器校验后深拷贝为 `M800ViewQueryResult`，再构造 `SourceView`，不让任何引用指向可复用内存。

#### 回写缓冲区的固定布局

![M800 回写缓冲区布局，含 48 字节帧头、变长单集群视图和未使用空间](assets/m800-view-query-buffer.svg)

以 `writeBuffer->address` 为偏移 0，令 `P = payloadBytes`。有效帧长为 `48 + P` 字节，负载结束即为帧结束。`[48 + P, capacity)` 为未使用空间，不参与校验和解码。

**帧头与负载**

偏移和长度均以字节为单位。DPU 逐字段编码，Client 按下列偏移读取。所有多字节整数使用小端序，字段之间没有填充，禁止将缓冲区直接强转为 C++ 结构体。

```text
offset  size  field            // 字段含义
0       8     magic            // 帧起始标记，固定为 0x574549563030384D
8       4     formatVersion    // 回写协议版本，V1 固定为 1
12      4     headerBytes      // 帧头长度，V1 固定为 48，也是负载起始偏移
16      8     taskNonce        // DPU 回显的请求序号，须与本次提交值一致
24      8     sourceEpoch      // 目标集群的视图版本，允许为 0
32      8     payloadBytes     // 负载长度 P，不含帧头
40      8     payloadChecksum  // 负载校验值，XXH64(payload, 0)
48      P     payload          // 单集群完整视图，从节点数开始
```

`magic` 的实际字节为 `4D 38 30 30 56 49 45 57`。`payloadChecksum` 仅覆盖负载，不覆盖帧头中的 `sourceEpoch` 等字段。Client 与 DPU 必须采用相同的布局，V1 解码器拒绝任何头长不等于 48 的响应。

**负载内部布局**

节点、命名空间及其成员分别按本地 ID 升序编码。每个节点的 endpoint 保留原始顺序，供下一轮查询使用。`repeat` 表示按前面的计数连续编码，不额外占用字节。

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
    repeat kvnsCount {           // 每个命名空间包含 12 字节固定字段和变长成员列表
        uint64 localKvnsId;      // 集群内的命名空间 ID
        uint32 memberCount;      // 该命名空间的成员节点数，至少为 1
        repeat memberCount {
            uint64 localNodeId;  // 成员节点 ID，须能在上方节点目录中找到
        }
    }
}
```

解码时显式转换枚举，发起视图查询的路径须支持 RDMA Write。`localNodeId` 和 `localKvnsId` 转入本地类型前必须检查范围，禁止截断。`NodeView.viewServer` 由本地 `SourceConfig.name` 补齐，未指定名称时使用配置中的集群 id 文本。

**解码顺序**

1. 确认任务成功且回写已排空，再检查 `capacity >= 48`。读取固定帧头，核对 magic、版本、头长和任务序号。
2. 先验证 `payloadBytes <= capacity - 48`，再取 `[48, 48 + payloadBytes)` 上的全部字节，计算 `XXH64(payload, 0)`。与 `payloadChecksum` 不符时丢弃整帧，保留 `lastGood`。
3. 从负载读取节点数，遍历完所有节点及地址后再读取命名空间数。逐项读取前先验证剩余长度，按 `count <= remaining / 最小记录长度` 限制分配，变长字段逐个检查。要求完整消费负载，拒绝未知枚举、空目录、无地址节点、重复 ID、空成员列表、重复成员和悬空引用。
4. 所有校验通过后，从帧头取得 `sourceEpoch`，与解码出的节点目录和成员列表一起提交。`SourceView` 中的节点和成员都使用集群本地 ID。全局节点映射、GlobalEpoch、Router、连接状态和进程指针均不写入本帧。

**单节点联调样例**

集群 `m800-prod-a`，`taskNonce=42`，`sourceEpoch=7`，节点 11 为 Up、M800、`nodeVersion=3`，唯一地址为 `10.10.0.11:6000/roce`。namespace 1001 仅包含节点 11。

| 绝对字节范围（左闭右开） | 内容 | 字节数 |
| --- | --- | --- |
| `[0,48)` | 帧头，含请求序号、集群版本、负载长度和校验值 | 48 |
| `[48,52)` | 节点数 1 | 4 |
| `[52,80)` | 节点 11 的固定字段，含 endpoint 数 | 28 |
| `[80,100)` | IPv4 endpoint，地址为 `0A 0A 00 0B`，端口为 `70 17 00 00` | 20 |
| `[100,124)` | namespace 数、1001、成员数和节点 11 | 24 |

因此 `payloadBytes=76`，有效帧长为 124 字节，`payloadChecksum=0x62c345e44bd74afc`。若可写容量只有 123 字节，DPU 通过 KV CQE 返回容量不足，不执行部分写入。Client 保留旧视图，记录可用容量和错误。DPU 记录所需容量，以便扩大配置并重新初始化。

#### 回写缓冲区的生命周期与错误处理

**等待超时会消耗 TaskId，设备仍可能写入。** 受理前为每次尝试创建独立的 `ViewQueryCompletion`，初始 `settled=false`。Scheduler 在该次尝试的全部设备写入、重试及本地访问结束后，以 release 语义置位并唤醒等待者。受理后若派发失败且确认没有下发 IO，也要置位。即使等待方已超时，完成路径仍持有该信号和缓冲区。适配器以 acquire 语义检查信号，不对同一 ID 再次调用 `Wait` 或 `GetFinished`。`Check`、请求取消、超时和 nonce 匹配均不能证明设备已停止访问。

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

### ViewServer

每个 ViewServer 对应一个集群。首轮按配置的 seed 节点顺序、节点内按 `NodeView.endpoints` 顺序尝试。后续使用最近成功视图中的 Up 节点及其有序地址，当前地址均失败后可按配置顺序尝试尚未访问的 seed。每个 endpoint 都应能返回该集群的相同完整视图。一次成功即停止试探该集群，所有尝试共用本轮截止时间。失败时仅当缓冲区已回到 `Ready` 且仍有预算才尝试下一个地址。仍在隔离时跳过本轮剩余地址，不阻塞其他集群。

bootstrap 初始化 `lastGood`。远端 `sourceEpoch=0` 允许替换。新旧 epoch 均非零且新值更小时视为回退。一个 source 成功即可推进本轮聚合，其他失败 source 继续使用各自的 `lastGood` 并标记 stale。所有 source 失败时保留原聚合视图。单个 source 的规范化内容或原始 epoch 任一变化都需构造新 Snapshot，二者均未变化则跳过发布。单集群结果不得覆盖其他集群。

### ViewManager

```cpp
explicit ViewManager(LocalViewExchange*);
Status Init(const ViewConfig&);
Status RegisterViewUpdateListener(ViewListener&);
Status Start();
Status Stop();
```

`Init` 校验配置并初始化各模式需要的资源。`Start` 前可注册多个同类型 listener，拒绝重复注册同一对象。发布时在当前线程同步调用各 listener，禁止重入 ViewManager，不等待连接准备或发布确认。ViewManager 保留聚合状态、epoch 及 SourceHealth，不持有已发布的 `SnapshotRef`。listener 自行决定是否持有引用。

同一个 ViewManager 只允许一轮刷新在执行。其间的新触发合并为 pending，本轮结束后最多补跑一轮。`Stop` 禁止新刷新，等待刷新或轮询线程和回调退出，按回写缓冲区的关闭流程回收资源。析构完成后不得再触发回调。

### 初始化视图与运行模式

静态模式和动态 Master 使用配置构造完整 bootstrap 视图，包含每个集群的稳定 SourceId、KvnsId、节点 ID 和 endpoint。动态 Master 首次远端查询失败时继续使用该视图。

`ViewMode::Static` 只使用配置文件构造一次 View、Router 和 Snapshot。初始化发布完成后不创建 ViewAdaptor、不启动 refresh loop，也不访问共享内存。

`ViewMode::Dynamic` 还需要 `ViewRole`：

- `Master` 使用 bootstrap 节点作为首轮 ViewAdaptor 的 seed，成功拉取后按内容和 epoch 判断是否构造新 Snapshot，按第 4.3 节发布聚合后的 SharedView。后续只有 Master 访问集群节点并更新共享内存。
- `Slave` 启动时必须先读取共享内存中的有效 SharedView，不使用配置 bootstrap Snapshot 对外提供服务。Slave 不创建访问集群的 ViewAdaptor，不向 ViewServer 或 DPU 发起视图查询。共享内存没有有效 Ready Slot 时直接拒绝服务。共享内存中存在校验通过的新 Snapshot 时，Slave 在本地构造 Router 并发布给 listener。

本阶段不实现 Master/Slave 自动选举、租约续期或主从切换。配置必须保证同一个共享内存名称只有一个 Master 写入者。

### 配置文件字段

配置文件采用 `key=value` 格式。ViewConfig 解析器读取 `KvClientConfig::attrs` 中的 `view.*` 字段，展开 cluster 和 node 层级键，并将可选的 `view.query_buffer_size` 作为各 M800 ViewServer 的预留容量下限。

顶层字段如下：

| 字段 | 必选 | 说明 |
| --- | --- | --- |
| `view.mode` | 是 | `static` 或 `dynamic` |
| `view.role` | 动态必选 | `master` 或 `slave`。静态模式禁止配置该字段 |
| `view.cluster_count` | 是 | 集群数量，必须大于 0 |
| `view.refresh_interval_ms` | 动态 Master 必选 | Master refresh round 的间隔 |
| `view.refresh_timeout_ms` | 动态 Master 必选 | 单轮拉取 deadline |
| `view.query_buffer_size` | 动态 Master 可选 | 每个 ViewServer 的预留容量下限，单位为字节。省略时按各集群 1000 节点规格自动计算，配置较小值也不会缩减预留 |
| `view.virtual_node_count` | 否 | Router 虚拟节点数，默认 128 |
| `view.shared_memory_name` | 动态必选 | POSIX 共享内存名称，例如 `/kvclient_view_m800` |
| `view.shared_memory_size` | 动态必选 | 共享内存总大小，必须能够容纳双槽完整 Snapshot |
| `view.shared_memory_poll_interval_ms` | 动态 Slave 必选 | Slave 读取共享内存的周期 |

每个集群使用 `view.cluster.<index>.*` 字段：

| 字段 | 必选 | 说明 |
| --- | --- | --- |
| `id` | 是 | 稳定的 ViewServerId/SourceId，同一配置内唯一 |
| `target` | 是 | 当前阶段使用 `m800` |
| `kvns_ids` | 是 | 该集群包含的本地 namespace ID，逗号分隔 |
| `node_count` | 是 | bootstrap 节点数量 |
| `node.<index>.id` | 是 | 集群内稳定的 LocalNodeId |
| `node.<index>.ips` | 是 | 节点 IP，多个 IP 用分号分隔 |
| `node.<index>.port` | 否 | 节点服务端口，默认 6000 |
| `node.<index>.protocol` | 否 | `ub`、`roce` 或 `tcp`，默认使用客户端传输配置 |
| `seed_node_ids` | 动态 Master 必选 | 首轮查询使用的节点 ID，逗号分隔 |
| `source_epoch` | 否 | bootstrap 固定为 0，只允许省略或配置 0 |

默认情况下，`kvns_ids` 下的所有 namespace 使用该集群的全部 bootstrap 节点。需要表达不同 namespace 的节点成员时增加 `view.cluster.<index>.kvns.<kvnsid>.node_ids`，其值为节点 ID 列表。配置解析后，节点 IP 只用于构造 `NodeEndpoint`，不能用 IP 作为 NodeId。

初始化时 Transport 需要节点及 endpoint 配置。为确保查询路径和回写内存的注册路径对应，配置可采用以下两种方式。

1. 配置文件同时保留 `transport.asu_ids` 和 `asu_info.<nodeId>`，ViewConfig 与 TransportConfig 分别解析同一组节点。
2. 新增配置转换层，将 `view.cluster.<index>.node.<index>` 自动转换为 TransportConfig，并在转换时校验 node ID、IP、端口和协议。

示例同时给出两组字段，解析时须校验节点和 endpoint 一致。

### 配置示例：动态 Master

```ini
client.client_id=kvclient-master-0

view.mode=dynamic
view.role=master
view.cluster_count=2
view.refresh_interval_ms=30000
view.refresh_timeout_ms=5000
# 每个集群自动按 1000 个节点预留。需要额外容量时可指定字节数。
# view.query_buffer_size=4194304
view.virtual_node_count=128
view.shared_memory_name=/kvclient_view_m800_prod
view.shared_memory_size=16777216

view.cluster.0.id=m800-prod-a
view.cluster.0.target=m800
view.cluster.0.kvns_ids=1001,1002
view.cluster.0.node_count=2
view.cluster.0.seed_node_ids=11,12
view.cluster.0.node.0.id=11
view.cluster.0.node.0.ips=10.10.0.11;10.10.1.11
view.cluster.0.node.0.port=6000
view.cluster.0.node.0.protocol=roce
view.cluster.0.node.1.id=12
view.cluster.0.node.1.ips=10.10.0.12;10.10.1.12
view.cluster.0.node.1.port=6000
view.cluster.0.node.1.protocol=roce

view.cluster.1.id=m800-prod-b
view.cluster.1.target=m800
view.cluster.1.kvns_ids=2001
view.cluster.1.node_count=2
view.cluster.1.seed_node_ids=21,22
view.cluster.1.node.0.id=21
view.cluster.1.node.0.ips=10.20.0.21
view.cluster.1.node.0.port=6000
view.cluster.1.node.0.protocol=roce
view.cluster.1.node.1.id=22
view.cluster.1.node.1.ips=10.20.0.22
view.cluster.1.node.1.port=6000
view.cluster.1.node.1.protocol=roce

# Transport 使用与视图相同的节点地址。
transport.asu_ids=11,12,21,22
asu_info.11=10.10.0.11:6000:roce;10.10.1.11:6000:roce
asu_info.12=10.10.0.12:6000:roce;10.10.1.12:6000:roce
asu_info.21=10.20.0.21:6000:roce
asu_info.22=10.20.0.22:6000:roce
```

### 配置示例：动态 Slave

Slave 的集群配置与 Master 一致。首个 Snapshot 取自 Master 发布的有效 SharedView，Slave 不发起 DPU 视图查询。

```ini
client.client_id=kvclient-slave-0

view.mode=dynamic
view.role=slave
view.cluster_count=2
view.virtual_node_count=128
view.shared_memory_name=/kvclient_view_m800_prod
view.shared_memory_size=16777216
view.shared_memory_poll_interval_ms=1000

# view.cluster.0.* and view.cluster.1.* are identical to the Master config
# Slave 的业务 IO 仍需 Transport 配置。
transport.asu_ids=11,12,21,22
asu_info.11=10.10.0.11:6000:roce;10.10.1.11:6000:roce
asu_info.12=10.10.0.12:6000:roce;10.10.1.12:6000:roce
asu_info.21=10.20.0.21:6000:roce
asu_info.22=10.20.0.22:6000:roce
```

### 配置示例：静态模式

静态模式不需要 role、refresh 或共享内存字段。配置中的节点和 namespace 成员直接构造最终 View。

```ini
client.client_id=kvclient-static-0

view.mode=static
view.cluster_count=1
view.virtual_node_count=128

view.cluster.0.id=m800-static-a
view.cluster.0.target=m800
view.cluster.0.kvns_ids=3001,3002
view.cluster.0.node_count=2
view.cluster.0.node.0.id=31
view.cluster.0.node.0.ips=10.30.0.31
view.cluster.0.node.0.port=6000
view.cluster.0.node.0.protocol=roce
view.cluster.0.node.1.id=32
view.cluster.0.node.1.ips=10.30.0.32
view.cluster.0.node.1.port=6000
view.cluster.0.node.1.protocol=roce

transport.asu_ids=31,32
asu_info.31=10.30.0.31:6000:roce
asu_info.32=10.30.0.32:6000:roce
```

### ViewListener

```cpp
virtual Status NotifyViewUpdate(SnapshotRef candidate) = 0;
```

ConnectionManager 使用 candidate 建立、更新和排空连接，但这些行为属于 ConnectionManager 自身职责。ViewManager 只负责构造并发布不可变 Snapshot，通过 listener 通知下游，不等待连接建立、连接规划或通知结果。Transport 是否以及何时应用新 Snapshot，由各自模块负责。

`NodeView.state` 只表示 ViewServer 发布的控制面状态。连接建立、链路健康和 QP 可用性由 ConnectionManager 独立维护。连接失败不直接修改 Snapshot，也不触发 ViewManager 发布。连接状态不得原地写入已发布的 Snapshot。

多 source 聚合遵循以下规则：单个 source 暂时不可达时保留 `lastGood` 并标记 stale，不因该故障单独发布 Snapshot；首次拉取失败且没有 `lastGood` 时不发布空视图。不同 source 可重复使用同一 LocalNodeId。不同身份映射到同一 GlobalNodeId 时拒绝 candidate。相同 `LocalKvnsId` 自动合并为同一个全局 namespace，合并结果取各 source 成员节点的并集，要求各 source 对该 namespace 使用一致的语义。source 恢复并返回合法完整视图后替换旧结果，内容或 epoch 变化时发布新 Snapshot。

Snapshot 发布不包含连接侧的两阶段确认。ViewManager 构造 candidate 后完成自身校验并发布，不持有已发布对象，也不处理 listener 的成功、失败、重试或回滚。ConnectionManager、Transport 和 Scheduler 通过各自的 listener 或订阅机制获取 Snapshot，并在各自模块内处理连接、资源和任务状态。

### LocalViewExchange

```cpp
Status Publish(const SharedView&);
Status Read(SharedView&);
```

共享内存只保存可序列化的逻辑数据，不能存放 STL 内部指针、`shared_ptr`、Router ring 或进程地址。Router 由每个进程在本地根据读取到的 `GlobalView` 独立构造。建议使用双槽发布：Master 写入非当前槽，先写 payload，再写 checksum 和 header，最后写入递增的 `generation` 后以 release 语义将状态置为 `Ready`。Slave 以 acquire 语义读取 header，复制 payload 后校验 `magic`、`formatVersion`、`payloadSize`、checksum 和 `generation`。读取到 `Writing`、尺寸非法、checksum 不匹配或复制期间 generation 变化时，丢弃本次读取并保留当前 Snapshot。

共享内存的写入者只有动态 Master。动态 Slave 和静态模式都不写共享内存。Slave 不需要考虑主从切换，也不需要竞争写锁。共享内存名称、格式版本和大小属于配置契约，多个 KVClient 进程必须使用相同值。`SourceHealth` 可以序列化为诊断字段，但连接状态和 Router 运行时状态不能写入共享内存。

### 调用方契约

Scheduler 按任务选择 Snapshot。旧任务继续持有旧 Snapshot，新任务选择当前最新提交的 Snapshot。`GlobalEpoch` 不用于判断 Snapshot 新旧顺序。ViewManager 不得原地修改已发布的 Snapshot。Router 构建失败或视图校验失败时不得发布半成品 candidate。

## 4. 主要流程时序图

### 4.1 初始化与首版视图

```plantuml
@startuml
title KVClient 初始化与首版视图
participant KvClientInstance as C
participant ViewManager as M
participant ViewServer as S
participant DPUViewAdaptor as A
participant TransportProvider as P
participant LocalViewExchange as X
participant Router as R
participant ViewListener as L

C -> M : Init(ViewConfig)
activate M
alt 动态 Master
  loop 每个配置集群
    M -> S : Init(source, bootstrap)
    S -> S : 按至少 1000 个节点计算并对齐容量
    S -> A : Init(config, scheduler, provider)
    activate A
    A -> A : 按 capacity 分配独立回写内存
    A -> P : RegisterRegions(region)
    P --> A : 注册记录或错误
    A --> S : Ready 或清理后标记不可用
    deactivate A
  end
else 静态或动态 Slave
  M -> M : 只校验配置，不申请查询缓冲区
end
M --> C : 初始化完成
deactivate M
C -> M : 注册 listener 并 Start()
alt 动态 Slave
  M -> X : Read()
  X --> M : 有效 SharedView 或错误
  break 无有效首版
    M --> C : 启动失败，拒绝服务
  end
else 静态或动态 Master
  M -> M : 聚合全部 bootstrap，sourceEpoch 均为 0
end
M -> R : Build(view, virtualNodes)
R --> M : 不可变 Router 或错误
break 构建失败
  M --> C : 不发布，启动失败
end
M -> L : 同步发布首个 Snapshot
M --> C : 首版就绪
@enduml
```

初始化时只准备查询资源。首版发布后，静态模式不启动后台刷新。动态 Master 等 Scheduler 可受理任务后才启动定时查询。动态 Slave 只轮询共享内存，不能以配置视图替代读取失败的首版。

### 4.2 单次 GetAllView 与回写完成

```plantuml
@startuml
title 一个 ViewServer 对一个 endpoint 的全量查询
participant ViewServer as S
participant DPUViewAdaptor as A
participant Scheduler as Q
participant "Transport / Provider" as T
participant DPU as D
participant "本集群注册内存" as B

S -> A : GetAllView(endpoint, previousEpoch, out)
activate A
A -> A : 独占 Ready 缓冲区，创建 nonce 和完成信号
A -> Q : SubmitViewQueryAsync(request, taskId)
Q --> A : 受理状态和 taskId
break 明确未受理
  A --> S : 归还缓冲区，返回错误
end
A -> Q : Wait(taskId, remainingMs, result)
activate Q
Q -> T : 定向派发单个查询子任务
T -> D : GetAllView(nonce, 回写描述符)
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

### 4.3 聚合、发布与 Slave 轮询

```plantuml
@startuml
title 从单集群结果到进程内 Snapshot
participant "Master ViewManager" as M
participant ViewServer as S
participant "Master Router" as R
participant LocalViewExchange as X
participant "Slave ViewManager" as L
participant "Slave Router" as V
loop 每个集群，共用一轮截止时间
  M -> S : GetAllView(out, deadline)
  S --> M : 完整 SourceView 或失败并保留 lastGood
end
alt 至少一个成功
  M -> M : 聚合，比较规范化内容和各 sourceEpoch
  opt 聚合校验通过且内容或 epoch 变化
    M -> R : Build(candidate)
    R --> M : Router 或构建错误
    opt 构建成功
      M -> M : 冻结 Snapshot，同步通知本进程 listener
      M -> M : 标记最新 SharedView 待写入
    end
  end
  opt 首次有效远端视图与 bootstrap 相同且尚未共享
    M -> M : 标记首个 SharedView 待写入
  end
else 全部失败
  M -> M : 保留聚合视图，记录 stale
end
opt 有已验证的 SharedView 待写入
  M -> X : Publish(SharedView)
  X --> M : 成功后清除待写标志，失败则保留
end
loop 已启动的 Slave 定时轮询
  L -> X : 读取最新 Ready 槽
  X --> L : SharedView 和 generation 或无有效更新
  opt 校验通过且 generation 更新
    L -> V : Build(view)
    V --> L : 本地 Router 或构建错误
    opt 构建成功
      L -> L : 同步发布本地 Snapshot 并记录 generation
    end
  end
end
@enduml
```

Master 在首次成功获取有效远端视图后还需写入首个共享版本，即使内容和 epoch 均与 bootstrap 相同，也要让 Slave 有可读的首版，此时不重复通知 Master 的 listener。共享发布失败时记录待发布的最新逻辑视图，下轮重试。Slave 使用 generation 判断是否有新数据，不按 GlobalEpoch 大小排序。已运行的 Slave 读取失败或本地构建失败时保留旧快照。

## 5. 拆分实现 Shard

### Shard V1：数据结构和校验

独立实现 `NodeView`、`GlobalView`、`ViewConfig`、`SourceView`、`SnapshotDiff` 的校验和比较。覆盖重复 SourceId、重复 LocalNodeId、空 namespace、非法 endpoint、epoch 回退、namespace 引用不存在节点、共享内存参数不完整和 static/dynamic role 组合非法。只依赖公共类型，不需要网络和 Transport。

### Shard V2：M800 回写帧编解码

实现独立的有界解码函数，输入为字节区间、来源和 nonce，输出为拥有自身数据的 `M800ViewQueryResult`。使用第 3 节的 124 字节样例验证偏移、字节序和校验和。单独覆盖容量少一字节、节点或成员计数越界、nonce 错误、非法地址、截断、重复节点、成员悬空和负载单字节损坏。失败时输出保持原值，无需 Scheduler 或网卡。

### Shard V3：DPUViewAdaptor 查询任务适配

| 独立验证项 | 测试替身和验收条件 |
| --- | --- |
| 容量边界 | 按示例编码 1000 节点全量帧，验证两组帧长和页对齐结果。覆盖启动节点数为 2、1000、1001，配置容量省略、偏小、调大及计算溢出。验证申请、注册、下发的容量一致 |
| 内存管理 | fake Provider 为两个集群分配不同区域。同一集群跨 endpoint 复用。部分注册失败时先注销再释放，静态和 Slave 的申请次数均为 0 |
| 任务提交 | fake Scheduler 检查目标、deadline、nonce 和容量，验证不进入业务 Router。未受理时不调用 Wait |
| 等待与读取 | fake DPU 在等待期间写入完整响应。只有等待与执行均成功时才调用解码器。复用并覆盖缓冲区后，旧 SourceView 仍保持原值 |
| 超时和停止 | 先让 Wait 超时，再注入迟到写入。确认没有二次 Wait、提前读取、重提或注销。置位 settled 后才允许复用或安全关闭 |
| 设备联调 | 真实 DPU 与 Provider 验证多段写入、完成可见性、多网卡注册及容量不足时不越界。软件替身无法验证这些设备行为 |

### Shard V4：ViewServer 地址故障转移

使用 fake adaptor 验证首个地址失败后按顺序尝试、首个成功即停止、超时隔离期间不换址复用、全失败保留 lastGood、非零 epoch 回退拒绝、远端 0 可替换以及相同内容但版本变化时触发更新。

### Shard V5：ViewManager 多 source 聚合与 epoch

实现多个 ViewServer 的聚合、来源 ID 加本地 ID 的稳定映射、namespace 合并和全局 epoch 生成。全局 epoch 由按 ViewServerId 排序后的 sourceEpoch 字符串拼接计算 xxHash，规范化完整视图用于独立判断内容是否变化和是否需要发布。用两个相同类型集群、两个不同类型集群、单 source 失败和 source 恢复做纯单元测试。

### Shard V6：Snapshot 与 Router 构造边界

调用 Router 构造 candidate，验证构造失败不发布，发布后 Snapshot 内容不变。测试旧任务持有旧 Snapshot 时刷新不会破坏旧对象。

### Shard V7：Listener 发布协议

接入 fake listener，验证 ViewManager 将同一个最新 `SnapshotRef` 发布给各 listener。ViewManager 不等待 listener 结果，不处理失败、重试或回滚。该 Shard 不依赖真实 RoCE。

### Shard V8：LocalViewExchange

实现 Master 发布和 Slave 读取，增加序列化格式、epoch 校验和并发读写测试。禁止把 STL 指针直接放入共享内存。

### Shard V9：动态刷新和生命周期

实现 bootstrap Snapshot 构造、static/dynamic 分支、Master refresh loop、Slave shared-memory poll、停止、join、重复 Stop 和退出期间的并发刷新测试。最后再接入真实 adaptor 和 ConnectionManager。

### Shard V10：配置解析和 bootstrap view

实现 `view.mode`、`view.role`、`view.cluster.<index>.*`、KvnsId、LocalNodeId、多个 IP、端口、协议和 namespace 成员映射的解析。验证配置文件能够独立构造完整 bootstrap `SourceView`，并验证动态 Slave 不因 bootstrap 节点配置而创建远端 ViewAdaptor。

### Shard V11：共享内存 ViewExchange

实现 POSIX 共享内存创建、双槽序列化、checksum、generation、Ready/写入中状态和非法 payload 拒绝。Master 写入测试与 Slave 读取测试分离，验证读取半写入数据时保留当前 Snapshot。该 Shard 不实现主从选举或切换。

配置校验必须拒绝以下情况：`view.mode` 缺失或未知，dynamic 模式缺少 `view.role`，static 模式配置 Master/Slave role，重复 SourceId，空或重复 LocalNodeId，KvnsId 不存在，namespace 成员引用未定义节点，节点 IP/端口/协议非法，dynamic Master 缺少 seed、回写容量配置非法或计算溢出，dynamic 模式缺少共享内存名称或大小，以及共享内存大小不足以容纳双槽 payload。配置错误应在 KVClient 初始化阶段返回，不应等到后台 refresh 或首次 IO 才失败。

