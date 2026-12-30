# KV Client 视图管理模块设计

本文定义 KVClient 的 ViewManager、ViewAdaptor、Snapshot、监听器、初始化模式和 Master/Slave 共享内存流程。

## 1. 定位和边界

视图管理模块负责从静态配置或一个以上动态 View Server 获取节点成员关系，合并来源、分配全局 NodeId、维护全局 epoch、构造带 Router 的不可变 Snapshot，并向 ConnectionManager、Transport 和其他 listener 发布同一个候选 Snapshot。ViewManager 不持有发布后的 Snapshot，接收方自行持有和管理生命周期。

模块不负责 key 到 Node 的具体路由算法、连接建立、QP 选择、普通业务请求调度或响应聚合。M800 的视图查询会复用 Scheduler 的任务提交和 RDMA 回写通路，但这是 ViewAdaptor 使用 Scheduler 的内部依赖，ViewManager 不感知任务、RDMA 或回写细节。每个 ViewServer 对应一个独立集群，多个 ViewServer 可以属于相同或不同 Target 类型，ViewManager 负责聚合所有集群视图。M900 适配器暂不进入第一阶段实现。

## 2. 数据结构定义

本节定义视图管理模块的公共数据结构。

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

struct SourceConfig {
    // Stable identity of one ViewServer/cluster, not a view version.
    SourceId id;
    std::string name;
    Target target;
    std::vector<KvnsId> bootstrapKvnsIds;
    std::vector<NodeView> bootstrapNodes;
    std::unordered_map<KvnsId, std::vector<NodeId>> bootstrapKvnsMembers;
    std::vector<NodeEndpoint> seeds;
};

struct ViewConfig {
    ViewMode mode;
    ViewRole role;
    std::vector<SourceConfig> sources;
    GlobalView staticView;
    size_t virtualNodes;
    std::chrono::minutes refreshInterval;
    std::chrono::minutes refreshTimeout;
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
    // Immutable after publication. RouteKeys and Compare are const operations.
    Status Compare(const Snapshot& previous, SnapshotDiff& out) const;
    Status RouteKeys(KvnsId, Range<const ResolvedKey>, std::vector<NodeId>&) const;
};
```

`GlobalView` 是视图管理和路由管理共用的唯一公共定义。路由文档不得重新声明 `GlobalView`，只引用本节定义。

### 视图管理数据结构类图

```plantuml
@startuml
title View management data structures

enum ViewMode {
    Static
    Dynamic
}

enum ViewRole {
    Master
    Slave
}

enum NodeState {
    Up
    Down
}

enum SharedViewState {
    Empty
    Writing
    Ready
}

class NodeEndpoint {
    +string ip
    +uint16 port
    +Protocol protocol
}

class NodeView {
    +NodeId nodeId
    +Target nodeType
    +uint64 nodeVersion
    +string viewServer
    +NodeState state
    +vector<NodeEndpoint> endpoints
}

class GlobalView {
    +map<NodeId, NodeView> nodeViews
    +map<KvnsId, vector<NodeId>> kvnsViews
}

class SourceView {
    +SourceId sourceId
    +uint64 sourceEpoch
    +GlobalView view
}

class SourceHealth {
    +SourceId sourceId
    +bool stale
    +uint64 lastSuccessTimeMs
    +ErrorCode lastError
}

class SourceConfig {
    +SourceId id
    +string name
    +Target target
    +vector<KvnsId> bootstrapKvnsIds
    +vector<NodeView> bootstrapNodes
    +map<KvnsId, vector<NodeId>> bootstrapKvnsMembers
    +vector<NodeEndpoint> seeds
}

class ViewConfig {
    +ViewMode mode
    +ViewRole role
    +vector<SourceConfig> sources
    +GlobalView staticView
    +size_t virtualNodes
    +duration refreshInterval
    +duration refreshTimeout
    +string sharedMemoryName
    +size_t sharedMemorySize
    +duration sharedMemoryPollInterval
}

class SharedView {
    +GlobalEpoch globalEpoch
    +GlobalView view
}

class SharedViewHeader {
    +uint64 magic
    +uint32 formatVersion
    +SharedViewState state
    +uint64 generation
    +uint64 payloadSize
    +uint64 payloadChecksum
    +GlobalEpoch globalEpoch
}

class Snapshot {
    +GlobalEpoch globalEpoch
    +GlobalView view
    +shared_ptr<const Router> router
    +vector<SourceHealth> sourceHealth
    +Compare(previous, diff)
    +RouteKeys(kvns, keys, nodes)
}

class ViewManager {
    +Init(config)
    +RegisterViewUpdateListener(listener)
    +Start()
    +Stop()
    -BuildBootstrapView()
    -Refresh()
    -Publish(snapshot)
}

class ViewServer {
    +SourceConfig config
    +optional<SourceView> lastGood
    +GetAllView(deadline)
}

abstract class ViewAdaptor {
    +GetAllView(endpoint, previousEpoch, out)
}

class DPUViewAdaptor
class ASUViewAdaptor

class LocalViewExchange {
    +Publish(sharedView)
    +Read(sharedView)
}

interface ViewListener {
    +NotifyViewUpdate(snapshot)
}

ViewConfig "1" *-- "1..*" SourceConfig
SourceConfig "1" *-- "0..*" NodeView : bootstrapNodes
SourceConfig "1" *-- "0..*" NodeEndpoint : seeds
NodeView "1" *-- "0..*" NodeEndpoint
SourceView "1" *-- "1" GlobalView
SharedView "1" *-- "1" GlobalView
Snapshot "1" *-- "1" GlobalView
Snapshot "1" *-- "0..*" SourceHealth
SharedViewHeader ..> SharedView : validates payload
GlobalView "1" o-- "0..*" NodeView
ViewManager "1" *-- "1..*" ViewServer
ViewServer "1" *-- "1" ViewAdaptor
ViewAdaptor <|-- DPUViewAdaptor
ViewAdaptor <|-- ASUViewAdaptor
ViewManager "1" --> "0..1" LocalViewExchange : uses
ViewManager "1" --> "0..*" ViewListener : synchronously notifies
ViewManager ..> ViewConfig : initializes from
ViewManager ..> GlobalView : aggregates
ViewManager ..> Snapshot : constructs and publishes
ViewServer ..> SourceView : returns
ViewServer ..> SourceHealth : maintains
ViewAdaptor ..> SourceView : fetches
LocalViewExchange ..> SharedView : serializes
ViewListener ..> Snapshot : receives and owns optionally

note right of SourceView
One source represents one cluster.
sourceEpoch is source-local.
end note

note right of Snapshot
Immutable after publication.
Router is built from view locally.
end note

@enduml
```

`SourceHealth` 只用于描述 ViewServer 拉取状态，包含 `SourceId`、`stale`、最近成功拉取时间和最近一次错误分类。它由 ViewServer 生成，不属于 ViewAdaptor 返回的 `SourceView`。它不表达 TCP/RoCE 连接状态，不参与 Router 选路，也不因 stale 状态变化单独触发 Snapshot 发布。

`SourceId` 与 `ViewServerId` 使用同一个稳定身份字段，表示一个 ViewServer 及其对应集群，不表示视图版本。`SourceId` 必须由 ViewConfig 显式配置，在同一个 ViewManager 内唯一，不能由 seed、IP、endpoint、数组下标或启动顺序生成。`SourceView::sourceEpoch` 才表示对应集群上报的视图版本。bootstrap sourceEpoch 固定为 0。远端返回 sourceEpoch 为 0 时仍允许替换 bootstrap 或 lastGood。视图内容发生变化时，即使 sourceEpoch 没有变化，也必须发布新 Snapshot。ViewManager 按 `ViewServerId` 的稳定字节序排序，使用每个 source 的 `sourceEpoch` 进行字符串直接拼接，再对拼接结果计算 xxHash，所得值作为 `GlobalEpoch`。因此 `GlobalEpoch` 是弱变化指纹，只用于快速判断视图是否可能发生变化，不保证大小关系，也不能用于判断视图新旧。字符串直接拼接可能产生编码碰撞，且内容变化但 sourceEpoch 不变时无法由该值识别，因此实现必须同时比较规范化视图内容，不能只依赖 GlobalEpoch。单个 source 的有效更新会触发新 Snapshot 发布。

`M800ViewQueryResult` 是协议适配层内部的完整结果，包含节点目录、namespace 成员列表和该 M800 集群的 sourceEpoch。ViewManager 只接收 `SourceView`。

ViewManager 聚合节点时使用 `(SourceId, LocalNodeId)` 作为内部节点身份主键，并将其确定性映射为稳定的 `GlobalNodeId`。同一个 source 内的 LocalNodeId 必须唯一。GlobalNodeId 不根据 endpoint 动态生成，因此 endpoint 变化不会导致节点身份漂移。

`GlobalNodeId` 使用 `xxHash32(fixedEncode(SourceId, LocalNodeId))` 生成。ViewManager 在构造 candidate 时维护映射表并检测碰撞。不同节点产生相同 GlobalNodeId 时，candidate 校验失败并拒绝发布，不通过随机分配或 endpoint 替代来解决碰撞。

`ViewServer` 保留最近一次成功结果 `lastGood`，当本轮所有地址失败时继续提供最近成功视图并标记 source stale。临时失败不会单独触发 Snapshot 发布。恢复成功并取得完整视图后，按 source 更新规则重新聚合并发布 Snapshot。`Snapshot` 在发布后严格不可变。节点状态变化不能原地修改 Snapshot，必须复制 GlobalView、修改副本、重新构造 Router 和 Snapshot，再发布新 candidate。未发布的 candidate 可以在构造阶段更新节点状态，发布后的 Snapshot 不能被任何 listener 或任务修改。

动态 Master 的 bootstrap seed 只用于首轮发现。每个 refresh round 按当前 `NodeView.endpoints` 的顺序尝试地址。任一 endpoint 成功返回完整 SourceView 即视为该 source 成功，本轮不再尝试该 source 的其他 endpoint。所有 source 的视图信息保证一致，因此本轮只要有一个 source 成功，ViewManager 就可以使用该成功结果作为本轮的 canonical view，不必等待所有 source 成功。失败 source 保留 bootstrap 或 lastGood，并标记 stale。配置 seed 只作为没有可用 NodeView endpoint 时的 fallback。

首个 Snapshot 必须包含所有配置 source 的 bootstrap 视图。bootstrap 视图由配置文件中的 cluster、KvnsId、LocalNodeId 和 endpoint 构造，不依赖远端查询成功。动态 Master 首次远端拉取失败时保留 bootstrap source 并标记 stale，后续 refresh round 继续重试。动态 Slave 在共享内存尚未发布有效版本时直接拒绝服务，不发布 bootstrap Snapshot。首个 Snapshot 发布后，某个 source 暂时故障时可以继续使用其 `lastGood`，其他 source 的有效更新仍可触发新的聚合 Snapshot。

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

第一阶段只要求完整视图拉取。`previousEpoch` 是优化提示，不是提交条件。没有值时必须拉取完整视图。有值时适配器可以向 DPU 查询更新，或直接重新拉取完整视图。即使底层将来支持增量，适配器也必须在返回前合并为完整 `SourceView`，ViewManager 不处理协议增量。

M800 `DPUViewAdaptor` 的内部流程是：构造视图查询任务，提交给 Scheduler，等待任务完成，从任务结果中解析完整的 `M800ViewQueryResult`，再转换为 `SourceView`。Scheduler、RDMA write、回写缓冲区和任务重试属于适配器内部实现，不出现在 `ViewManager` 接口中。适配器必须返回来源 epoch、节点类型、节点 endpoint、namespace 成员关系和可识别的错误。超时、认证失败、协议解析失败、结果 epoch 回退和空视图必须区分。

`ASUViewAdaptor` 只保留接口占位，不纳入本阶段实现。它以后使用同一 `ViewAdaptor` 契约接入 M900。

### ViewServer

每个 `ViewServer` 只代表一个集群，并持有一个 `SourceConfig` 和一个对应的 adaptor。ViewManager 先把配置中的 bootstrap view 交给 ViewServer 作为初始 `lastGood`，然后 `ViewServer::GetAllView` 按当前 NodeView endpoint 顺序尝试地址，受 `refreshTimeout` 约束。任一 endpoint 成功返回完整 SourceView 即结束该 source 的本轮查询。一个 refresh round 只要至少一个 source 成功就算成功，成功 source 的完整视图作为 canonical view，其他失败 source 保留 bootstrap 或 lastGood 并标记 stale。结果 epoch 小于 lastGood.sourceEpoch 时拒绝结果，sourceEpoch 等于 0 时不因版本值拒绝结果，内容比较由 ViewManager 完成。所有 source 都失败时本轮失败，保留当前聚合视图。

### ViewManager

```cpp
explicit ViewManager(LocalViewExchange*);
Status Init(const ViewConfig&);
Status RegisterViewUpdateListener(ViewListener&);
Status Start();
Status Stop();
```

`Init` 只能配置一次或明确支持重复初始化。`Init` 解析配置并构造所有 source 的 bootstrap view，校验 namespace、节点身份、endpoint 和共享内存参数。`RegisterViewUpdateListener` 必须在 `Start` 前完成。一个 ViewManager 允许注册多个同类型 listener，但同一个 listener 对象不能重复注册。listener 回调在 ViewManager 发布路径中同步执行，不在独立线程执行，回调中禁止重入 ViewManager。listener 收到 Snapshot 后是否立即持有引用由 listener 自行决定，ViewManager 不持有 `SnapshotRef`。`Stop` 返回后保证不再回调已注册 listener。`Start` 先根据 bootstrap view 构造并发布首个 Snapshot，再根据模式启动后续逻辑：静态模式不启动 refresh，动态 Master 启动远端 refresh，动态 Slave 启动共享内存 poll。一个 ViewManager 同时只允许一个 refresh round。新的刷新触发在当前 round 结束前只记录为 pending，不并行启动第二个 round。当前 round 结束后最多补跑一轮，多个触发不逐个排队。`Stop` 停止 refresh 或 poll 并等待线程退出。

### 初始化视图与运行模式

KVClient 初始化时必须先根据配置文件构造一个完整的 bootstrap view，再由该 view 构造首个 Router 和 Snapshot。bootstrap view 不能是空视图，至少要包含每个配置集群的稳定 `SourceId`、一个或多个 `KvnsId` 以及对应的节点 ID 和 endpoint。动态拉取失败不影响首个 bootstrap Snapshot 的构造，失败 source 标记为 stale，后续 refresh round 继续重试。

`ViewMode::Static` 只使用配置文件构造一次 View、Router 和 Snapshot。初始化发布完成后不创建 ViewAdaptor、不启动 refresh loop，也不访问共享内存。

`ViewMode::Dynamic` 还需要 `ViewRole`：

- `Master` 使用 bootstrap 节点作为首轮 ViewAdaptor 的 seed，成功拉取完整视图后替换对应 source，构造新 Snapshot，并把同一份完整 Snapshot 序列化后写入共享内存。后续只有 Master 访问集群节点并更新共享内存。
- `Slave` 不发布配置 bootstrap Snapshot。启动时必须先读取共享内存中的有效 SharedView，读取失败或没有有效 Ready Slot 时直接拒绝服务。启动成功后只定时读取共享内存。Slave 不创建访问集群的 ViewAdaptor，不向 ViewServer 或 DPU 发起视图查询。共享内存中存在校验通过的新 Snapshot 时，Slave 在本地构造 Router 并发布给 listener。

本阶段不实现 Master/Slave 自动选举、租约续期或主从切换。配置必须保证同一个共享内存名称只有一个 Master 写入者。

### 配置文件字段

配置文件采用 `key=value` 格式。所有 `view.*` 键由 ViewConfig 解析器读取并转换为结构化配置，cluster 和 node 使用下文定义的层级键。

顶层字段如下：

| 字段 | 必选 | 说明 |
| --- | --- | --- |
| `view.mode` | 是 | `static` 或 `dynamic` |
| `view.role` | 动态必选 | `master` 或 `slave`。静态模式忽略该字段 |
| `view.cluster_count` | 是 | 集群数量，必须大于 0 |
| `view.refresh_interval_ms` | 动态 Master 必选 | Master refresh round 的间隔 |
| `view.refresh_timeout_ms` | 动态 Master 必选 | 单轮拉取 deadline |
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
| `source_epoch` | 否 | 配置视图的初始 source epoch，默认 0 |

默认情况下，`kvns_ids` 下的所有 namespace 使用该集群的全部 bootstrap 节点。需要表达不同 namespace 的节点成员时增加 `view.cluster.<index>.kvns.<kvnsid>.node_ids`，其值为节点 ID 列表。配置解析后，节点 IP 只用于构造 `NodeEndpoint`，不能用 IP 作为 NodeId。

KVClient 初始化还需要为 Transport 提供节点和 endpoint。配置方案采用以下方式：

配置解析器将 `view.cluster.<index>.node.<index>` 转换为 ViewConfig 和 TransportConfig，并校验 node ID、IP、端口和协议。

### 配置示例：动态 Master

```ini
client.client_id=kvclient-master-0

view.mode=dynamic
view.role=master
view.cluster_count=2
view.refresh_interval_ms=30000
view.refresh_timeout_ms=5000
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

# Required by the current KvClientImpl before view-to-transport conversion is implemented.
transport.asu_ids=11,12,21,22
asu_info.11=10.10.0.11:6000:roce;10.10.1.11:6000:roce
asu_info.12=10.10.0.12:6000:roce
asu_info.21=10.20.0.21:6000:roce
asu_info.22=10.20.0.22:6000:roce
```

### 配置示例：动态 Slave

Slave 使用相同的 cluster、KvnsId 和 bootstrap 节点配置来构造首个 Snapshot，但不会访问这些节点。它只读取 Master 写入的共享内存。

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
# The current KvClientImpl also requires transport configs in Slave processes.
transport.asu_ids=11,12,21,22
asu_info.11=10.10.0.11:6000:roce;10.10.1.11:6000:roce
asu_info.12=10.10.0.12:6000:roce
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

ConnectionManager 使用 candidate 建立、更新和排空连接，但这些行为属于 ConnectionManager 自身职责。ViewManager 只负责构造并发布不可变 Snapshot，通过 listener 同步通知下游，不等待连接建立、连接规划或通知结果。回调期间禁止 listener 重入 ViewManager。listener 的返回状态只用于记录，不回滚已构造的 candidate。Transport 是否以及何时应用新 Snapshot，由各自模块负责。

`NodeView.state` 只表示 ViewServer 发布的控制面状态。连接建立、链路健康和 QP 可用性由 ConnectionManager 独立维护。连接失败不直接修改 Snapshot，也不触发 ViewManager 发布。连接状态不得原地写入已发布的 Snapshot。

多 source 聚合遵循以下规则：单个 source 暂时不可达时保留 `lastGood` 并标记 stale，不因该故障单独发布 Snapshot；首次拉取失败且没有 `lastGood` 时不发布空视图。不同 source 出现相同 `NodeId` 但身份、类型或 endpoint 不一致时拒绝 candidate。相同 `LocalKvnsId` 自动合并为同一个全局 namespace，合并结果取各 source 成员节点的并集，要求各 source 对该 namespace 使用一致的语义。source 恢复并返回合法完整视图后替换旧结果，内容变化时发布新 Snapshot。

Snapshot 发布不包含连接侧的两阶段确认。ViewManager 构造 candidate 后完成自身校验并发布，不持有已发布对象，也不处理 listener 的成功、失败、重试或回滚。ConnectionManager、Transport 和 Scheduler 通过各自的 listener 或订阅机制获取 Snapshot，并在各自模块内处理连接、资源和任务状态。

### LocalViewExchange

```cpp
Status Publish(const SharedView&);
Status Read(SharedView&);
```

共享内存只保存可序列化的逻辑数据，不能存放 STL 内部指针、`shared_ptr`、Router ring 或进程地址。Router 由每个进程在本地根据读取到的 `GlobalView` 独立构造。共享内存采用固定头部加双槽 payload：文件布局为 `SharedMemoryHeader`、`Slot[0]`、`Slot[1]`。每个 Slot 依次包含 `SlotHeader` 和 payload。SlotHeader 使用 little-endian 固定宽度字段：magic `uint64`、formatVersion `uint32`、state `uint32`、generation `uint64`、payloadSize `uint64`、payloadChecksum `uint64`、globalEpoch `uint64`。payload 使用 length-delimited 二进制编码，所有整数为 little-endian，集合先写 count，字符串先写 byte length 再写 UTF-8 字节。GlobalView 的编码顺序固定为按 NodeId 升序写 nodeViews，再按 KvnsId 升序写 kvnsViews；NodeView 编码 nodeId、nodeType、nodeVersion、viewServer、state、endpoint 数量和 endpoint 字段；kvnsViews 编码 KvnsId、成员数量和升序 NodeId。checksum 使用 `xxhash64(payload)`。

Master 写入非当前槽，先将 state 置为 Writing，再写 payload、payloadSize、checksum 和 globalEpoch，最后以 release 语义写入 Ready 并递增 generation。Slave 以 acquire 语义读取两个 Slot，选择 state=Ready 且 generation 最大的槽，复制 payload 后校验 magic、formatVersion、payloadSize、checksum 和 generation。读取到 Writing、尺寸非法、checksum 不匹配、generation 在复制期间变化或无法完整解码时，直接拒绝服务；已经运行的 Slave 可以保留当前本地 Snapshot，但不能发布这次无效数据。共享内存首次读取没有有效 Ready Slot 时，Slave 初始化失败并拒绝服务。

共享内存的写入者只有动态 Master。动态 Slave 和静态模式都不写共享内存。Slave 不需要考虑主从切换，也不需要竞争写锁。共享内存名称、格式版本和大小属于配置契约，多个 KVClient 进程必须使用相同值。`SourceHealth` 可以序列化为诊断字段，但连接状态和 Router 运行时状态不能写入共享内存。

### 调用方契约

Scheduler 按任务选择 Snapshot。旧任务继续持有旧 Snapshot，新任务选择当前最新提交的 Snapshot。`GlobalEpoch` 不用于判断 Snapshot 新旧顺序。ViewManager 不得原地修改已发布的 Snapshot。Router 构建失败或视图校验失败时不得发布半成品 candidate。

ViewManager 不持有 `SnapshotRef`，但必须持有当前聚合 source state、当前规范化 GlobalView、当前 GlobalEpoch 指纹和 source health。这样才能比较新旧内容、保留 lastGood 并判断是否需要发布。listener 和 Scheduler 负责持有已发布 Snapshot 的引用及其生命周期。

## 4. 主要流程时序图

```plantuml
@startuml
title KVClient initialization and view mode selection
participant Scheduler
participant ViewManager
participant ViewServer
participant ViewAdaptor
participant Router
participant ConnectionManager
participant Transport

Scheduler -> ViewManager: Init(ViewConfig)
ViewManager -> ViewManager: parse and validate mode, role, clusters, nodes
ViewManager -> ViewManager: build bootstrap SourceViews from config
ViewManager -> ViewManager: aggregate bootstrap GlobalView
ViewManager -> Router: Build(bootstrap GlobalView)
Router --> ViewManager: bootstrap Router
ViewManager -> ViewManager: create bootstrap Snapshot
ViewManager -> ConnectionManager: publish bootstrap Snapshot
ViewManager -> Transport: publish bootstrap Snapshot
ViewManager --> Scheduler: initialization complete

alt static mode
    ViewManager -> ViewManager: no ViewAdaptor and no refresh loop
else dynamic master
    ViewManager -> ViewServer: start with bootstrap seeds
    ViewServer -> ViewAdaptor: fetch full view from configured nodes
    ViewAdaptor --> ViewServer: SourceView
    ViewServer --> ViewManager: refreshed SourceView
    ViewManager -> ViewManager: aggregate and compare content
    ViewManager -> Router: Build(new GlobalView)
    Router --> ViewManager: immutable Router
    ViewManager -> ViewManager: create new Snapshot
    ViewManager -> LocalViewExchange: Publish(serialized logical view)
    ViewManager -> ConnectionManager: publish new Snapshot
    ViewManager -> Transport: publish new Snapshot
else dynamic slave
    ViewManager -> LocalViewExchange: Read required initial logical view
    LocalViewExchange --> ViewManager: valid SharedView or initialization error
    ViewManager -> Router: Build(read GlobalView)
    Router --> ViewManager: immutable Router
    ViewManager -> ConnectionManager: publish local Snapshot
    ViewManager -> Transport: publish local Snapshot
end
@enduml
```

### 初始化流程中的连接说明

1. `Scheduler -> ViewManager: Init(ViewConfig)` 表示 KVClient 将解析后的 ViewConfig 交给 ViewManager。ViewManager 在这里校验模式、角色、集群、namespace、节点身份和 endpoint。
2. `ViewManager -> ViewManager: build bootstrap SourceViews from config` 表示配置文件中的每个集群先形成一个 bootstrap SourceView。这个过程不访问远端节点，目的是让 KVClient 能够构造初始路由。
3. `ViewManager -> Router: Build(bootstrap GlobalView)` 表示 ViewManager 将所有 bootstrap SourceView 聚合成 GlobalView，再由 Router 建立首个不可变路由表。
4. `ViewManager -> ConnectionManager` 和 `ViewManager -> Transport` 表示 ViewManager 将首个 Snapshot 发布给下游。连接建立、资源准备和具体传输处理由下游模块自行完成，ViewManager 不等待处理结果。
5. 静态模式分支表示初始化发布完成后不创建 ViewAdaptor，也不启动刷新线程。后续请求持续使用这份 Snapshot。
6. 动态 Master 分支表示 Master 使用配置中的 bootstrap 节点作为首轮查询入口。ViewAdaptor 拉取到完整 SourceView 后，ViewManager 重新聚合视图、构造 Router 和 Snapshot，并把逻辑视图写入共享内存。
7. 动态 Slave 分支表示 Slave 不访问集群节点。它从共享内存读取有效的 SharedView，在本地构造 Router 和 Snapshot，并将结果发布给下游 listener。

```plantuml
@startuml
title Dynamic Master refresh and Slave shared-memory consumption
participant MasterViewManager as Master
participant MasterViewServer as ViewServer
participant ViewAdaptor
participant LocalViewExchange as Shm
participant SlaveViewManager as Slave
participant MasterRouter as MasterRouter
participant SlaveRouter as SlaveRouter

Master -> ViewServer: refresh round with bootstrap seeds
ViewServer -> ViewAdaptor: GetAllView(seed, previousEpoch)
ViewAdaptor --> ViewServer: complete SourceView
ViewServer --> Master: SourceView or lastGood/stale
Master -> Master: aggregate sources and compare normalized content
Master -> MasterRouter: Build(GlobalView)
MasterRouter --> Master: immutable Router
Master -> Master: create Snapshot(globalEpoch, view)
Master -> Shm: write inactive slot
Shm --> Master: publish generation N

loop slave poll interval
    Slave -> Shm: read slot headers
    alt invalid or Writing slot
        Shm --> Slave: no usable update
        Slave -> Slave: retain current Snapshot
    else Ready and checksum valid
        Shm --> Slave: SharedView generation N
        Slave -> SlaveRouter: Build(GlobalView)
        SlaveRouter --> Slave: immutable Router
        Slave -> Slave: create and publish local Snapshot
    end
end
@enduml
```

### Master 与 Slave 共享内存流程说明

1. Master 开始一个 refresh round，并把当前视图或 bootstrap 视图作为查询上下文传给 ViewServer。
2. ViewServer 根据当前节点地址和配置 seed 选择查询入口，ViewAdaptor 通过 Scheduler 提交视图查询任务。
3. ViewAdaptor 返回完整 SourceView。查询失败时，ViewServer 返回已有的 `lastGood` 视图并标记 stale，不能用空视图覆盖当前结果。
4. Master 比较规范化后的聚合视图。只有 source 内容发生有效变化时，才重新构造 Router、Snapshot 并写共享内存。
5. Master 将序列化后的逻辑视图写入非当前槽位。写入完成后发布新的 generation，避免 Slave 读取到正在写入的数据。
6. Slave 按轮询周期读取共享内存槽位。发现状态为 Writing、checksum 不匹配、payload 尺寸非法或 generation 在读取期间变化时，放弃本次读取并保留旧 Snapshot。
7. Slave 读取到 Ready 且校验成功的 SharedView 后，在本地重新构造 Router 和 Snapshot。共享内存只传输逻辑视图，不传输 Router、连接对象或进程指针。

```plantuml
@startuml
title Dynamic View refresh and snapshot publication
participant Scheduler
participant ViewManager
participant ViewServer
participant ViewAdaptor
participant Router
participant ConnectionManager
participant Transport

ViewManager -> ViewServer: GetAllView(deadline, current view or bootstrap)
ViewServer -> ViewAdaptor: GetAllView(seed, previousEpoch)
ViewAdaptor -> Scheduler: submit view-query task
Scheduler -> Scheduler: execute query and await result
Scheduler --> ViewAdaptor: complete task with view payload
ViewAdaptor --> ViewServer: complete SourceView(sourceEpoch, nodes, kvns)
ViewServer --> ViewManager: SourceView or stale lastGood/error
ViewManager -> ViewManager: aggregate all ViewServers
ViewManager -> ViewManager: derive GlobalEpoch fingerprint
ViewManager -> Router: Build(GlobalView, virtualNodes)
Router --> ViewManager: immutable Router
ViewManager -> ViewManager: create Snapshot(epoch, view, router)
ViewManager -> ConnectionManager: NotifyViewUpdate(candidate)
ViewManager -> Transport: NotifyViewUpdate(candidate)
ViewManager --> Scheduler: publish candidate

loop refresh interval
    ViewManager -> ViewServer: GetAllView(deadline, current view)
    ViewServer -> ViewAdaptor: GetAllView(seed, previousEpoch)
    ViewAdaptor -> Scheduler: submit complete view-query task
    Scheduler --> ViewAdaptor: complete task with view payload
    ViewAdaptor --> ViewServer: SourceView
    ViewManager -> ViewManager: aggregate sources and compare content
    ViewManager -> Router: Build(new GlobalView)
    Router --> ViewManager: new immutable Router
    ViewManager -> ConnectionManager: NotifyViewUpdate(new candidate)
    ViewManager -> Transport: NotifyViewUpdate(new candidate)
end
@enduml
```

### 动态刷新流程中的连接说明

1. ViewManager 将当前 source 视图传给 ViewServer，ViewServer 再把上一次成功的 source epoch 作为 `previousEpoch` 提示传给 ViewAdaptor。该参数只是查询优化提示，不是提交版本条件。
2. ViewAdaptor 向 Scheduler 提交查询视图任务。Scheduler 执行任务并等待结果，具体 RDMA write 和结果回写属于 ViewAdaptor 内部实现。
3. ViewAdaptor 将完整 SourceView 返回给 ViewServer。ViewServer 负责检查结果是否有效、epoch 是否回退，以及失败时是否继续使用 `lastGood`。
4. ViewManager 聚合所有 source，并计算 GlobalEpoch 变化指纹。同时还要比较规范化视图内容，因为 GlobalEpoch 只用于变化判断，不能表示版本新旧。
5. Router 根据新的 GlobalView 构造不可变路由表。构造失败时，ViewManager 不发布半成品 Snapshot，继续保留当前已发布视图。
6. ViewManager 将新 Snapshot 通知 ConnectionManager 和 Transport。通知是单向发布，ViewManager 不等待连接建立、资源准备或 listener 返回结果。
7. 后续 refresh interval 到达时重新执行一轮。当前 refresh round 尚未结束时到达的新触发只合并为 pending，ViewManager 不并发启动第二轮。

## 5. 拆分实现 Shard

### Shard V1：数据结构和校验

独立实现 `NodeView`、`GlobalView`、`ViewConfig`、`SourceView`、`SnapshotDiff` 的校验和比较。覆盖重复 SourceId、重复 LocalNodeId、空 namespace、非法 endpoint、epoch 回退、namespace 引用不存在节点、共享内存参数不完整和 static/dynamic role 组合非法。只依赖公共类型，不需要网络和 Transport。

### Shard V2：M800 视图结果模型

定义 `M800ViewQueryResult`、节点目录、namespace 成员列表、sourceEpoch 和结果错误码。用序列化或任务结果样本做纯解析测试，验证字段缺失、重复 Node、未知 namespace、epoch 回退和空结果。该 Shard 不依赖真实 Scheduler 或 RDMA。

### Shard V3：DPUViewAdaptor 查询任务适配

实现 `DPUViewAdaptor` 到 Scheduler 的最小适配层。它只负责构造视图查询任务、等待任务结果、解析 `M800ViewQueryResult` 并转换为 `SourceView`。使用 fake Scheduler 和 fake RDMA 回写结果验证成功、超时、任务失败、结果损坏和 sourceEpoch 回退。

### Shard V4：ViewServer 地址故障转移

实现每个 ViewServer 对应一个集群的状态机、bootstrap view、动态节点优先、seed fallback、deadline、`lastGood` 保留、stale 标记和错误分类。使用 fake adaptor 注入成功、失败、恢复和 epoch 回退序列，验证不会因一次失败清空 bootstrap 或 lastGood 视图。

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

配置校验必须拒绝以下情况：`view.mode` 缺失或未知，dynamic 模式缺少 `view.role`，static 模式配置 Master/Slave role，重复 SourceId，空或重复 LocalNodeId，KvnsId 不存在，namespace 成员引用未定义节点，节点 IP/端口/协议非法，dynamic Master 缺少 seed，dynamic 模式缺少共享内存名称或大小，以及共享内存大小不足以容纳双槽 payload。配置错误应在 KVClient 初始化阶段返回，不应等到后台 refresh 或首次 IO 才失败。

