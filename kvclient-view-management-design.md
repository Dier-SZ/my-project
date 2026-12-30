# KV Client 视图管理模块设计

本文基于 PR 2185 的 `kv_semantics/kvclient` 接口草案，描述 ViewManager、ViewAdaptor、Snapshot 及监听者之间的边界。PR 当前以接口和编译期契约为主，具体协议实现仍需补齐。

## 1. 定位和边界

视图管理模块负责从静态配置或一个以上动态 View Server 获取节点成员关系，合并来源、分配全局 NodeId、维护全局 epoch、构造带 Router 的不可变 Snapshot，并向 ConnectionManager 和 Transport 发布同一个候选 Snapshot。

模块不负责 key 到 Node 的具体路由算法、连接建立、QP 选择、普通业务请求调度或响应聚合。M800 的视图查询会复用 Scheduler 的任务提交和 RDMA 回写通路，但这是 ViewAdaptor 使用 Scheduler 的内部依赖，ViewManager 不感知任务、RDMA 或回写细节。每个 ViewServer 对应一个独立集群，多个 ViewServer 可以属于相同或不同 Target 类型，ViewManager 负责聚合所有集群视图。M900 适配器暂不进入第一阶段实现。

## 2. 数据结构定义

接口来源于 `kvclient/view.h`、`view_manager.h` 和 `src/view/view_manager_impl.h`。

```cpp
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
};
```

`SourceHealth` 只用于描述 ViewServer 拉取状态，包含 `SourceId`、`stale`、最近成功拉取时间和最近一次错误分类。它由 ViewServer 生成，不属于 ViewAdaptor 返回的 `SourceView`。它不表达 TCP/RoCE 连接状态，不参与 Router 选路，也不因 stale 状态变化单独触发 Snapshot 发布。

`SourceId` 与 `ViewServerId` 使用同一个稳定身份字段，表示一个 ViewServer 及其对应集群，不表示视图版本。`SourceId` 必须由 ViewConfig 显式配置，在同一个 ViewManager 内唯一，不能由 seed、IP、endpoint、数组下标或启动顺序生成。`SourceView::sourceEpoch` 才表示对应集群上报的视图版本。它不能与另一个 ViewServer 的 epoch 相加、比较或直接复用。ViewManager 按 `ViewServerId` 的稳定字节序排序，使用每个 source 的 `sourceEpoch` 进行字符串直接拼接，再对拼接结果计算 xxHash，所得值作为 `GlobalEpoch`。因此 `GlobalEpoch` 是弱变化指纹，只用于快速判断视图是否可能发生变化，不保证大小关系，也不能用于判断视图新旧。字符串直接拼接可能产生编码碰撞，且内容变化但 sourceEpoch 不变时无法由该值识别，因此实现不能把 GlobalEpoch 作为严格一致性证明，仍需基于规范化 source 内容判断是否发布 Snapshot。单个 source 的有效更新会触发新 Snapshot 发布。

`M800ViewQueryResult` 是协议适配层内部的完整结果，包含节点目录、namespace 成员列表和该 M800 集群的 sourceEpoch。ViewManager 只接收 `SourceView`。

ViewManager 聚合节点时使用 `(SourceId, LocalNodeId)` 作为内部节点身份主键，并将其确定性映射为稳定的 `GlobalNodeId`。同一个 source 内的 LocalNodeId 必须唯一。GlobalNodeId 不根据 endpoint 动态生成，因此 endpoint 变化不会导致节点身份漂移。

`GlobalNodeId` 使用 `xxhash64(fixedEncode(SourceId, LocalNodeId))` 生成。ViewManager 在构造 candidate 时维护映射表并检测碰撞。不同节点产生相同 GlobalNodeId 时，candidate 校验失败并拒绝发布，不通过随机分配或 endpoint 替代来解决碰撞。

`ViewServer` 保留最近一次成功结果 `lastGood`，当本轮所有地址失败时继续提供最近成功视图并标记 source stale。临时失败不会单独触发 Snapshot 发布。恢复成功并取得完整视图后，按 source 更新规则重新聚合并发布 Snapshot。`Snapshot` 应视为发布后不可变对象，节点状态变化通过新 candidate 发布，避免修改正在被任务使用的旧 Snapshot。

首个 Snapshot 必须包含所有配置 source 的有效视图。若任一 source 首次拉取失败且没有 `lastGood`，ViewManager 不发布部分聚合视图。首个 Snapshot 发布后，某个 source 暂时故障时可以继续使用其 `lastGood`，其他 source 的有效更新仍可触发新的聚合 Snapshot。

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

每个 `ViewServer` 只代表一个集群，并持有一个 `SourceConfig` 和一个对应的 adaptor。`ViewServer::GetAllView` 按 seed 顺序尝试地址，受 `refreshTimeout` 约束。成功时更新 `lastGood`。全部失败但已有 `lastGood` 时返回旧视图并标记 stale。没有 `lastGood` 时返回错误，ViewManager 不发布该 source 的空视图。结果 epoch 小于 `lastGood.sourceEpoch` 时拒绝结果并保留旧视图。

### ViewManager

```cpp
explicit ViewManager(LocalViewExchange*);
Status Init(const ViewConfig&);
Status RegisterViewUpdateListener(ViewListener&);
Status Start();
Status Stop();
```

`Init` 只能配置一次或明确支持重复初始化。`sources` 中每个配置项创建一个 ViewServer，因此可以同时配置多个 M800 集群、多个 M900 集群或混合类型。`RegisterViewUpdateListener` 必须在 `Start` 前完成。`Start` 需要先获取并聚合首个完整视图，成功构造 candidate 后再启动动态刷新。一个 ViewManager 同时只允许一个 refresh round。新的刷新触发在当前 round 结束前只记录为 pending，不并行启动第二个 round。当前 round 结束后最多补跑一轮，多个触发不逐个排队。`Stop` 停止刷新并等待通知线程退出。ViewManager 不持有已发布的 Snapshot，构造后直接将最新 Snapshot 发布给 listener，由 listener 自行接收和持有。

### ViewListener

```cpp
virtual Status NotifyViewUpdate(SnapshotRef candidate) = 0;
```

ConnectionManager 使用 candidate 建立、更新和排空连接，但这些行为属于 ConnectionManager 自身职责。ViewManager 只负责构造并发布不可变 Snapshot，通过 listener 通知下游，不等待连接建立、连接规划或通知结果。Transport 是否以及何时应用新 Snapshot，由各自模块负责。

`NodeView.state` 只表示 ViewServer 发布的控制面状态。连接建立、链路健康和 QP 可用性由 ConnectionManager 独立维护。连接失败不直接修改 Snapshot，也不触发 ViewManager 发布。连接状态不得原地写入已发布的 Snapshot。

多 source 聚合遵循以下规则：单个 source 暂时不可达时保留 `lastGood` 并标记 stale，不因该故障单独发布 Snapshot；首次拉取失败且没有 `lastGood` 时不发布空视图。不同 source 出现相同 `NodeId` 但身份、类型或 endpoint 不一致时拒绝 candidate。相同 `LocalKvnsId` 自动合并为同一个全局 namespace，合并结果取各 source 成员节点的并集，要求各 source 对该 namespace 使用一致的语义。source 恢复并返回合法完整视图后替换旧结果，内容变化时发布新 Snapshot。

Snapshot 发布不包含连接侧的两阶段确认。ViewManager 构造 candidate 后完成自身校验并发布，不持有已发布对象，也不处理 listener 的成功、失败、重试或回滚。ConnectionManager、Transport 和 Scheduler 通过各自的 listener 或订阅机制获取 Snapshot，并在各自模块内处理连接、资源和任务状态。

### LocalViewExchange

```cpp
Status Publish(const SharedView&);
Status Read(SharedView&);
```

交换区只保存可序列化的逻辑数据，不能存放 STL 内部指针。Master 负责发布，LocalSlaver 负责读取并校验 epoch、节点 ID 和 namespace 映射。

### 调用方契约

Scheduler 按任务选择 Snapshot。旧任务继续持有旧 Snapshot，新任务选择当前最新提交的 Snapshot。`GlobalEpoch` 不用于判断 Snapshot 新旧顺序。ViewManager 不得原地修改已发布的 Snapshot。Router 构建失败或视图校验失败时不得发布半成品 candidate。

## 4. 主要流程时序图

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

Scheduler -> ViewManager: Init(ViewConfig)
ViewManager -> ViewManager: validate role, mode, sources
ViewManager -> ViewManager: Register listeners
ViewManager -> ViewServer: GetAllView(deadline)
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
    ViewManager -> ViewServer: GetAllView(deadline)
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

## 5. 拆分实现 Shard

### Shard V1：数据结构和校验

独立实现 `NodeView`、`GlobalView`、`ViewConfig`、`SourceView`、`SnapshotDiff` 的校验和比较。覆盖重复 NodeId、空 namespace、非法 endpoint、epoch 回退和 namespace 引用不存在节点。只依赖公共类型，不需要网络和 Transport。

### Shard V2：M800 视图结果模型

定义 `M800ViewQueryResult`、节点目录、namespace 成员列表、sourceEpoch 和结果错误码。用序列化或任务结果样本做纯解析测试，验证字段缺失、重复 Node、未知 namespace、epoch 回退和空结果。该 Shard 不依赖真实 Scheduler 或 RDMA。

### Shard V3：DPUViewAdaptor 查询任务适配

实现 `DPUViewAdaptor` 到 Scheduler 的最小适配层。它只负责构造视图查询任务、等待任务结果、解析 `M800ViewQueryResult` 并转换为 `SourceView`。使用 fake Scheduler 和 fake RDMA 回写结果验证成功、超时、任务失败、结果损坏和 sourceEpoch 回退。

### Shard V4：ViewServer 地址故障转移

实现每个 ViewServer 对应一个集群的状态机、seed 顺序、deadline、`lastGood` 保留、stale 标记和错误分类。使用 fake adaptor 注入成功、失败、恢复和 epoch 回退序列，验证不会因一次失败清空视图。

### Shard V5：ViewManager 多 source 聚合与 epoch

实现多个 ViewServer 的聚合、来源 ID 加本地 ID 的稳定映射、namespace 合并和全局 epoch 生成。全局 epoch 由按 ViewServerId 排序后的 sourceEpoch 字符串拼接计算 xxHash，规范化完整视图用于独立判断内容是否变化和是否需要发布。用两个相同类型集群、两个不同类型集群、单 source 失败和 source 恢复做纯单元测试。

### Shard V6：Snapshot 与 Router 构造边界

调用 Router 构造 candidate，验证构造失败不发布，发布后 Snapshot 内容不变。测试旧任务持有旧 Snapshot 时刷新不会破坏旧对象。

### Shard V7：Listener 发布协议

接入 fake listener，验证 ViewManager 将同一个最新 `SnapshotRef` 发布给各 listener。ViewManager 不等待 listener 结果，不处理失败、重试或回滚。该 Shard 不依赖真实 RoCE。

### Shard V8：LocalViewExchange

实现 Master 发布和 LocalSlaver 读取，增加序列化格式、epoch 校验和并发读写测试。禁止把 STL 指针直接放入共享内存。

### Shard V9：动态刷新和生命周期

实现 refresh loop、停止、join、重复 Stop 和退出期间的并发刷新测试。最后再接入真实 adaptor 和 ConnectionManager。

