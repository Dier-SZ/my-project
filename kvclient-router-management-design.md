# KV Client 路由管理模块设计

本文定义 Router 从 namespace 和 key 得到 NodeId 的路由规则、Snapshot 集成方式和 Scheduler 上下游契约。Router 不负责建立连接、选择 QP 或执行 IO。

## 1. 定位和边界

路由管理模块接收一个已经由 ViewManager 从配置 bootstrap view 或动态 source 聚合构造好的 `GlobalView`，为每个 KV namespace 构建不可变的路由表，并把输入 key 映射到 NodeId。Router 是 Snapshot 的一部分，因此一个任务在整个生命周期内使用同一版本的路由表。Router 不解析配置文件，不访问共享内存，也不执行视图拉取。

Router 不负责视图拉取、节点健康判断、endpoint 选择、TCP/RoCE 连接、QP credit、批处理、发送和响应。ConnectionManager 将 Router 返回的 NodeId 转换成具体连接。Scheduler 负责按 NodeId 拆分任务并恢复输入顺序。

系统保留 Legacy Router 策略作为独立适配方向。第一阶段只实现 `VirtualNodeRing`，策略不进入当前 Build 接口，不实现 Legacy Router 适配，也不允许在未识别策略时静默降级。

## 2. 数据结构定义

### 新 Router 数据结构

```cpp
using KvnsId = uint32_t;
using ResolvedKey = BinaryKey;

struct RouterImpl {
    struct VirtualNode {
        uint64_t position;
        NodeId node;
    };
    using Ring = std::vector<VirtualNode>;
    std::unordered_map<KvnsId, Ring> dhtViews;
};
```

`GlobalView` 使用视图管理文档中的唯一公共定义。Router 不重新定义该结构，只读取 `nodeViews` 和 `kvnsViews`。

### 路由管理数据结构类图

```plantuml
@startuml
title Router data structures

class GlobalView
class NodeView
class Snapshot {
    +GlobalEpoch globalEpoch
    +GlobalView view
    +shared_ptr<const Router> router
    +RouteKeys(kvns, keys, nodes)
}

class Router {
    +Build(view, virtualNodes, out)
    +RouteKeys(kvns, keys, nodes)
}

class RouterImpl {
    +map<KvnsId, Ring> dhtViews
}

class VirtualNode {
    +uint64 position
    +NodeId node
}

class Ring {
    +vector<VirtualNode> nodes
    +Locate(hash)
}

class Scheduler {
    +SelectSnapshot()
    +RouteAndGroup(command)
    +SubmitBatch(subBatch)
}

class SubTask {
    +NodeId nodeId
    +vector<size_t> originalIndices
    +optional<PathId> keepAliveTarget
}

class ConnectionManager {
    +SelectConnection(pathRequest)
    +SelectQP(selection, batchIo)
}

GlobalView "1" o-- "0..*" NodeView
Snapshot "1" *-- "1" GlobalView
Snapshot "1" *-- "1" Router
Router "1" *-- "1" RouterImpl
RouterImpl "1" *-- "0..*" Ring
Ring "1" *-- "1..*" VirtualNode
Scheduler ..> Snapshot : selects
Scheduler ..> Router : RouteKeys
Scheduler "1" *-- "0..*" SubTask : creates
Scheduler ..> ConnectionManager : submits paths

note right of Router
One immutable router per Snapshot.
One ring per KvnsId.
end note

note right of Scheduler
Keeps originalIndices so results
return in input order.
end note

@enduml
```

第一阶段的 ring 稳定性规则如下：hash 算法固定为 `xxhash64`，虚拟节点位置由 `namespaceId`、`nodeId` 和 `vnodeIndex` 的固定宽度二进制编码计算。ring 按 `(position, nodeId, vnodeIndex)` 排序，hash 冲突时使用完整排序键打破平局。同一个 `GlobalView`、`RouterPolicy` 和 `virtualNodes` 配置重复构造时必须得到相同 ring。`virtualNodes` 必须大于 0，默认值为 128。

`kvnsViews` 定义每个全局 namespace 的成员 Node。相同 `LocalKvnsId` 自动合并为同一个全局 namespace，Router 不感知 source 层级。`dhtViews` 为每个 namespace 保存排序后的虚拟节点数组。Ring 查找需要支持尾部回绕。空 namespace、没有可用 Node、重复 NodeId 和非法 NodeId 必须在构造或路由时返回明确错误。

Router 构造只把 `NodeState::Up` 的节点加入新 ring。`Down` 节点不接收新任务。本设计只定义 `Up` 和 `Down`，不增加 `Draining` 状态。某个 namespace 没有 `Up` 节点时，Router 构造失败，ViewManager 不发布 candidate。Router 不根据连接状态临时改选节点，连接不可用交给 ConnectionManager 处理。

### 新 Router 接口

```cpp
class Router final {
public:
    static Status Build(const GlobalView&, size_t virtualNodes,
                        std::shared_ptr<const Router>& out);
    ~Router();
    Status RouteKeys(KvnsId, Range<const ResolvedKey>,
                     std::vector<NodeId>&) const;
};
```

后续扩展可以显式增加策略配置：

```cpp
enum class RouterPolicy {
    VirtualNodeRing,
    LegacyRingHash,
    LegacyMaglev,
    LegacyContiguousBlockAffinity,
    LegacyBatchTopKAffinity,
};
```

第一阶段不实现旧策略适配。后续若增加策略，必须扩展接口或增加独立策略构造器，不能改变当前 `Router::Build` 的隐含行为。

### 旧 Router 策略

旧 `kv::Router` 的输出是 `NodeId -> vector<EntryIndex>`，策略包括：

```cpp
RING_HASH_FULL_SPREAD
MAGLEV_FULL_SPREAD
CONTIGUOUS_BLOCK_AFFINITY
BATCH_TOPK_AFFINITY
```

新 Router 返回与输入 key 一一对应的 NodeId，后续由 Scheduler 分组。两个 API 的输入、输出和策略配置不同，不能在没有适配层的情况下直接替换。

## 3. 接口定义和上下游契约

### Router::Build

```cpp
Status Router::Build(const GlobalView& view,
                     size_t virtualNodes,
                     std::shared_ptr<const Router>& out);
```

输入视图必须是已经通过 ViewManager 校验的 candidate。Build 在本地完成所有 ring 构造，成功后返回不可变 Router。构造期间不能修改输入 `GlobalView`，失败时不得返回部分可用 Router。

KVClient 初始化时，ViewManager 先用配置文件中的 cluster、KvnsId、LocalNodeId 和 endpoint 构造 bootstrap `GlobalView`，然后调用 `Router::Build` 生成首版 Router。静态模式到此结束。动态 Master 或动态 Slave 后续收到新的完整 `GlobalView` 时，重新构造新的 Router 并绑定到新 Snapshot，旧 Router 保持不变。

### Router::RouteKeys

```cpp
Status RouteKeys(KvnsId kvns,
                 Range<const ResolvedKey> keys,
                 std::vector<NodeId>& nodes) const;
```

契约如下：

- `nodes.size()` 与 `keys.size()` 相同，或者返回错误并保持输出可识别。
- 输出顺序与输入 key 顺序一致。
- 同一个 Router、同一个 namespace、同一个 key 得到稳定 NodeId。
- namespace 没有 ring 时返回错误，不能静默选择其他 namespace。
- Router 只返回 NodeId，不返回 endpoint、连接 ID 或 QP ID。

### Snapshot::RouteKeys

Snapshot 只是把调用转发到其绑定 Router，并保证 epoch 一致。Scheduler 先选择 Snapshot，再调用 Snapshot 的 `RouteKeys`。任务不能在执行中途切换到新的 Router。

任务创建时固定 `SnapshotRef`。View 更新后，在途任务继续使用旧 Snapshot 和旧 Router，新任务只选择当前已提交的 Snapshot。旧 Snapshot 由任务持有的引用计数回收。旧 Snapshot 中的 Down 节点是否继续服务旧任务由 ConnectionManager 依据连接排空策略处理，Router 不在任务执行期间动态改选节点。

### Scheduler 契约

Scheduler 将路由结果转换为 `SubTask`：

```cpp
struct SubTask {
    NodeId nodeId;
    std::vector<size_t> originalIndices;
    std::optional<PathId> keepAliveTarget;
};
```

同一 Node 的输入可以进一步合并为 `SubBatch`。Scheduler 负责保留 `originalIndices`，使响应能够按用户输入顺序聚合。

### ConnectionManager 契约

ConnectionManager 接收 `PathRequest{node, command, keepAliveTarget}`，根据 NodeId 选择 Connection 和 QP。它不能改变 Router 的路由结果，只能在目标 Node 无可用连接时返回等待、重试或错误。

## 4. 主要流程时序图

```plantuml
@startuml
title Snapshot build and key routing
participant ViewManager
participant Router
participant Scheduler
participant ConnectionManager
participant Transport
participant BackendNode

ViewManager -> Router: Build(GlobalView, virtualNodes)
Router -> Router: create one ring per KvnsId
Router --> ViewManager: shared_ptr<const Router>
ViewManager -> ViewManager: attach Router to Snapshot
ViewManager --> Scheduler: publish Snapshot(epoch, view, router)

Scheduler -> Scheduler: AcceptAsync(command, kvns, input)
Scheduler -> Scheduler: SelectSnapshot(epoch or latest)
Scheduler -> Router: RouteKeys(kvns, resolvedKeys)
Router -> Router: hash each key with namespace ring
Router --> Scheduler: NodeId per input key
Scheduler -> Scheduler: group by NodeId and retain originalIndices

loop each Node group
    Scheduler -> ConnectionManager: SelectConnection(PathRequest)
    ConnectionManager --> Scheduler: ConnectionSelection
    Scheduler -> ConnectionManager: SelectQP(selection, batchIo)
    ConnectionManager --> Scheduler: selected QP and limits
    Scheduler -> Transport: SubmitBatch(SubBatch, selection)
    Transport -> BackendNode: RoCE command
    BackendNode --> Transport: response
end

Transport --> Scheduler: child results
Scheduler -> Scheduler: map results by originalIndices
Scheduler --> Scheduler: TaskResult(epoch)
@enduml
```

### 初始化 bootstrap Router 时序

```plantuml
@startuml
title Bootstrap view to initial Router
participant KVClient
participant ViewManager
participant ConfigFile
participant Router
participant Scheduler

KVClient -> ConfigFile: Load key=value configuration
ConfigFile --> KVClient: ViewConfig and transport config
KVClient -> ViewManager: Init(ViewConfig)
ViewManager -> ViewManager: validate mode, role, source and node identities
ViewManager -> ViewManager: build bootstrap GlobalView from cluster entries
ViewManager -> Router: Build(bootstrap GlobalView, virtualNodes)
Router --> ViewManager: immutable bootstrap Router
ViewManager -> ViewManager: create bootstrap Snapshot
ViewManager --> Scheduler: publish Snapshot
KVClient <-- ViewManager: initialization complete
@enduml
```

### 路由更新时序

```plantuml
@startuml
title Routing update with in-flight task
participant ViewManager
participant "Task using V100" as OldTask
participant "Task using V101" as NewTask
participant Router100
participant Router101
participant ConnectionManager

ViewManager -> Router101: Build(new GlobalView)
Router101 --> ViewManager: immutable Router101
ViewManager -> ViewManager: publish Snapshot V101
ViewManager -> ConnectionManager: NotifyViewUpdate(Snapshot V101)

OldTask -> Router100: RouteKeys(kvns, keys)
Router100 --> OldTask: old NodeIds
OldTask -> ConnectionManager: use paths for V100

NewTask -> Router101: RouteKeys(kvns, keys)
Router101 --> NewTask: new NodeIds
NewTask -> ConnectionManager: use paths for V101

note over OldTask,Router100
OldTask retains V100 until all child tasks complete.
end note
@enduml
```

## 5. 拆分实现 Shard

### Shard R1：路由类型和输入校验

实现 `KvnsId`、`ResolvedKey`、NodeId 过滤、重复成员消除、空 namespace 和非法输入处理。用纯函数测试覆盖边界，不依赖 ViewManager、网络或 Transport。

### Shard R2：虚拟节点 Ring 构造

实现 `RouterImpl::BuildRing`、虚拟节点命名、hash 位置、碰撞 salt、排序和 Ring 资源管理。测试固定 Node 集合能得到稳定 ring，重复 Build 的结果一致。

### Shard R3：Ring 查找

实现 `RouterImpl::Locate` 和 `RouteKeys`。测试精确命中、插入点、尾部回绕、空 ring、单 Node ring、多个 namespace 隔离和输出顺序。

### Shard R4：Snapshot Router 集成

实现 `Router::Build`、`Snapshot::RouteKeys` 和 candidate 构造。测试 Router 生命周期由 `shared_ptr<const Router>` 管理，发布新 Snapshot 不修改旧 Router。

### Shard R5：Scheduler 分组适配

将 NodeId 数组转换为 `SubTask`，保留每个输入的 `originalIndices`。测试相同 Node 的合并、多个 Node 的拆分、空输入、路由失败和结果顺序。

### Shard R6：ConnectionManager 适配

将 `SubTask.nodeId` 转换为 `PathRequest`，独立测试连接不存在、连接排空、QP 无 credit、重试和 KeepAlive 定向路径。Router 测试使用 fake ConnectionManager。

### Shard R7：策略适配层

评估旧 `kv::Router` 的 Ring Hash、Maglev、Contiguous Block Affinity、Batch TopK 是否迁移。建议先定义策略配置接口，再为每种策略提供独立实现，避免把策略分支塞入基础 Ring 查找器。

### Shard R8：并发和版本验证

测试多个任务同时使用旧、新 Snapshot，验证 Router 是只读且线程安全。测试 View 更新期间旧任务继续使用旧 ring，新任务使用新 ring，任务结果携带所选 epoch。

### Shard R9：性能和容量验证

测量 namespace 数量、Node 数量、virtualNodes、Ring 构造时间、RouteKeys 延迟和内存占用。大视图刷新应在后台构建，不能阻塞前台路由。

## 结论

Router 是绑定 Snapshot 的、每 namespace 独立 ring 的不可变路由器。它将逻辑路由和连接管理解耦，并把路由结果交给 Scheduler 分组。ConnectionManager、Transport 的连接和资源更新不属于 Router 的职责，Snapshot 发布也不等待连接侧确认。实现重点是策略配置边界、Snapshot 不可变性以及 Legacy Router 适配边界。
