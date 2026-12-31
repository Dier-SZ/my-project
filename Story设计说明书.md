# KVClient视图与路由管理Story设计说明书

| 项目 | 内容 |
| --- | --- |
| Story ID | KVCLIENT-VIEW-ROUTER-001 |
| Story 名称 | KVClient视图管理与路由管理 |
| 文档版本 | 1.0 |
| 作者/日期 | Codex / 2026-12-30 |
| 关联需求/任务单 | KVClient视图管理、路由管理、Master/Slave共享视图 |

**ID命名规范**

| 对象 | 格式 | 示例 |
| --- | --- | --- |
| Shard | SHARD-NN | SHARD-01 |
| 等价类 | EC<因子序号>-V/I<序号> | EC01-V1、EC01-I1 |
| DT用例 | DT<Shard序号>-UC<序号> | DT01-UC01 |
| 自验证用例 | SV-NN | SV-01 |
| 开放问题 | OP-NN | OP-01 |
| 假设 | AS-NN | AS-01 |

## 参考文档

| 类型 | 文档名称/链接 | 版本/日期 | 依赖内容 |
| --- | --- | --- | --- |
| 设计输入 | 本文第2至第10章 | 1.0 | 视图管理、路由管理、共享视图与实现拆分 |
| 工程基线 | `ModelEngine-Group/unified-cache-management` `dev_kvclient` | e0ce87b4 | KVClient模块、配置加载、任务调度、传输接口 |
| 编码规范 | `.agents/CONTRIBUTING.md` | 当前分支 | C++风格、错误处理、测试和提交约束 |
| 验证规范 | `.agents/TEST.md` | 当前分支 | 原生构建、CTest和文档验证方法 |

# Story概述

## 工程与环境上下文

| 项目 | 说明 |
| --- | --- |
| 代码仓/分支 | `/home/dev/unified-cache-management`，`dev_kvclient` |
| 语言与框架 | C++，CMake，GoogleTest，PlantUML |
| 构建命令 | 按 `.agents/TEST.md` 的 KVClient 原生构建命令执行 |
| 静态检查命令 | `clang-format`、项目已有编译警告检查 |
| 测试框架 | GoogleTest、CTest |
| 目录约定 | `kv_semantics/kvclient/include`、`kv_semantics/kvclient/src`、`kv_semantics/kvclient/tests` |

## Story需求描述（范围）

本 Story 实现 KVClient 的视图管理和路由管理基础能力。

视图管理负责从配置构造 bootstrap view，从一个或多个 ViewServer获取动态视图，聚合 source，维护 source health，构造不可变 Snapshot，并向 listener同步发布。动态模式支持一个Master进程写共享内存，多个Slave进程读取共享内存。Master/Slave不实现自动选举和主从切换。

路由管理负责根据 `GlobalView` 为每个 `KvnsId` 构造不可变VirtualNodeRing，将 key映射到NodeId，并将路由结果交给Scheduler分组。Router不负责拉取视图、建立连接、选择QP或执行IO。

本 Story 不包括：

- M900 ViewAdaptor的实际协议实现
- Master/Slave自动选举和切换
- 数据迁移、数据复制和副本重平衡
- Legacy Router策略的实际迁移
- ConnectionManager内部连接重试实现

## 存量变更摘要

| 变更点 | 变更类型 | 涉及存量模块 | 改动说明 | 须保持的既有行为 |
| --- | --- | --- | --- | --- |
| ViewConfig解析 | 新增 | KVClient配置加载 | 增加静态/动态模式、集群、namespace、节点和共享内存配置 | 既有key=value配置格式保持可用 |
| ViewManager | 新增 | `kv_semantics/kvclient` | 管理bootstrap、refresh、Snapshot和listener | 任务使用固定Snapshot |
| ViewServer/ViewAdaptor | 新增 | `kv_semantics/kvclient` | 按endpoint顺序拉取完整source view | 失败保留bootstrap或lastGood |
| LocalViewExchange | 新增 | `kv_semantics/kvclient` | 双槽共享内存序列化 | 不写入STL指针和进程地址 |
| Router | 新增 | `kv_semantics/kvclient` | 每namespace构造VirtualNodeRing | 同一输入生成稳定路由 |
| Scheduler适配 | 修改 | `kv_semantics/kvclient` | 按NodeId拆分并保留原始索引 | 返回结果保持输入顺序 |

## 新增/变更的脚本

无。

## 升级兼容性

| 范围 | 结论 | 处理措施 |
| --- | --- | --- |
| 配置 | 有损新增 | 未配置新视图字段时保留原有配置路径；新模式必须显式配置 |
| 共享内存 | 新增格式 | 使用magic、formatVersion和checksum拒绝不兼容数据 |
| Router接口 | 兼容 | 第一阶段使用固定VirtualNodeRing，旧Router不混用 |
| Snapshot | 兼容 | 已发布Snapshot保持不可变，旧任务继续持有旧对象 |
| 节点ID | 有条件兼容 | 使用固定编码的SourceId+LocalNodeId通过xxhash64映射GlobalNodeId |

## 是否影响性能

结论为影响。影响来自后台视图拉取、Router构造、共享内存序列化以及Slave轮询。前台RouteKeys不应等待远端拉取。

| 指标 | 阈值 | 度量方式 | 场景 |
| --- | --- | --- | --- |
| RouteKeys延迟 | 不阻塞远端IO | Router基准测试 | 已构造Snapshot |
| Snapshot构造时间 | 随节点和namespace线性增长 | 记录构造耗时 | 大规模GlobalView |
| Slave轮询CPU | 低于业务线程可接受开销 | 进程采样 | 无新generation |
| 共享内存payload | 不超过配置大小 | 序列化边界测试 | 最大节点和namespace数量 |

# Story设计描述

## Story设计

ViewManager先解析配置并构造bootstrap GlobalView。Static模式直接构造Router和Snapshot后结束。Dynamic Master使用NodeView endpoint顺序拉取完整SourceView，任意一个source成功即可完成本轮canonical view更新，失败source保留bootstrap或lastGood。Master将逻辑SharedView写入双槽共享内存。Dynamic Slave启动时只读取有效Ready Slot，不发布配置bootstrap Snapshot，读取失败则拒绝服务，运行期间只轮询共享内存。

Snapshot发布后严格不可变。ViewManager不持有`SnapshotRef`，但保存当前source state、规范化GlobalView、GlobalEpoch指纹和SourceHealth。listener同步回调，可注册多个同类型listener，不允许重复对象，回调禁止重入ViewManager，Stop返回后不再回调。

Router策略通过显式的 `RouterPolicy` 配置选择，默认值为 `VirtualNodeRing`，未知策略直接拒绝配置。Router只把Up节点加入新ring。Down节点不接收新任务，Draining节点不加入新ring但继续由旧Snapshot服务在途任务。每个namespace一个ring，使用xxhash64计算虚拟节点位置，按位置、NodeId和虚拟节点索引确定性排序。Router返回NodeId数组，Scheduler按NodeId分组并保存originalIndices。

**决策记录**

| 决策点 | 选择 | 备用方案 | 理由 |
| --- | --- | --- | --- |
| 初始视图 | 配置构造bootstrap | 启动时等待远端 | 保证KVClient能先完成路由初始化 |
| bootstrap sourceEpoch | 0 | 配置递增值 | 统一初始语义 |
| source成功条件 | 任意一个source成功 | 等待所有source | 所有source视图保证一致 |
| Slave初始读取失败 | 拒绝服务 | 使用配置bootstrap | 避免Slave使用未确认视图 |
| Snapshot | 发布后不可变 | 原地更新 | 保护在途任务路由稳定 |
| SharedView | 双槽、generation、checksum | 单槽覆盖 | 防止读取半写入数据 |
| Router策略 | VirtualNodeRing | Legacy策略 | 第一阶段接口和行为简单稳定 |

**类图**

```plantuml
@startuml
class ViewManager {
  +Init(ViewConfig)
  +RegisterViewUpdateListener(ViewListener)
  +Start()
  +Stop()
  -BuildBootstrapView()
  -Refresh()
  -Publish(Snapshot)
}
class ViewServer {
  +sourceId: SourceId
  +GetAllView(deadline)
  +lastGood: SourceView
}
abstract class ViewAdaptor {
  +GetAllView(endpoint, previousEpoch, out)
}
class LocalViewExchange {
  +Publish(SharedView)
  +Read(SharedView)
}
interface ViewListener {
  +NotifyViewUpdate(Snapshot)
}
class GlobalView
class NodeView {
  +globalNodeId: GlobalNodeId
  +sourceId: SourceId
  +localNodeId: LocalNodeId
  +state: NodeState
  +endpoints: vector<NodeEndpoint>
}
class SourceView {
  +sourceId: SourceId
  +sourceEpoch: uint64
  +nodeViews: map
  +kvnsViews: map
}
class Snapshot {
  +GlobalEpoch globalEpoch
  +GlobalView view
  +Router router
  +Compare(previous, diff)
  +RouteKeys(kvns, keys, nodes)
}
class Router {
  +Build(GlobalView, virtualNodes, out)
  +RouteKeys(kvns, keys, nodes)
}
class Scheduler
class ConnectionManager
ViewManager *-- ViewServer
ViewServer *-- ViewAdaptor
ViewManager --> LocalViewExchange
ViewManager --> ViewListener
ViewManager --> GlobalView
GlobalView *-- NodeView
ViewServer --> SourceView
ViewManager --> Snapshot
Snapshot *-- GlobalView
Snapshot *-- Router
Scheduler --> Snapshot
Scheduler --> Router
Scheduler --> ConnectionManager
@enduml
```

**核心数据结构**

| 数据结构 | 字段 | 类型 | 说明 | 取值范围/单位 |
| --- | --- | --- | --- | --- |
| ViewConfig | mode | ViewMode | Static或Dynamic | 枚举 |
| ViewConfig | role | ViewRole | Master或Slave | Dynamic必填 |
| ViewConfig | routerPolicy | RouterPolicy | VirtualNodeRing | 未知值拒绝 |
| SourceConfig | id | SourceId/ViewServerId | 稳定集群身份，不表示版本 | 同一ViewManager唯一 |
| SourceView | sourceEpoch | uint64 | source-local epoch | bootstrap为0，远端0允许替换 |
| GlobalView | nodeViews | map | 全局节点目录 | GlobalNodeId唯一 |
| GlobalView | kvnsViews | map | namespace成员列表 | 成员为NodeId |
| Snapshot | globalEpoch | uint64 | 按排序后的ViewServerId和sourceEpoch字符串拼接后计算的xxhash指纹 | 不表示新旧顺序 |
| SharedViewHeader | generation | uint64 | 共享内存版本 | 单调递增 |
| SharedViewHeader | payloadChecksum | uint64 | payload校验 | xxhash64 |
| SubTask | originalIndices | vector<size_t> | 输入顺序恢复 | 不重复丢失 |

### 配置文件结构与示例

配置文件采用 `key=value` 格式。配置解析器必须先生成完整的 bootstrap `GlobalView`，再交给 `ViewManager`。每个集群对应一个唯一的 `SourceId/ViewServerId`，每个节点至少配置稳定的 `LocalNodeId`、按顺序排列的 endpoint 列表和所属 `KvnsId`。多个 IP 使用分号分隔，endpoint 顺序就是 `ViewServer` 的尝试顺序。IP 只用于连接，不作为节点身份。

| 字段 | 必选条件 | 说明 |
| --- | --- | --- |
| `view.mode` | 全部模式 | `static` 或 `dynamic` |
| `view.role` | dynamic | `master` 或 `slave` |
| `view.cluster_count` | 全部模式 | 集群数量，必须大于0 |
| `view.refresh_interval_ms` | dynamic master | refresh round 周期 |
| `view.refresh_timeout_ms` | dynamic master | 单轮查询超时 |
| `view.shared_memory_name` | dynamic | POSIX共享内存名称 |
| `view.shared_memory_size` | dynamic | 能容纳双槽完整payload |
| `view.shared_memory_poll_interval_ms` | dynamic slave | Slave轮询周期 |
| `view.virtual_node_count` | 可选 | 默认128，必须大于0 |
| `view.cluster.<i>.id` | 全部模式 | 稳定SourceId/ViewServerId，不能重复 |
| `view.cluster.<i>.kvns_ids` | 全部模式 | 逗号分隔的LocalKvnsId |
| `view.cluster.<i>.node_count` | 全部模式 | bootstrap节点数量 |
| `view.cluster.<i>.node.<j>.id` | 全部模式 | 稳定LocalNodeId，集群内不能重复 |
| `view.cluster.<i>.node.<j>.ips` | 全部模式 | 按尝试顺序排列的IP，分号分隔 |
| `view.cluster.<i>.node.<j>.port` | 全部模式 | endpoint端口 |
| `view.cluster.<i>.node.<j>.protocol` | 全部模式 | `roce`、`ub`或`tcp` |
| `view.cluster.<i>.seed_node_ids` | dynamic master | 首轮查询入口节点 |

```ini
client.client_id=kvclient-master-0
view.mode=dynamic
view.role=master
view.cluster_count=1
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
```

Slave 使用相同的集群、namespace和节点身份配置，但不访问远端节点。它只读取同名共享内存。静态模式不配置 `view.role`、刷新参数或共享内存。

### SharedView共享内存序列化协议

共享内存布局固定为 `SharedMemoryHeader`、`Slot[0]`、`Slot[1]`。每个槽由固定宽度小端字段的 `SlotHeader` 和 length-delimited payload 组成。`SlotHeader` 字段顺序为 `magic:uint64`、`formatVersion:uint32`、`state:uint32`、`generation:uint64`、`payloadSize:uint64`、`payloadChecksum:uint64`、`globalEpoch:uint64`。状态取 `Empty`、`Writing` 或 `Ready`。

payload 只包含可跨进程解析的逻辑数据，不包含指针、`shared_ptr`、Router ring、连接对象或进程地址。所有整数使用little-endian。集合先写元素数量，字符串先写字节长度再写UTF-8内容。`GlobalView` 按 `GlobalNodeId` 升序编码节点目录，再按 `KvnsId` 升序编码namespace成员。节点字段依次编码 `GlobalNodeId`、`SourceId`、`LocalNodeId`、节点类型、节点版本、控制面状态和endpoint列表。namespace字段编码 `KvnsId`及升序的成员GlobalNodeId。`payloadChecksum=xxhash64(payload)`。

Master 选择非当前槽，先以release语义写入 `Writing`，完成payload、长度、checksum、GlobalEpoch和递增generation后再以release语义写入 `Ready`。Slave以acquire语义读取两个槽，选择generation最大的Ready槽，复制payload后再次校验状态、尺寸、checksum、generation和完整解码结果。读取到Writing、格式不兼容、checksum错误、generation变化或解码失败时丢弃该槽。Slave首次没有有效Ready槽时返回 `VIEW_NO_READY_SLOT` 并拒绝服务，已经运行的Slave保留当前Snapshot。

### GlobalEpoch与节点身份规则

每个 `ViewServerId` 在一个 `ViewManager` 内唯一且稳定，`SourceId` 与其使用同一身份字段。ViewManager按 `ViewServerId` 的确定性字节序排序，将对应的 `sourceEpoch` 转为字符串后直接拼接，再对完整字符串计算xxhash作为 `GlobalEpoch`。该值只作为变化指纹和诊断字段，不表示版本新旧。ViewManager仍必须比较规范化的完整GlobalView内容，因为字符串直接拼接可能产生碰撞，内容变化时即使epoch不变也必须发布Snapshot。

内部节点身份为 `(SourceId, LocalNodeId)`。对外 `GlobalNodeId=xxhash64(fixedEncode(SourceId, LocalNodeId))`。构造candidate时维护反向映射，发现碰撞立即拒绝candidate。bootstrap和远端 `sourceEpoch=0` 都允许替换已有视图，只有非零远端epoch小于当前非零lastGood epoch时才按回退错误处理。

**错误码与常量**

| 名称 | 值 | 含义 | 使用位置 |
| --- | --- | --- | --- |
| VIEW_CONFIG_INVALID | INVALID_ARGUMENT | 配置非法 | Init |
| VIEW_SOURCE_UNAVAILABLE | CONNECTION_ERROR/TIMEOUT | source不可用 | ViewServer |
| VIEW_PAYLOAD_INVALID | INVALID_ARGUMENT | 共享内存payload非法 | LocalViewExchange |
| VIEW_NO_READY_SLOT | NOT_INITIALIZED | Slave无有效共享视图 | Slave启动 |
| ROUTER_EMPTY_NAMESPACE | INVALID_ARGUMENT | namespace无可用节点 | Router::Build |
| ROUTER_INPUT_INVALID | INVALID_ARGUMENT | RouteKeys输入非法 | Router::RouteKeys |
| SHARED_VIEW_MAGIC | 固定uint64 | 共享内存格式标识 | SlotHeader |
| SHARED_VIEW_FORMAT_VERSION | 1 | wire format版本 | SlotHeader |

## Story交互流程

**初始化与模式选择**

```plantuml
@startuml
participant KVClient
participant ViewManager
participant ConfigFile
participant Router
participant LocalViewExchange
participant ViewListener
KVClient -> ConfigFile: Load key=value config
ConfigFile --> KVClient: ViewConfig
KVClient -> ViewManager: Init(ViewConfig)
ViewManager -> ViewManager: validate and build bootstrap GlobalView
alt static
  ViewManager -> Router: Build(bootstrap GlobalView)
  Router --> ViewManager: immutable Router
  ViewManager -> ViewManager: create Snapshot
  ViewManager -> ViewListener: synchronous NotifyViewUpdate
else dynamic master
  ViewManager -> Router: Build(bootstrap GlobalView)
  Router --> ViewManager: bootstrap Router
  ViewManager -> ViewManager: create bootstrap Snapshot
  ViewManager -> ViewListener: synchronous NotifyViewUpdate
  ViewManager -> ViewManager: start refresh loop
else dynamic slave
  ViewManager -> LocalViewExchange: Read()
  LocalViewExchange --> ViewManager: valid SharedView or error
  alt valid
    ViewManager -> Router: Build(SharedView.view)
    Router --> ViewManager: immutable Router
    ViewManager -> ViewListener: synchronous NotifyViewUpdate
  else invalid or absent
    ViewManager --> KVClient: reject service
  end
end
@enduml
```

初始化图中的 `ConfigFile -> KVClient` 表示配置解析只负责生成结构化 `ViewConfig`，不会直接创建 Router。`ViewManager -> Router` 表示 Router 只接收已经校验的 `GlobalView`。静态模式和动态 Master 会先发布配置构造的首个 Snapshot，动态 Slave 必须先从共享内存取得有效的 `SharedView`，然后在本地构造并发布 Snapshot。共享内存读取失败时，初始化流程在发布前结束并拒绝服务。

**动态Master与Slave更新**

```plantuml
@startuml
participant Master as MasterViewManager
participant ViewServer
participant ViewAdaptor
participant Shm as LocalViewExchange
participant Slave as SlaveViewManager
participant Router
Master -> ViewServer: GetAllView(deadline)
ViewServer -> ViewAdaptor: GetAllView(endpoint, previousEpoch)
ViewAdaptor --> ViewServer: SourceView or error
alt at least one source succeeds
  ViewServer --> Master: canonical SourceView plus stale sources
  Master -> Master: aggregate and compare normalized content
  Master -> Router: Build(new GlobalView)
  Router --> Master: immutable Router
  Master -> Shm: Publish(serialized SharedView)
  Master -> Master: synchronous notify listeners
else all sources fail
  ViewServer --> Master: bootstrap/lastGood and stale
  Master -> Master: retain current Snapshot
end
Slave -> Shm: Read latest Ready slot
alt valid new generation
  Shm --> Slave: SharedView
  Slave -> Router: Build(SharedView.view)
  Router --> Slave: immutable Router
  Slave -> Slave: publish new Snapshot
else invalid or unchanged
  Slave -> Slave: reject read and retain current state
end
@enduml
```

Master 到 `ViewServer` 的调用按该集群 `NodeView.endpoint` 的顺序尝试，任意一个 endpoint 返回完整视图即结束该 source 的本轮查询。ViewServer 将失败 source 的 `lastGood` 和 stale 状态交给 Master，Master 只在聚合视图通过校验且内容发生变化时构造新 Snapshot。Master 写入共享内存的是逻辑 `GlobalView`，Slave 读取后独立构造 Router，两个进程不共享进程内对象。无效槽位不会覆盖 Slave 当前 Snapshot。

## 运行设计

### 状态机

```plantuml
@startuml
[*] --> Uninitialized
Uninitialized --> Initialized : Init成功
Initialized --> Running : Start成功
Running --> Refreshing : Master refresh触发
Refreshing --> Running : round完成
Running --> Polling : Slave poll触发
Polling --> Running : 读取完成
Running --> Stopping : Stop
Stopping --> [*] : 线程退出
Initialized --> [*] : Start失败或拒绝服务
@enduml
```

| 当前状态 | 触发条件 | 目标状态 | 迁移动作 |
| --- | --- | --- | --- |
| Uninitialized | Init成功 | Initialized | 解析配置，构造bootstrap或准备共享内存 |
| Initialized | Static Start | Running | 构造并发布首个Snapshot |
| Initialized | Slave无Ready Slot | 终止 | 返回NO_READY_SLOT，拒绝服务 |
| Running | Master refresh | Refreshing | 只允许一个refresh round |
| Running | Slave poll | Polling | 读取最新generation |
| Refreshing | 至少一个source成功 | Running | 比较内容，必要时发布Snapshot |
| Refreshing | 所有source失败 | Running | 保留当前视图，记录stale |
| Running | Stop | Stopping | 停止线程并等待回调退出 |

### 并发与共享资源

| 共享资源 | 并发场景 | 保护机制 | 关联模块 |
| --- | --- | --- | --- |
| ViewManager refresh状态 | timer和手动触发并发 | 单round状态机、pending标志 | ViewManager |
| current source state | refresh读取和发布 | mutex或单线程所有权 | ViewManager |
| listener集合 | 注册与通知 | Start前注册，运行期只读 | ViewManager |
| Snapshot | 任务读取、View更新 | immutable + shared_ptr | Snapshot/Scheduler |
| SharedView slot | Master写、Slave读 | 双槽、state、generation、checksum | LocalViewExchange |

## SFMEA分析

| ID | 失效模式 | 触发条件 | 影响 | 检测 | 应对 |
| --- | --- | --- | --- | --- | --- |
| SF-01 | 配置解析失败 | mode、cluster、endpoint非法 | Client无法初始化 | 配置错误日志 | 返回INVALID_ARGUMENT |
| SF-02 | 所有source查询失败 | endpoint不可达或超时 | 视图不更新 | source错误和stale | 保留当前视图，首次Slave拒绝服务 |
| SF-03 | source epoch回退 | 返回epoch小于lastGood | 旧视图覆盖新视图 | epoch校验 | 丢弃该source结果 |
| SF-04 | SharedView半写入 | Slave读取Writing槽 | 读取错误视图 | state/checksum/generation | 丢弃并保留当前状态 |
| SF-05 | SharedView格式不兼容 | magic/version错误 | 无法解析 | header校验 | 拒绝服务或保留已运行Snapshot |
| SF-06 | Router构造失败 | namespace无Up节点 | 无法路由 | Build返回错误 | 不发布candidate |
| SF-07 | listener重复注册 | 同一对象再次注册 | 重复通知 | 注册表检查 | 返回RESOURCE_BUSY |
| SF-08 | listener重入 | 回调调用ViewManager | 死锁或状态破坏 | 线程/回调状态检测 | 返回REENTRANT或禁止调用 |
| SF-09 | GlobalNodeId碰撞 | 不同身份hash相同 | 路由身份歧义 | 映射表检查 | 拒绝candidate |
| SF-10 | refresh并发 | 多个触发同时到达 | 结果覆盖或重复查询 | active round标志 | 合并为pending |

## Onetrack设计

视图管理、路由管理和共享内存能力均属于KVClient公共能力。M800通过DPUViewAdaptor接入，M900保留Adaptor接口但不实现协议。Static、Dynamic Master和Dynamic Slave通过配置隔离，不引入产品专用分支。

## 可定位设计

- 初始化日志记录mode、role、source数量、bootstrap节点数量和GlobalEpoch。
- 每个refresh round记录sourceId、尝试endpoint、耗时、结果epoch、stale状态和是否发布Snapshot。
- 共享内存记录generation、slot、payloadSize、checksum校验结果和formatVersion。
- Router记录namespace、Up节点数量、virtualNodes和构造耗时。
- 错误日志不得输出key内容、认证信息或共享内存payload原文。

## 输入校验与安全设计

| 维度 | 规则 | 失败处理 | 关联模块 |
| --- | --- | --- | --- |
| 入参边界 | SourceId唯一，KvnsId和NodeId非空，endpoint合法，virtualNodes大于0 | Init失败 | ViewManager |
| 共享内存 | magic、version、size、checksum、generation必须有效 | 丢弃slot；Slave首次失败则拒绝服务 | LocalViewExchange |
| listener | 不允许重复对象，回调期间禁止重入 | 注册或调用失败 | ViewManager |
| 权限最小化 | 共享内存仅允许同部署KVClient进程访问 | 创建/打开失败 | LocalViewExchange |
| 敏感信息 | 不序列化key、密钥、认证信息 | 拒绝非法字段 | SharedView |
| 资源上限 | 限制source、node、namespace、endpoint和payload数量 | Init或解码失败 | 配置解析/解码 |

## 风险分析

| 风险 | 影响 | 应对 |
| --- | --- | --- |
| GlobalEpoch字符串拼接碰撞 | 变化指纹误判 | 同时比较规范化GlobalView内容 |
| 不同进程wire format不一致 | Slave无法读取 | 固定little-endian格式、version和checksum |
| 共享内存长期无Master更新 | Slave视图陈旧 | 记录generation和最后更新时间，按运行策略告警 |
| endpoint大量变化 | Router和连接资源重建开销 | 后台构造新Snapshot，不阻塞RouteKeys |
| listener同步回调耗时 | refresh线程延迟 | 记录回调耗时，listener不得执行阻塞操作 |

# Shard设计描述

## Shard依赖关系

| 序号 | Shard名称 | 职责 | 依赖前置 | 涉及接口 | 变更类型 | 文件路径 | 批次 | 可并行 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | SHARD-01 公共模型与校验 | 类型、配置和校验 | 无 | ViewConfig、GlobalView、Snapshot | 新增 | `kv_semantics/kvclient/include` | 1 | 是 |
| 2 | SHARD-02 Router Ring | 构造Ring和RouteKeys | SHARD-01 | Router::Build、RouteKeys | 新增 | `kv_semantics/kvclient/src/router` | 2 | 是 |
| 3 | SHARD-03 ViewAdaptor | M800查询任务适配 | SHARD-01 | ViewAdaptor::GetAllView | 新增 | `kv_semantics/kvclient/src/view` | 2 | 是 |
| 4 | SHARD-04 ViewServer | endpoint故障转移和lastGood | SHARD-01、03 | ViewServer::GetAllView | 新增 | `kv_semantics/kvclient/src/view` | 3 | 否 |
| 5 | SHARD-05 View聚合 | source合并、GlobalEpoch和GlobalNodeId | SHARD-01、04 | ViewManager::Refresh | 新增 | `kv_semantics/kvclient/src/view` | 4 | 否 |
| 6 | SHARD-06 SharedViewExchange | 共享内存wire format和双槽 | SHARD-01 | Publish、Read | 新增 | `kv_semantics/kvclient/src/view` | 3 | 是 |
| 7 | SHARD-07 Snapshot发布 | Router绑定Snapshot、listener同步通知 | SHARD-02、05 | NotifyViewUpdate | 新增 | `kv_semantics/kvclient/src/view` | 5 | 否 |
| 8 | SHARD-08 Scheduler适配 | 路由结果分组和顺序恢复 | SHARD-02 | RouteKeys、SubTask | 修改 | `kv_semantics/kvclient/src/scheduler` | 3 | 是 |
| 9 | SHARD-09 生命周期 | Static/Dynamic、Master/Slave启动停止 | SHARD-06、07 | Init、Start、Stop | 修改 | `kv_semantics/kvclient/src/view` | 6 | 否 |

## SHARD-01：公共模型与校验

### 实现接口

| 类 | 方法 | 参数 | 返回值 | 关键行为 |
| --- | --- | --- | --- | --- |
| ConfigParser | Parse | path | ViewConfig | 解析模式、集群、节点、共享内存配置 |
| ViewValidator | Validate | ViewConfig | Status | 校验身份、范围、引用和资源上限 |
| ViewComparer | Equals | GlobalView, GlobalView | bool | 规范化比较，不依赖哈希值 |

### 依赖接口

| 接口 | 来源 | 签名 | 异常处理 | 桩策略 |
| --- | --- | --- | --- | --- |
| 文件读取 | 系统 | `Read(path)` | 文件不存在返回错误 | fake文件系统 |

### DT设计

**因子：配置模式、身份唯一性、endpoint合法性、namespace引用、资源上限**

| 等价类编号 | 类型 | 描述 |
| --- | --- | --- |
| EC01-V1 | 有效 | static配置完整 |
| EC01-V2 | 有效 | dynamic master配置完整 |
| EC01-V3 | 有效 | dynamic slave配置完整 |
| EC01-I1 | 无效 | mode缺失 |
| EC01-I2 | 无效 | 重复SourceId或NodeId |
| EC01-I3 | 无效 | namespace引用不存在节点 |

| 用例ID | 来源 | 类型 | 优先级 | 用例描述 | 预期结果 |
| --- | --- | --- | --- | --- | --- |
| DT01-UC01 | EC01-V1 | 正常 | P0 | 解析static配置 | 返回完整ViewConfig |
| DT01-UC02 | EC01-V2 | 正常 | P0 | 解析dynamic master | 返回Master配置 |
| DT01-UC03 | EC01-I1 | 异常 | P0 | 缺少mode | 返回INVALID_ARGUMENT |
| DT01-UC04 | EC01-I2 | 异常 | P0 | 重复SourceId | 拒绝配置 |

## SHARD-02：Router Ring

### 实现接口

| 类 | 方法 | 参数 | 返回值 | 关键行为 |
| --- | --- | --- | --- | --- |
| Router | Build | GlobalView, size_t, out | Status | 仅Up节点构造每namespace ring |
| Router | RouteKeys | KvnsId, keys, nodes | Status | 输出与输入一一对应 |

### 契约式规则

| 方法 | 前置条件 | 后置条件 | 不变式 |
| --- | --- | --- | --- |
| Build | GlobalView通过校验 | 成功返回不可变Router | 同输入得到同ring |
| RouteKeys | namespace存在且有ring | nodes数量等于keys数量 | Router不修改输入 |

### DT设计

**因子：namespace成员、虚拟节点数、key数量、节点状态**

| 用例ID | 来源 | 类型 | 优先级 | 用例描述 | 预期结果 |
| --- | --- | --- | --- | --- | --- |
| DT02-UC01 | EC02-V1 | 正常 | P0 | 单namespace单节点 | 所有key路由到该节点 |
| DT02-UC02 | EC02-V2 | 正常 | P0 | 多namespace多节点 | 各namespace独立路由 |
| DT02-UC03 | EC02-I1 | 异常 | P0 | namespace无Up节点 | Build失败 |
| DT02-UC04 | EC02-I2 | 异常 | P1 | 空keys | 返回空结果 |

## SHARD-03：ViewAdaptor

### 实现接口

| 类 | 方法 | 参数 | 返回值 | 关键行为 |
| --- | --- | --- | --- | --- |
| ViewAdaptor | GetAllView | endpoint、previousEpoch、out | Status | 返回完整SourceView |
| DPUViewAdaptor | GetAllView | 同上 | Status | 通过Scheduler提交查询视图任务 |

### 桩描述

| 打桩目标 | 策略 | 替换方式 | 桩行为 | 原因 |
| --- | --- | --- | --- | --- |
| Scheduler | fake | 构造注入 | 正常、超时、失败、损坏payload | 独立验证协议解析 |
| RDMA回写 | fake | 运行时注入 | 延迟或不返回 | 验证timeout |

### DT设计

| 用例ID | 来源 | 类型 | 优先级 | 用例描述 | 预期结果 |
| --- | --- | --- | --- | --- | --- |
| DT03-UC01 | EC03-V1 | 正常 | P0 | 返回完整视图 | SourceView正确生成 |
| DT03-UC02 | EC03-I1 | 异常 | P0 | 查询超时 | 返回TIMEOUT |
| DT03-UC03 | EC03-I2 | 异常 | P0 | payload损坏 | 返回VIEW_PAYLOAD_INVALID |

## SHARD-04：ViewServer

### 实现接口

| 类 | 方法 | 参数 | 返回值 | 关键行为 |
| --- | --- | --- | --- | --- |
| ViewServer | GetAllView | deadline | Status | 按endpoint顺序尝试，任一成功即结束 |
| ViewServer | GetLastGood | 无 | SourceView | 返回bootstrap或最近成功视图 |

### DT设计

| 用例ID | 来源 | 类型 | 优先级 | 用例描述 | 预期结果 |
| --- | --- | --- | --- | --- | --- |
| DT04-UC01 | EC04-V1 | 正常 | P0 | 第一个endpoint成功 | 不尝试后续endpoint |
| DT04-UC02 | EC04-V2 | 正常 | P0 | 前两个失败，第三个成功 | 返回第三个结果 |
| DT04-UC03 | EC04-I1 | 异常 | P0 | 所有endpoint失败 | 保留lastGood并标记stale |

## SHARD-05：View聚合与Snapshot

### 实现接口

| 类 | 方法 | 参数 | 返回值 | 关键行为 |
| --- | --- | --- | --- | --- |
| ViewManager | Init | ViewConfig | Status | 构造bootstrap状态 |
| ViewManager | Publish | Snapshot | Status | 同步通知listener，不持有SnapshotRef |
| ViewManager | Refresh | 无 | Status | 合并source并按内容变化发布 |

### 契约式规则

| 方法 | 前置条件 | 后置条件 | 不变式 |
| --- | --- | --- | --- |
| Init | 配置通过校验 | 当前source state可用 | SourceId唯一 |
| Publish | Snapshot完整且Router可用 | listener依次收到同一对象 | 已发布Snapshot不可变 |
| Refresh | 最多一个active round | 成功时发布新Snapshot | 失败不清空当前视图 |

### DT设计

| 用例ID | 来源 | 类型 | 优先级 | 用例描述 | 预期结果 |
| --- | --- | --- | --- | --- | --- |
| DT05-UC01 | EC05-V1 | 正常 | P0 | bootstrap构造Snapshot | 发布成功 |
| DT05-UC02 | EC05-V2 | 正常 | P0 | source内容变化但epoch不变 | 发布新Snapshot |
| DT05-UC03 | EC05-I1 | 异常 | P0 | 所有source失败 | 保留当前视图 |
| DT05-UC04 | EC05-I2 | 异常 | P0 | Router构造失败 | 不发布candidate |

## SHARD-06：SharedViewExchange

### 实现接口

| 类 | 方法 | 参数 | 返回值 | 关键行为 |
| --- | --- | --- | --- | --- |
| LocalViewExchange | Publish | SharedView | Status | 写非当前槽，Ready后发布generation |
| LocalViewExchange | Read | SharedView& | Status | 读取最高有效generation |

### DT设计

| 用例ID | 来源 | 类型 | 优先级 | 用例描述 | 预期结果 |
| --- | --- | --- | --- | --- | --- |
| DT06-UC01 | EC06-V1 | 正常 | P0 | 写入并读取完整payload | Read成功 |
| DT06-UC02 | EC06-I1 | 异常 | P0 | Writing槽 | 丢弃 |
| DT06-UC03 | EC06-I2 | 异常 | P0 | checksum错误 | 返回payload错误 |
| DT06-UC04 | EC06-I3 | 异常 | P0 | 无Ready Slot | Slave拒绝服务 |

## SHARD-07：Snapshot发布

### 实现接口

| 类 | 方法 | 参数 | 返回值 | 关键行为 |
| --- | --- | --- | --- | --- |
| ViewListener | NotifyViewUpdate | SnapshotRef | Status | 同步接收Snapshot |
| Snapshot | Compare | previous、diff | Status | 生成增删改集合 |
| Snapshot | RouteKeys | kvns、keys、nodes | Status | 委托Router路由 |

### DT设计

| 用例ID | 来源 | 类型 | 优先级 | 用例描述 | 预期结果 |
| --- | --- | --- | --- | --- | --- |
| DT07-UC01 | EC07-V1 | 正常 | P0 | 多listener注册 | 都收到同一Snapshot |
| DT07-UC02 | EC07-I1 | 异常 | P0 | 重复listener | 注册失败 |
| DT07-UC03 | EC07-I2 | 异常 | P0 | callback重入 | 被拒绝 |

## SHARD-08：Scheduler适配

### 实现接口

| 类 | 方法 | 参数 | 返回值 | 关键行为 |
| --- | --- | --- | --- | --- |
| Scheduler | RouteAndGroup | command、keys、Snapshot | SubTask列表 | 按NodeId分组并保存索引 |
| Scheduler | Aggregate | childResults | TaskResult | 恢复原输入顺序 |

## SHARD-09：生命周期

### 实现接口

| 类 | 方法 | 参数 | 返回值 | 关键行为 |
| --- | --- | --- | --- | --- |
| ViewManager | Start | 无 | Status | Static、Master、Slave分支启动 |
| ViewManager | Stop | 无 | Status | 停止线程并保证不再回调 |

### DT设计

| 用例ID | 来源 | 类型 | 优先级 | 用例描述 | 预期结果 |
| --- | --- | --- | --- | --- | --- |
| DT09-UC01 | EC09-V1 | 正常 | P0 | Static启动 | 只发布一次，不刷新 |
| DT09-UC02 | EC09-V2 | 正常 | P0 | Master启动 | 进入refresh loop |
| DT09-UC03 | EC09-I1 | 异常 | P0 | Slave无Ready Slot | 初始化拒绝服务 |
| DT09-UC04 | EC09-I2 | 异常 | P0 | Stop并发执行 | 线程退出且无回调 |

# 开发自验证用例

| 用例ID | 用例名称 | 级别 | 预置条件 | 测试步骤 | 预期结果 | 执行结果 |
| --- | --- | --- | --- | --- | --- | --- |
| SV-01 | Static初始化和路由 | P0 | Static配置、有效节点 | Init、Start、RouteKeys | Snapshot和路由可用 | 待执行 |
| SV-02 | Master首轮刷新 | P0 | Bootstrap和fake ViewAdaptor | Start、刷新、读取共享内存 | 新Snapshot和generation发布 | 待执行 |
| SV-03 | Slave读取共享视图 | P0 | Master已写入Ready Slot | Slave启动并poll | 读取成功并构造Router | 待执行 |
| SV-04 | Slave无有效共享视图 | P0 | 无Ready Slot | Slave启动 | 拒绝服务 |
| SV-05 | source失败保留lastGood | P0 | 已有有效视图 | 所有endpoint失败 | 当前视图不清空 |
| SV-06 | Snapshot隔离在途任务 | P0 | V100任务运行 | 发布V101后继续V100任务 | 旧任务路由不变化 |
| SV-07 | listener同步发布 | P1 | 两个listener | 发布Snapshot | 两者同步收到同一对象 |
| SV-08 | payload损坏恢复 | P1 | checksum错误slot | Slave读取 | 丢弃slot并保留运行状态 |

# 交付约束与收尾

## 编码约束

| 类型 | 约束内容 |
| --- | --- |
| 必须遵守 | Snapshot发布后不可变；所有共享内存payload必须可序列化；错误使用Status；所有refresh round串行 |
| 禁止改动 | 不修改无关业务接口；不写入STL指针、进程指针、认证信息和业务key |
| 必须复用 | 项目已有Status、日志、Scheduler和Router基础设施 |
| 命名/目录约定 | ViewManager/ViewServer/ViewAdaptor/LocalViewExchange位于`kv_semantics/kvclient`对应目录 |

## 开放问题与假设

**开放问题**

| 编号 | 问题描述 | 影响 | 暂定方案 | 决策人/状态 |
| --- | --- | --- | --- | --- |
| OP-01 | M800查询视图任务的具体wire payload | 影响DPUViewAdaptor实现 | 先使用完整M800ViewQueryResult抽象 | 待协议负责人确认 |
| OP-02 | GlobalNodeId的xxhash64固定编码和seed | 影响跨进程稳定路由 | 固定公共seed并写入常量 | 待接口负责人确认 |
| OP-03 | listener回调错误码命名 | 影响日志和测试 | 记录错误，不回滚Snapshot | 待接口负责人确认 |

**假设清单**

| 编号 | 假设内容 | 验证方式 |
| --- | --- | --- |
| AS-01 | 所有source返回的视图信息保持一致 | fake多source测试和联调验证 |
| AS-02 | 共享内存进程具有相同wire format版本 | formatVersion校验和启动检查 |
| AS-03 | 一个共享内存名称只有一个Master写入者 | 部署配置检查 |
| AS-04 | Router输入的GlobalView已完成节点和namespace校验 | ViewManager单元测试 |

