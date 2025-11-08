# ClickHouse MergeTree 表写入链路详解

## 概述
本文档详细梳理了 ClickHouse MergeTree 表的完整写入链路,从 SQL 解析到数据落盘的全过程。

## 写入链路流程图

```
INSERT 查询
    ↓
InterpreterInsertQuery::execute()
    ↓
    ├─ 获取目标表 (getTable)
    ├─ 检查权限和事务支持
    ├─ 获取表锁
    └─ 构建写入 Pipeline
        ↓
        ├─ 如果是 INSERT SELECT
        │   ↓
        │   buildInsertSelectPipeline()
        │       ├─ 构建 SELECT 查询的 Pipeline
        │       └─ addInsertToSelectPipeline()
        │           ├─ 类型转换 (ExpressionTransform)
        │           ├─ 计数统计 (CountingTransform)
        │           ├─ 数据压缩 (PlanSquashingTransform)
        │           ├─ 去重 Token 处理 (DeduplicationToken)
        │           └─ 创建 Sink Chains
        │
        └─ 如果是普通 INSERT
            ↓
            buildInsertPipeline()
                ├─ 创建 InsertDependencies (处理物化视图等)
                ├─ 添加去重 Token
                ├─ 添加压缩转换
                └─ 创建 QueryPipeline
    ↓
StorageMergeTree::write()
    ↓
    创建 MergeTreeSink
        ↓
MergeTreeSink::consume(Chunk)
    ↓
    ├─ 延迟检查 (delayInsertOrThrowIfNeeded)
    ├─ 转换动态列为 Tuple
    └─ 分区处理
        ↓
        MergeTreeDataWriter::splitBlockIntoParts()
            ├─ 检查 Block 结构
            ├─ 计算分区键表达式
            ├─ 按分区键分散数据 (buildScatterSelector)
            └─ 返回 BlocksWithPartition
        ↓
        对每个分区 Block:
            ↓
            MergeTreeSink::writeNewTempPart()
                ↓
                MergeTreeDataWriter::writeTempPart()
                    ↓
                    writeTempPartImpl()
                        ├─ 创建 MergeTreeTemporaryPart
                        ├─ 计算 MinMax 索引
                        ├─ 生成 Part 名称和信息
                        ├─ 创建临时目录 (tmp_insert_*)
                        ├─ 处理 Skip Indexes (如果启用)
                        ├─ 处理统计信息 (如果启用)
                        ├─ 执行排序键和索引表达式
                        ├─ 数据排序 (stableGetPermutation)
                        ├─ optimize_on_insert 合并 (如果启用)
                        ├─ 预留磁盘空间 (reserveSpacePreferringTTLRules)
                        ├─ 创建 MutableDataPart
                        ├─ 写入数据流
                        │   ├─ 主数据列 (MergedBlockOutputStream)
                        │   ├─ 主键索引
                        │   ├─ Skip Indexes
                        │   ├─ 统计信息
                        │   └─ Projection (投影)
                        └─ 返回 TemporaryPart
        ↓
        MergeTreeDelayedChunk (延迟写入优化)
            ├─ 累积多个 Partition
            └─ 批量 finalize
        ↓
MergeTreeSink::finishDelayedChunk()
    ↓
    对每个 Partition:
        ├─ TemporaryPart::finalize()
        │   └─ 完成所有流的写入
        ↓
        └─ MergeTreeSink::commitPart()
            ↓
            MergeTreeData::Transaction
                ├─ 获取 Parts 锁
                ├─ fillNewPartName() - 分配最终 Part 名称
                ├─ 去重检查 (DeduplicationLog)
                │   └─ 如果重复则跳过
                └─ renameTempPartAndAdd()
                    ├─ 重命名临时目录到正式名称
                    ├─ 将 Part 添加到 Active Parts
                    └─ 提交事务
            ↓
            ├─ prewarmCaches() - 预热缓存
            ├─ PartLog::addNewPart() - 记录 Part 日志
            └─ 触发后台合并 (background_operations_assignee.trigger())
```

## 关键组件详解

### 1. InterpreterInsertQuery
**文件位置**: `src/Interpreters/InterpreterInsertQuery.cpp`

**主要职责**:
- 解析和执行 INSERT 查询
- 构建写入 Pipeline
- 处理 INSERT SELECT 和普通 INSERT 两种模式
- 支持分布式写入和并行副本

**核心方法**:
- `execute()`: 主入口,返回 BlockIO
- `buildInsertPipeline()`: 构建普通 INSERT 的 Pipeline
- `buildInsertSelectPipeline()`: 构建 INSERT SELECT 的 Pipeline
- `addInsertToSelectPipeline()`: 添加写入相关的 Transform

### 2. StorageMergeTree
**文件位置**: `src/Storages/StorageMergeTree.h/cpp`

**主要职责**:
- MergeTree 表的存储引擎实现
- 创建写入 Sink
- 管理 Parts 的生命周期
- 后台合并和 Mutation 调度

**核心方法**:
```cpp
SinkToStoragePtr write(
    const ASTPtr & query, 
    const StorageMetadataPtr & metadata_snapshot, 
    ContextPtr context, 
    bool async_insert
) override
```

**关键成员**:
- `MergeTreeDataWriter writer`: 负责写入新 Part
- `MergeTreeDataMergerMutator merger_mutator`: 负责合并和变更
- `MergeTreeDeduplicationLog* deduplication_log`: 去重日志

### 3. MergeTreeSink
**文件位置**: `src/Storages/MergeTree/MergeTreeSink.h/cpp`

**主要职责**:
- 实现 SinkToStorage 接口
- 接收 Chunk 并写入存储
- 管理延迟写入优化
- 提交 Part 到存储

**核心方法**:
- `consume(Chunk & chunk)`: 消费数据块
- `onStart()`: 写入前检查(如 parts 数量限制)
- `onFinish()`: 完成写入,提交所有延迟的 Part
- `writeNewTempPart()`: 写入临时 Part
- `commitPart()`: 提交 Part 到存储
- `finishDelayedChunk()`: 完成延迟写入的 Chunk

**延迟写入机制**:
```cpp
struct MergeTreeDelayedChunk {
    struct Partition {
        TemporaryPartPtr temp_part;
        UInt64 elapsed_ns;
        String block_dedup_token;
        ProfileEvents::Counters part_counters;
    };
    std::vector<Partition> partitions;
};
```

### 4. MergeTreeDataWriter
**文件位置**: `src/Storages/MergeTree/MergeTreeDataWriter.h/cpp`

**主要职责**:
- 将数据块写入新的 Part
- 处理分区逻辑
- 排序和合并数据
- 创建索引和统计信息

**核心方法**:
- `splitBlockIntoParts()`: 按分区键分割 Block
- `writeTempPart()`: 写入临时 Part
- `writeTempPartImpl()`: 实际写入逻辑
- `mergeBlock()`: 在插入时合并数据(optimize_on_insert)

**写入流程细节**:
1. **分区计算**: 执行分区键表达式,计算每行的分区值
2. **数据分散**: 使用 Selector 将数据按分区分散
3. **排序**: 按照 ORDER BY 键排序数据
4. **合并**: 如果启用 optimize_on_insert,执行即时合并
5. **写入**: 通过 MergedBlockOutputStream 写入数据文件

### 5. MergeTreeTemporaryPart
**文件位置**: `src/Storages/MergeTree/MergeTreeDataWriter.h`

**主要职责**:
- 表示一个正在写入的临时 Part
- 管理多个写入流
- 提供 finalize() 和 cancel() 方法

**结构**:
```cpp
struct MergeTreeTemporaryPart {
    MergeTreeData::MutableDataPartPtr part;
    
    struct Stream {
        std::unique_ptr<MergedBlockOutputStream> stream;
        MergedBlockOutputStream::Finalizer finalizer;
    };
    
    std::vector<Stream> streams;
    scope_guard temporary_directory_lock;
    
    void cancel();
    void finalize();
    void prewarmCaches();
};
```

### 6. 数据流转换 (Transforms)

Pipeline 中的关键 Transform:

1. **ExpressionTransform**: 类型转换,将 SELECT 结果转换为目标表的列类型
2. **CountingTransform**: 统计写入的行数和字节数,用于 Quota 和进度报告
3. **PlanSquashingTransform**: 计划压缩,决定何时压缩小块
4. **ApplySquashingTransform**: 应用压缩,实际合并小块为大块
5. **DeduplicationToken Transforms**: 
   - `AddTokenInfoTransform`: 添加去重 Token 信息
   - `SetUserTokenTransform`: 设置用户指定的去重 Token
   - `SetSourceBlockNumberTransform`: 设置源块编号

## 关键配置参数

### 写入相关设置

| 设置项 | 说明 | 默认值 |
|--------|------|--------|
| `max_partitions_per_insert_block` | 单个 INSERT 块允许的最大分区数 | 100 |
| `max_insert_threads` | INSERT 查询的最大线程数 | 1 |
| `min_insert_block_size_rows` | 插入块的最小行数 | 1048576 |
| `min_insert_block_size_bytes` | 插入块的最小字节数 | 268435456 |
| `insert_deduplicate` | 是否启用插入去重 | true |
| `insert_deduplication_token` | 用户指定的去重 Token | "" |
| `optimize_on_insert` | 插入时是否优化(合并)数据 | true |
| `insert_null_as_default` | 将 NULL 值作为默认值插入 | true |
| `materialize_skip_indexes_on_insert` | 插入时是否物化跳数索引 | false |
| `materialize_statistics_on_insert` | 插入时是否物化统计信息 | false |
| `max_insert_delayed_streams_for_parallel_write` | 并行写入的最大延迟流数 | 1000 |

### MergeTree 引擎设置

| 设置项 | 说明 | 默认值 |
|--------|------|--------|
| `parts_to_throw_insert` | 抛出异常的 Part 数量阈值 | 300 |
| `parts_to_delay_insert` | 延迟插入的 Part 数量阈值 | 150 |
| `max_delay_to_insert` | 最大插入延迟(秒) | 1 |
| `fsync_after_insert` | 插入后是否 fsync | false |
| `fsync_part_directory` | 是否 fsync Part 目录 | false |
| `optimize_row_order` | 是否优化行顺序 | false |

## 写入优化机制

### 1. 数据压缩 (Squashing)
- **目的**: 将小块合并为大块,减少 Part 数量
- **触发条件**: 
  - `shouldAddSquashingForStorage()` 返回 true
  - 非 async_insert 模式
  - 非分布式前台插入
- **实现**: PlanSquashingTransform + ApplySquashingTransform

### 2. 延迟写入 (Delayed Write)
- **目的**: 批量完成多个分区的写入,提高并行度
- **机制**: 
  - 累积多个 TemporaryPart 到 MergeTreeDelayedChunk
  - 当流数量超过 `max_insert_delayed_streams_for_parallel_write` 时批量 finalize
- **优势**: 支持并行写入到不同磁盘

### 3. 插入时优化 (optimize_on_insert)
- **目的**: 在写入时就合并重复数据,减少后续合并负担
- **适用引擎**: 
  - ReplacingMergeTree
  - SummingMergeTree
  - AggregatingMergeTree
  - CollapsingMergeTree
  - VersionedCollapsingMergeTree
- **实现**: `MergeTreeDataWriter::mergeBlock()`

### 4. 去重机制
- **实现**: MergeTreeDeduplicationLog
- **原理**: 
  - 基于 Block ID 进行去重
  - Block ID = Hash(partition_id, minmax_index, data_hash)
  - 支持用户自定义去重 Token
- **检查点**: `commitPart()` 中的 `deduplication_log->addPart()`

### 5. 插入延迟 (Insert Delay)
- **目的**: 当 Part 数量过多时,延迟或拒绝插入
- **检查点**: 
  - `onStart()`: 写入前检查,可以抛异常
  - `consume()`: 每个块之前检查,仅延迟
- **实现**: `delayInsertOrThrowIfNeeded()`

## Part 命名规则

### Part 名称格式
```
{partition_id}_{min_block}_{max_block}_{level}[_{mutation}]
```

**示例**:
- `20230101_123_123_0`: 分区 20230101,块号 123,level 0
- `20230101_123_125_1`: 合并后的 Part,level 1
- `all_1_1_0_5`: 带 mutation 版本 5 的 Part

### 临时 Part 命名
```
tmp_insert_{postfix}_{partition_id}_{min_block}_{max_block}_{level}
```

**示例**:
- `tmp_insert_20230101_123_123_0`
- `tmp_insert_abc123_20230101_123_123_0` (带 postfix)

## 事务和并发控制

### 1. Parts 锁
- **类型**: `DataPartsLock` (读写锁)
- **保护**: Parts 集合的读写
- **获取**: `storage.lockParts()`

### 2. 表锁
- **类型**: `TableLockHolder`
- **保护**: 表结构不被修改
- **获取**: `table->lockForShare()`

### 3. 临时目录锁
- **类型**: `scope_guard`
- **保护**: 防止临时目录冲突
- **获取**: `data.getTemporaryPartDirectoryHolder()`

### 4. Committing Blocks
- **目的**: 跟踪正在提交的块,避免并发冲突
- **实现**: `CommittingBlocksSet` + mutex + condition_variable
- **方法**: 
  - `allocateBlockNumber()`: 分配块号
  - `removeCommittingBlock()`: 移除提交记录

## 错误处理

### 1. 写入失败回滚
- **临时 Part 清理**: 析构函数中调用 `temp_part->cancel()`
- **事务回滚**: `MergeTreeData::Transaction` 未 commit 则自动回滚

### 2. 去重检测
- **重复块**: 返回 false,不抛异常
- **日志记录**: "Block with ID {} already exists"
- **指标**: `ProfileEvents::DuplicatedInsertedBlocks`

### 3. 磁盘空间不足
- **检查点**: `reserveSpacePreferringTTLRules()`
- **异常**: `ErrorCodes::NOT_ENOUGH_SPACE`

### 4. 分区数量过多
- **检查点**: `buildScatterSelector()`
- **异常**: `ErrorCodes::TOO_MANY_PARTS`
- **配置**: `throw_on_max_partitions_per_insert_block`

## 性能监控

### ProfileEvents 指标

**写入相关**:
- `MergeTreeDataWriterBlocks`: 写入的块数
- `MergeTreeDataWriterRows`: 写入的行数
- `MergeTreeDataWriterUncompressedBytes`: 未压缩字节数
- `MergeTreeDataWriterCompressedBytes`: 压缩字节数
- `MergeTreeDataWriterSortingBlocksMicroseconds`: 排序耗时
- `MergeTreeDataWriterMergingBlocksMicroseconds`: 合并耗时

**去重相关**:
- `DuplicatedInsertedBlocks`: 重复块数量

**拒绝相关**:
- `RejectedInserts`: 被拒绝的插入数

### PartLog 日志
- **记录内容**: Part 创建、合并、删除等事件
- **字段**: 
  - `event_type`: NEW_PART, MERGE_PARTS, etc.
  - `duration_ms`: 操作耗时
  - `rows`: 行数
  - `bytes_compressed_on_disk`: 压缩后大小
  - `bytes_uncompressed`: 未压缩大小

## 特殊场景

### 1. INSERT SELECT
- **优化**: `optimize_trivial_insert_select`
- **并行**: 支持并行副本读取
- **分布式**: 支持分布式写入

### 2. 异步插入 (async_insert)
- **特点**: 不压缩,不延迟
- **去重**: 支持异步插入去重
- **Token**: AsyncInsertInfo 携带去重信息

### 3. 物化视图
- **实现**: InsertDependenciesBuilder
- **链式写入**: 主表 → 物化视图 → 目标表
- **并行**: 支持 `parallel_view_processing`

### 4. 分布式表
- **前台插入**: `distributed_foreground_insert=1`
- **后台插入**: 写入本地目录,异步发送
- **去重**: 分布式去重支持

## 总结

ClickHouse MergeTree 表的写入链路是一个高度优化的系统,主要特点:

1. **Pipeline 架构**: 基于 Processor 的流式处理
2. **分区并行**: 自动按分区键分散数据,支持并行写入
3. **延迟优化**: 批量完成多个分区的写入
4. **即时合并**: 插入时可选合并,减少后续负担
5. **去重保证**: 基于 Block ID 的幂等写入
6. **流量控制**: 根据 Part 数量自动延迟或拒绝
7. **事务保证**: 原子性提交,失败自动回滚
8. **性能监控**: 完善的指标和日志系统

理解这个写入链路对于优化 ClickHouse 写入性能、排查写入问题、以及进行二次开发都非常重要。

