# inference-session-state-compaction-validator

推理会话 KV block 管理器：在**后台压缩、并发请求、请求取消**三者之间保持
引用与快照一致，并附带可直接运行的验收验证器。

仅依赖 Python 3 标准库，无需安装第三方包。

## 要解决的问题

后台压缩把旧 generation 的物理 KV block 搬到新 block 时：

- 活动请求仍引用旧 generation 并继续写入，不能读到已失效 block；
- 取消请求容易留下无法释放的引用，或被重复回收；
- 压缩发布与请求提交/取消并发，快照发布必须原子、内容必须正确；
- 内存受固定预算限制，压缩停顿与吞吐损失有硬性 SLO。

## 设计概览

核心是 **RCU generation + 快照 pin（epoch 宽限期）+ block 引用计数**。

| 组件 | 文件 | 职责 |
| --- | --- | --- |
| `BlockPool` | `kvcompaction/pool.py` | 固定容量物理块池，引用计数 + FREE/ALIVE 状态机 |
| `SessionSnapshot` | `kvcompaction/snapshot.py` | 不可变逻辑→物理映射，pin 计数，一次性回收守卫 |
| `BlockManager` | `kvcompaction/manager.py` | 会话、快照发布、重新锚定、O(1) 回收队列、审计 |
| `Request` | `kvcompaction/request.py` | 请求生命周期、内容校验、恰好一次清理 |
| `Compactor` | `kvcompaction/compactor.py` | 后台线程，锁外拷贝 + O(1) 指针发布 |
| `Metrics` | `kvcompaction/metrics.py` | 指标与一致性违例收集 |

### 一致性如何保证

1. **活动请求不读失效 block**：请求附着时 `pin` 住当前不可变快照。压缩只
   拷贝出新 block 并发布新快照，旧 block 在最后一个 pin 释放前绝不回收。
2. **快照发布原子且正确**：快照表是不可变 `tuple`，发布是一次受锁保护的
   指针交换；拷贝内容逐块比对，发布前校验 generation，并发提交导致版本
   前进时压缩中止并精确归还中转块。
3. **零重复回收**：block 引用计数与 FREE/ALIVE 状态机对任何非法转换硬报
   错；快照 `reclaim` 带 once 守卫；请求取消/完成/异常共用带 once 锁的
   统一清理入口，重复取消只计数、不重复释放。
4. **固定内存预算**：`BlockPool` 容量构造时固定，分配永不超预算；耗尽先
   回收无 pin 旧快照，仍不足则压缩中止或请求退避重试，绝不越界。
5. **低停顿**：KV 搬运在 manager 锁外完成，持锁区间只有指针交换与引用
   计数更新（微秒级）；回收走 O(1) 队列，避免持锁全表扫描。

锁顺序固定为单一 manager 锁，pool/snapshot 内部锁不互相嵌套，分配与
回收均在 manager 锁外执行，从结构上消除死锁。

## 目录结构

```
kvcompaction/          核心实现（无第三方依赖）
tests/
  support.py           并发工作负载：写者、长期读者、突发取消器
  test_consistency.py  快照原子性、旧代保护、压缩中止、预算、引用计数
  test_cancellation.py 恰好一次释放、并发取消、压缩下取消无泄漏
  test_soak.py         持续推理 + 突发取消 + 高频压缩 + 小预算压力
bench/
  perf_benchmark.py    临界区微基准 + A/B 交错稳态吞吐门禁
run_validator.py       一键验收入口
```

## 运行验收

```bash
python3 run_validator.py
```

或分步运行：

```bash
python3 -m unittest discover -s tests -v   # 功能测试
python3 bench/perf_benchmark.py            # 性能门禁
```

## 验收门禁与实测

在 16 核环境实测（结果随机器调度略有波动）：

| 门禁 | 阈值 | 实测 |
| --- | --- | --- |
| 快照发布临界区停顿 | <= 50 ms | 约 0.3 ms |
| 稳态吞吐下降（A/B 配对截尾均值） | <= 10% | 约 0.4–3.3% |
| 峰值 block 占用 | <= 固定预算 | 全程不越界 |
| 失效读 / 错误快照 / 重复回收 | 0 | 0 |

性能测量方法：

- **停顿**用临界区微基准在 6 线程锁竞争下读取 manager 在持锁区间内记录的
  纯临界区耗时，排除锁排队与操作系统调度噪声；
- **吞吐**复用同一池与线程组做 A/B 交错采样（基线为等节奏后台占位线程，
  对照差异只来自“是否压缩”），对配对差值取截尾均值，控制调度漂移；
- 压缩器带碎片水位自适应触发，低压力时空转，避免无意义搬运。

## 关键不变量（`BlockManager.audit` 全量校验）

- 每个 ALIVE block 的引用计数 == 引用它的快照数 + 请求尾块/压缩中转临时引用；
- 任何存活快照引用的 block 必须 ALIVE，FREE block 残引用立即报错；
- 会话当前快照不得处于退役/回收状态，generation 单调一致；
- 活动请求尾块唯一且存活，压缩中转集合最终清空。
