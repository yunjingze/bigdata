# 实验四 并行化数据挖掘算法设计 —— Apriori 频繁项集挖掘（Spark 并行 vs 单机）

《大数据管理与分析》实验四代码：针对自制购物篮数据集，分别用**单机纯 Python**与 **Spark 并行**两种方式实现 Apriori 频繁项集挖掘，验证两者结果完全一致，并比较运行时间。

本实验属于课程代码仓 <https://github.com/yunjingze/bigdata>，与本仓库中的 `shandong-bigdata-lab1`、`shandong-bigdata-lab2`、`shandong-bigdata-lab3` 并列。

## 1 算法与并行化设计

### 1.1 Apriori（两个版本共用同一套逻辑）

1. **k=1**：统计每个商品的支持度计数，保留 >= min_count 的商品，得到频繁 1-项集 F1。
2. **k>=2**：
   - 候选生成：对 F(k-1) 做前缀连接，并用 Apriori 性质剪枝（候选的任一 (k-1) 子集必须频繁）；
   - 支持度计数：扫描全部交易，枚举每条交易内的 k 元组合，命中候选集则计数 +1；
   - 保留计数 >= min_count 的项集作为 F(k)，F(k) 为空时停止。
3. 两个不改变结果的优化：**交易缩减**（只保留出现在 F(k-1) 中的商品）、**候选集建 set 做 O(1) 命中判断**。

### 1.2 并行化关键点（spark/apriori_spark.py）

| 环节 | 单机版 | 并行版 |
| --- | --- | --- |
| 数据读取 | 打开本地文件逐行读 | `sc.textFile` 从 HDFS 读，`cache()` 到内存，各层复用 |
| 候选生成 | Driver 本地生成 | 仍在 Driver 生成（候选集很小），用 `broadcast` 广播到 Executor |
| 支持度计数 | 单进程 for 循环 | `mapPartitions` 分区内局部计数（Map 端聚合）+ `reduceByKey` 全局汇总 |
| 频繁项集收集 | 直接保存在内存 | `collect()` 回 Driver（数量远小于交易数） |

即“**Driver 生成候选 + Worker 分布式计数 + 全局归并**”的经典并行频繁项集挖掘结构。

## 2 目录结构

```
shandong-bigdata-lab4/
├── data/gen_data.py              # 生成可复现的购物篮数据集（含种植的固定搭配）
├── sequential/
│   ├── apriori_seq.py            # 非并行实现（纯 Python，无第三方依赖）
│   └── run_seq.sh                # 一键运行并记录耗时
├── spark/
│   ├── apriori_spark.py          # 并行实现（PySpark）
│   └── run_spark.sh              # spark-submit 到 YARN，失败回退 local[*]
├── compare/compare_results.py    # 逐行比较两种实现的结果，输出 MATCH/MISMATCH
├── run_all.sh                    # 一键跑完整流程（数据→单机→并行→校验→汇总）
└── results/                      # 本次运行的输出与耗时记录（便于核对）
```

## 3 运行环境

Ubuntu 22.04 + JDK 11 + Hadoop 3.3.6（伪分布式 HDFS/YARN）+ Spark 3.5.9 + Python 3。

脚本头部默认 `JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64`、`HADOOP_HOME=/usr/local/hadoop`、`SPARK_HOME=/usr/local/spark`，安装位置不同请自行修改。
运行前先启动 Hadoop：`start-dfs.sh && start-yarn.sh`，用 `jps` 确认 NameNode / DataNode / ResourceManager / NodeManager 都在。

## 4 快速开始

```bash
chmod +x run_all.sh sequential/run_seq.sh spark/run_spark.sh
./run_all.sh 500000 0.01       # 交易条数 50 万，最小支持度 1%
```

脚本依次完成：生成数据 → 上传 HDFS `/lab4/input` → 非并行版 → 并行版 → 一致性校验 → 输出汇总表 `results/summary.txt`。

## 5 分步命令

```bash
# ① 生成数据集（固定随机种子，结果可复现）
python3 data/gen_data.py --trans 500000 --out data/transactions.txt

# ② 非并行版
cd sequential && ./run_seq.sh ../data/transactions.txt 0.01

# ③ 并行版（自动上传 HDFS 并取回结果）
cd spark && ./run_spark.sh 0.01

# ④ 一致性校验
python3 compare/compare_results.py results/result_seq.txt results/result_spark.txt
```

## 6 输出格式与结果

每行一个频繁项集，制表符分隔：

```
项集大小	项集(逗号分隔)	支持度计数	支持度
2	可乐,薯片	115808	0.231616
```

两侧按 (项集大小, 项集字典序) 统一排序，因此可以 `diff` 逐行比较。

数据集 50 万条、min_support=0.01（min_count=5000）时的结果规模：

| 项集大小 k | 1 | 2 | 3 | 4 | 5 | 6 | 合计 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 频繁项集数 | 60 | 686 | 777 | 496 | 154 | 16 | 2189 |

高支持度的项集正好对应数据集中种植的搭配，例如 `牛奶,面包`(0.3292)、`牙刷,牙膏`(0.2580)、`可乐,薯片`(0.2316)、`啤酒,尿布`(0.2248)。

本次运行耗时（伪分布式、2 个 Executor）：

| 实现 | 运行模式 | 耗时 |
| --- | --- | --- |
| 非并行（单机） | 纯 Python 单进程 | 14.43 s |
| 并行（Spark） | YARN client，2 executor | 32.24 s |

小数据量下并行版更慢，原因是 YARN 调度、Executor 启动、每层广播与 shuffle 的固定开销远大于 2189 个项集本身的计算量；伪分布式只有一个 NodeManager，可用并行度只有 2。详见实验报告结论部分。

## 7 结果一致性是怎么保证的

1. **候选集定义相同**：两个版本的 `gen_candidates()` 用同一套前缀连接 + Apriori 剪枝逻辑；
2. **阈值取整相同**：都采用 `min_count = ceil(min_support * N)`；
3. **数据相同**：生成器固定随机种子，两侧读同一份文件（单机读本地副本，并行版读 HDFS 上的同一次上传）；
4. **输出排序相同**：都按 (k, 项集字典序) 输出，可直接逐行 diff。

## 8 常见问题

- **yarn 模式报资源不足**：`run_spark.sh` 会自动回退 `local[*]`，结果一致，仅在报告里注明运行模式。
- **中文乱码**：脚本已设置 `PYTHONIOENCODING=utf-8`；数据集文件本身是 UTF-8。
- **HDFS 里残留旧结果**：`run_spark.sh` 每次提交前会 `hdfs dfs -rm -r -f /lab4/output`。
- **想跑不同规模做加速比**：`./run_all.sh 1000000 0.01`，汇总表会记录本次的耗时与加速比。

## 9 实验报告

报告（PDF）与本目录一并提交，截图见 `../report_images/`（不随代码入库）。
