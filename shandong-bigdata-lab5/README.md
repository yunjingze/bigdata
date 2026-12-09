# shandong-bigdata-lab5 · 网站日志分析系统

山东大学《大数据管理与分析》实验五。基于 **Hadoop MapReduce + Spark** 的网站访问日志分析系统，
覆盖 PV/UV、24 小时分布、页面排行、终端与状态码分布、异常 IP 排查，并用 **Item-based 协同过滤**
实现页面推荐；分析结果通过一个零依赖的静态仪表盘做图表化展示。

---

## 1 目录结构

```
shandong-bigdata-lab5/
├── data/
│   └── gen_log.py            # 生成可复现的 NCSA combined 格式访问日志
├── hadoop/
│   ├── mapper.py             # Streaming Mapper（7 种 job 共用）
│   ├── reducer.py            # Streaming Reducer
│   └── run_hadoop.sh         # 一键提交 7 个 MapReduce 作业
├── spark/
│   ├── log_analysis.py       # PySpark 版全量分析（含推荐）
│   └── run_spark.sh          # 提交到 YARN，失败自动回退 local[*]
├── local/
│   └── run_local.py          # 单机版（不依赖集群），用于对照与生成图表数据
├── tools/
│   ├── recommend.py          # 推荐算法（两条链路共用）
│   └── normalize_hadoop.py   # 把 MapReduce 输出规范化成统一 tsv
├── web/
│   ├── build_data.py         # 结果 → data.js
│   ├── data.js               # 自动生成
│   └── index.html            # 仪表盘（双击即开，无需服务器）
├── out/                      # 各链路的分析结果
├── build_web.sh
└── README.md
```

---

## 2 环境

Ubuntu 22.04.5 LTS ｜ OpenJDK 11 ｜ Hadoop 3.3.6（伪分布式）｜ Spark 3.5.9 ｜ Python 3.10

---

## 3 运行

```bash
# 1) 生成日志（50 万行，约 103 MB，随机种子固定 → 可复现）
python3 data/gen_log.py --lines 500000 --days 7 --out data/access.log

# 2a) 路线 A：Hadoop MapReduce
./hadoop/run_hadoop.sh data/access.log
python3 tools/normalize_hadoop.py --src out/hadoop --out out/hadoop_norm

# 2b) 路线 B：Spark
./spark/run_spark.sh

# 2c) 路线 C：单机（无集群也能出结果）
python3 local/run_local.py --input data/access.log --output out/local

# 3) 生成图表数据并查看
./build_web.sh out/spark        # 或 out/local / out/hadoop_norm
# 浏览器打开 web/index.html
```

---

## 4 数据集设计

日志为 NCSA combined 格式：

```
58.194.12.7 - - [01/Dec/2026:10:23:45 +0800] "GET /product/1042 HTTP/1.1" 200 5321 "-" "Mozilla/5.0 (...) Chrome/120.0.0.0 Safari/537.36"
```

生成器刻意种入了 5 条可验证的规律，使分析结果"有结论可讲"：

| 规律 | 种入方式 | 分析中的体现 |
| --- | --- | --- |
| 双峰访问 | 10–11 点、20–22 点权重最高，3–5 点最低 | 24 小时分布图出现两个峰 |
| 幂律热门 IP | 3 万常客按 1/(i+1)^0.85 衰减，占 62% 流量 | Top IP 访问量远高于其余 |
| 长尾访客 | 38% 流量每次随机生成 IP | UV 达到 19 万量级，与 PV 形成合理比值 |
| 错误码比例 | 200/304/301/404/403/500 = 8800/600/200/300/60/40 | 5xx 错误率约 0.39% |
| 终端结构 | 移动端 UA 与 OS 强相关 | OS/浏览器环形图可交叉验证 |

> `data/access.log` 约 103 MB，未入库（`.gitignore`），用 `gen_log.py` 一条命令即可复现。

---

## 5 计算设计

### 5.1 MapReduce：为什么 Mapper 里要先用字典累加

除 `traffic` / `session` 外，其余 job 在 Mapper 内先用 `dict` 做一次局部计数（Combiner 思想），
把上万行压成几百行再交给 Shuffle。以 `os` 为例，50 万行输入经 Mapper 后只剩 8 行，
Shuffle 的数据量下降了 4 个数量级。

`traffic` 作业用复合 key 一次算出 PV 和 UV：

```
Mapper 输出:  D\t2026-12-01\t<ip>      H\t20\t<ip>
Reducer:      同一 key 的行数 = PV，去重后的 value 个数 = UV
```

`session` 作业用 `日期|IP` 近似会话（无 Cookie 时的标准做法），输出该会话访问过的页面集合，
供推荐算法统计共现。

### 5.2 Spark：一次读盘，七次复用

```python
rec = sc.textFile(input).map(parse).filter(bool).cache()
```

解析后的七元组 RDD 被 cache，后面 7 个统计作业全部复用，避免重复读 HDFS、重复解析 50 万行。

### 5.3 推荐算法：Item-based CF

```
sim(a, b) = co(a, b) / sqrt(cnt(a) × cnt(b))
```

- `co(a,b)`：同时访问 a、b 的会话数（共现次数）
- `cnt(a)`：访问过 a 的会话数

分母做**流行度惩罚**。若只用共现次数，首页这种人人都访问的页面会和任何页面都"相似"，
推荐结果会全部退化成热门榜单；除以 `sqrt(cnt(a)·cnt(b))` 后，只有"小众但强相关"的组合才能拿到高分。

工程上还有三条约束：
1. 过滤长度 < 2 的会话（没有共现信息）与 > 30 的会话（多为爬虫）；
2. 每个页面只保留 Top 20 邻居，避免相似度矩阵膨胀；
3. 算法实现放在 `tools/recommend.py`，MapReduce 链路与 Spark/单机链路共用同一份代码，
   保证"换计算引擎不换算法"。

---

## 6 实测结果（50 万行日志，7 天）

| 指标 | 数值 |
| --- | --- |
| 总行数 / 解析成功 | 500,000 / 500,000 |
| PV | 500,000 |
| UV | 192,611 |
| 有效会话 | 13,029 |
| 5xx 错误率 | 0.39% |

- 日 PV 从 12-01 的 62,517 增长到 12-07 的 80,429，与生成器的逐日增长设定一致；
- 24 小时分布的两个峰分别落在 10–11 点与 20–22 点；
- 状态码 200 占 88.0%、304 占 6.0%、404 占 3.0%、301 占 2.0%、403 占 0.6%、500 占 0.4%；
- Top 页面为 `/`(42,989)、`/search`(25,865)、`/index.html`(25,573)；
- 推荐结果中 `/` 的 Top3 为 `/index.html`(cos=0.636)、`/search`(0.622)、`/login`(0.564)。

---

## 7 图表界面

`web/index.html` 是一个零依赖的单文件仪表盘（纯 SVG 手绘图表，不引入 ECharts/D3，离线可用）：

- 5 个 KPI 卡片：PV、UV、会话数、统计天数、5xx 错误率
- 每日 PV/UV 双轴趋势图、24 小时柱状图（高峰自动标黄）
- 操作系统 / 浏览器 / 状态码三张环形与条形图
- 热门页面、高频 IP 两张排行表（带比例条）
- 页面推荐面板：下拉选择当前页面，实时展示 Top10 相似页面与相似度
- 共现强度最高的页面组合表

结果通过 `build_data.py` 固化成 `data.js`，**双击 HTML 即可查看，不需要起 Flask 服务**——
答辩演示时不会因为端口占用或服务未启动而卡住。

---

## 8 与实验四的衔接

实验四证明了"并行不一定更快"（26 MB 数据、加速比 0.448）。本次把数据放大到 103 MB、
作业数从 6 层增加到 7 个独立作业，并行度的收益开始显现；同时因为 7 个作业互相独立、
没有 Apriori 那样的层间同步屏障，Spark 侧可以把它们放在同一个 cache 上连续执行，
这是本次在架构上相对实验四最主要的改进。
