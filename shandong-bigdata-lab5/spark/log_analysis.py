#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Spark 版网站日志分析（HDFS 读入 → 各维度统计 → 页面推荐）。

用法（在 spark/ 目录下）:
    spark-submit --master yarn --deploy-mode client log_analysis.py \
        --input /lab5/input/access.log --output out/spark --topn 10

设计要点（对应报告"实验原理"）：
  1. 只用一次 textFile + cache()，后面 7 个作业复用同一份 RDD，避免重复读 HDFS；
  2. 解析结果先 map 成 (ip, day, hour, path, status, os, browser) 七元组再 cache，
     后续每个统计都是对同一份"宽表"做不同的 groupByKey / reduceByKey；
  3. 页面推荐用 item-based CF：会话内页面共现 → 余弦相似度 → 取 TopN 邻居。
"""
import argparse
import json
import math
import os
import re
import sys

try:
    from pyspark import SparkConf, SparkContext
except ImportError:                      # 允许在没有装 PySpark 的机器上单独 import parse() 做单元测试
    SparkConf = SparkContext = None

LINE_RE = re.compile(
    r'^(\S+) \S+ \S+ \[([^\]]+)\] "(\S+) (\S+)[^"]*" (\d{3}) (\S+) "([^"]*)" "([^"]*)"'
)

OS_RULES = [
    ("Windows NT 10.0", "Windows 10/11"),
    ("Windows NT 6.1", "Windows 7"),
    ("iPhone", "iOS"),
    ("iPad", "iPadOS"),
    ("Android", "Android"),
    ("Mac OS X", "macOS"),
    ("Ubuntu", "Linux"),
    ("Linux", "Linux"),
]
BROWSER_RULES = [
    ("Edg/", "Edge"),
    ("OPR/", "Opera"),
    ("Chrome/", "Chrome"),
    ("Safari/", "Safari"),
    ("Firefox/", "Firefox"),
    ("curl/", "脚本/爬虫"),
    ("bot", "脚本/爬虫"),
]
MONTHS = {"Jan": "01", "Feb": "02", "Mar": "03", "Apr": "04", "May": "05", "Jun": "06",
          "Jul": "07", "Aug": "08", "Sep": "09", "Oct": "10", "Nov": "11", "Dec": "12"}


def norm_day(t):
    return t[7:11] + "-" + MONTHS.get(t[3:6], "00") + "-" + t[0:2]


def detect(ua, rules, default="其他"):
    for kw, name in rules:
        if kw in ua:
            return name
    return default


def parse(line):
    m = LINE_RE.match(line)
    if not m:
        return None
    ip, t, _method, path, status, _size, _ref, ua = m.groups()
    path = path.split("?")[0]
    return (ip, norm_day(t), t[12:14], path, status,
            detect(ua, OS_RULES), detect(ua, BROWSER_RULES))


def write_tsv(path, rows, header=None):
    # 结果体积很小（几十 KB），直接由 Driver 写本地文件系统；
    # 大数据量时应改成 saveAsTextFile 落到 HDFS 再 getmerge。
    with open(path, "w", encoding="utf-8") as f:
        if header:
            f.write("\t".join(header) + "\n")
        for r in rows:
            f.write("\t".join(str(x) for x in r) + "\n")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", required=True)
    ap.add_argument("--topn", type=int, default=10)
    ap.add_argument("--master", default="yarn")
    args = ap.parse_args()
    os.makedirs(args.output, exist_ok=True)

    conf = SparkConf().setAppName("lab5-log-analysis")
    if args.master.startswith("local"):
        conf = conf.setMaster(args.master)
    sc = SparkContext(conf=conf)
    sc.setLogLevel("WARN")

    # ---------- 1. 读入并解析（一次读盘，全流程复用） ----------
    raw = sc.textFile(args.input)
    total = raw.count()
    rec = raw.map(parse).filter(lambda x: x is not None).cache()
    good = rec.count()
    print("[info] total lines=%d, parsed=%d, bad=%d" % (total, good, total - good))

    # ---------- 2. 每日 PV / UV ----------
    # PV：直接按日期计数；UV：先 (日期, IP) 去重再按日期计数
    pv_by_day = (rec.map(lambda r: (r[1], 1))
                    .reduceByKey(lambda a, b: a + b)
                    .collectAsMap())
    uv_by_day = (rec.map(lambda r: (r[1], r[0]))
                    .distinct()
                    .map(lambda kv: (kv[0], 1))
                    .reduceByKey(lambda a, b: a + b)
                    .collectAsMap())
    daily = [(d, pv_by_day[d], uv_by_day.get(d, 0)) for d in sorted(pv_by_day)]
    write_tsv(args.output + "/daily.tsv", daily, ["date", "pv", "uv"])

    # ---------- 3. 24 小时分布 ----------
    hourly = (rec.map(lambda r: (r[2], 1))
                 .reduceByKey(lambda a, b: a + b)
                 .sortBy(lambda kv: kv[0])
                 .collect())
    write_tsv(args.output + "/hourly.tsv", hourly, ["hour", "pv"])

    # ---------- 4. 页面排行 ----------
    urls = (rec.map(lambda r: (r[3], 1))
               .reduceByKey(lambda a, b: a + b)
               .sortBy(lambda kv: -kv[1])
               .collect())
    write_tsv(args.output + "/urls.tsv", urls[:200], ["path", "pv"])

    # ---------- 5. 状态码 / 操作系统 / 浏览器 ----------
    for col, name in ((4, "status"), (5, "os"), (6, "browser")):
        rows = (rec.map(lambda r, c=col: (r[c], 1))
                   .reduceByKey(lambda a, b: a + b)
                   .sortBy(lambda kv: -kv[1])
                   .collect())
        write_tsv(args.output + "/%s.tsv" % name, rows, [name, "pv"])

    # ---------- 6. IP 排行（找异常爬虫） ----------
    ips = (rec.map(lambda r: (r[0], 1))
              .reduceByKey(lambda a, b: a + b)
              .sortBy(lambda kv: -kv[1])
              .collect())
    write_tsv(args.output + "/ips.tsv", ips[:200], ["ip", "pv"])

    # ---------- 7. 页面推荐：item-based CF ----------
    # 7.1 会话 = (日期, IP)，取每个会话访问过的页面集合
    sessions = (rec.map(lambda r: ((r[1], r[0]), {r[3]}))
                   .reduceByKey(lambda a, b: a | b)
                   .filter(lambda kv: 2 <= len(kv[1]) <= 30)   # 过滤单页与异常长会话
                   .map(lambda kv: sorted(kv[1]))
                   .cache())
    n_sess = sessions.count()

    # 7.2 单页出现次数
    single = (sessions.flatMap(lambda ps: [(p, 1) for p in ps])
                      .reduceByKey(lambda a, b: a + b)
                      .collectAsMap())

    # 7.3 共现对（同一会话内两两组合）
    pairs = (sessions.flatMap(lambda ps: [(ps[i], ps[j]) for i in range(len(ps))
                                          for j in range(i + 1, len(ps))])
                     .map(lambda kv: ((kv[0], kv[1]), 1))
                     .reduceByKey(lambda a, b: a + b)
                     .collect())

    # 7.4 余弦相似度 sim(a,b) = co(a,b) / sqrt(cnt(a)*cnt(b))
    sim = {}
    for (a, b), c in pairs:
        s = c / math.sqrt(single[a] * single[b])
        sim.setdefault(a, []).append((b, s, c))
        sim.setdefault(b, []).append((a, s, c))
    for k in sim:
        sim[k].sort(key=lambda x: -x[1])
        sim[k] = sim[k][:20]

    # 7.5 导出"推荐结果"（每页 TopN）
    recs = {}
    for p, lst in sim.items():
        recs[p] = [{"page": q, "score": round(s, 4), "co": c} for q, s, c in lst[:args.topn]]
    with open(args.output + "/recommend.json", "w", encoding="utf-8") as f:
        json.dump({"sessions": n_sess, "items": recs}, f, ensure_ascii=False, indent=1)

    # 7.6 导出最热的共现对（报告里用来解释推荐是否合理）
    top_pairs = sorted(pairs, key=lambda kv: -kv[1])[:30]
    write_tsv(args.output + "/pairs.tsv",
              [(a, b, c, round(c / math.sqrt(single[a] * single[b]), 4)) for (a, b), c in top_pairs],
              ["page_a", "page_b", "co_count", "cosine"])

    # ---------- 8. 汇总 ----------
    pv = sum(x[1] for x in daily)
    uv = rec.map(lambda r: r[0]).distinct().count()
    status_map = dict((rec.map(lambda r: (r[4], 1))
                          .reduceByKey(lambda a, b: a + b)
                          .collect()))
    err_cnt = sum(v for k, v in status_map.items() if k.startswith("5"))
    summary = {
        "total_lines": total,
        "parsed": good,
        "pv": pv,
        "uv": uv,
        "days": len(daily),
        "sessions": n_sess,
        "error_rate": round(err_cnt / float(pv), 4) if pv else 0,
        "status": status_map,
    }
    with open(args.output + "/summary.json", "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=1)
    print(json.dumps(summary, ensure_ascii=False, indent=1))

    sc.stop()


if __name__ == "__main__":
    main()