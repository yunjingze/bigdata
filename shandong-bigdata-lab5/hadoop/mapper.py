#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""MapReduce Mapper 端 —— 与 Hadoop Streaming、本地管道共用同一份代码。

用法:
    python3 mapper.py <job>  < access.log

job 取值与输出 key：
    traffic   key = "D\t2026-12-01" 或 "H\t20"，value = 访客 IP
              → Reducer 侧行数即 PV，去重 IP 数即 UV
    url       key = 页面路径，value = 1
    status    key = 状态码，value = 1
    os        key = 操作系统，value = 1
    browser   key = 浏览器，value = 1
    ip        key = 客户端 IP，value = 1
    session   key = "2026-12-01|10.12.1"（IP+日期 近似会话），value = 访问过的页面
              → 供推荐算法统计页面共现

设计要点：
  1. Mapper 只做逐行解析与"局部"输出，不关心全局排序与分组，天然可切分到多个节点；
  2. 除 traffic / session 外，其余 job 都在 Mapper 内用字典先做一次局部累加
     （即 Combiner 思想），把成千上万行压成几百行再交给 Shuffle，减少网络传输。
"""
import re
import sys
from collections import defaultdict

LINE_RE = re.compile(
    r'^(?P<ip>\S+) \S+ \S+ \[(?P<time>[^\]]+)\] '
    r'"(?P<method>\S+) (?P<path>\S+)[^"]*" '
    r'(?P<status>\d{3}) (?P<size>\S+) '
    r'"(?P<ref>[^"]*)" "(?P<ua>[^"]*)"'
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
    """01/Dec/2026:10:23:45 +0800 -> 2026-12-01"""
    return t[7:11] + "-" + MONTHS.get(t[3:6], "00") + "-" + t[0:2]


def detect(ua, rules, default="其他"):
    for kw, name in rules:
        if kw in ua:
            return name
    return default


def main():
    job = sys.argv[1] if len(sys.argv) > 1 else "traffic"
    out = sys.stdout
    buf = defaultdict(int)          # 局部聚合（Combiner 思想）
    sess = defaultdict(set)

    for line in sys.stdin:
        m = LINE_RE.match(line)
        if not m:
            continue
        d = m.groupdict()
        path = d["path"].split("?")[0]
        ua = d["ua"]

        if job == "traffic":
            out.write("D\t%s\t%s\n" % (norm_day(d["time"]), d["ip"]))
            out.write("H\t%s\t%s\n" % (d["time"][12:14], d["ip"]))
        elif job == "url":
            buf[path] += 1
        elif job == "status":
            buf[d["status"]] += 1
        elif job == "os":
            buf[detect(ua, OS_RULES)] += 1
        elif job == "browser":
            buf[detect(ua, BROWSER_RULES)] += 1
        elif job == "ip":
            buf[d["ip"]] += 1
        elif job == "session":
            sess[norm_day(d["time"]) + "|" + d["ip"]].add(path)

    for k, v in buf.items():
        out.write("%s\t%d\n" % (k, v))
    for k, pages in sess.items():
        out.write("%s\t%s\n" % (k, ",".join(sorted(pages))))


if __name__ == "__main__":
    main()
