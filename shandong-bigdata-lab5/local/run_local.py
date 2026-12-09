#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""本地单机版（不依赖 Hadoop / Spark）—— 用来在写报告前快速验证逻辑、生成图表数据。

它和 spark/log_analysis.py 复用同一个 parse()，输出文件格式完全一致，
因此 web/build_data.py 对两者产出的结果一视同仁。

用法:
    python3 local/run_local.py --input data/access.log --output out/local
"""
import argparse
import importlib.util
import json
import os
import sys
from collections import Counter, defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(ROOT, "tools"))
from recommend import build_recommendations, dump          # noqa: E402


def load_parse():
    """从 spark/log_analysis.py 里借用 parse()，保证两条链路解析规则一致。"""
    path = os.path.join(ROOT, "spark", "log_analysis.py")
    spec = importlib.util.spec_from_file_location("log_analysis", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.parse


def write_tsv(path, rows, header):
    with open(path, "w", encoding="utf-8") as f:
        f.write("\t".join(header) + "\n")
        for r in rows:
            f.write("\t".join(str(x) for x in r) + "\n")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", required=True)
    ap.add_argument("--topn", type=int, default=10)
    args = ap.parse_args()
    parse = load_parse()

    os.makedirs(args.output, exist_ok=True)

    total = 0
    good = 0
    pv_day = Counter()
    uv_day = defaultdict(set)
    pv_hour = Counter()
    pv_url = Counter()
    pv_status = Counter()
    pv_os = Counter()
    pv_browser = Counter()
    pv_ip = Counter()
    sessions = defaultdict(set)

    with open(args.input, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            total += 1
            r = parse(line)
            if r is None:
                continue
            good += 1
            ip, day, hour, path, status, osname, browser = r
            pv_day[day] += 1
            uv_day[day].add(ip)
            pv_hour[hour] += 1
            pv_url[path] += 1
            pv_status[status] += 1
            pv_os[osname] += 1
            pv_browser[browser] += 1
            pv_ip[ip] += 1
            sessions[(day, ip)].add(path)

    daily = [(d, pv_day[d], len(uv_day[d])) for d in sorted(pv_day)]
    write_tsv(args.output + "/daily.tsv", daily, ["date", "pv", "uv"])
    write_tsv(args.output + "/hourly.tsv",
              sorted(pv_hour.items(), key=lambda kv: kv[0]), ["hour", "pv"])
    write_tsv(args.output + "/urls.tsv",
              pv_url.most_common(200), ["path", "pv"])
    write_tsv(args.output + "/status.tsv", pv_status.most_common(), ["status", "pv"])
    write_tsv(args.output + "/os.tsv", pv_os.most_common(), ["os", "pv"])
    write_tsv(args.output + "/browser.tsv", pv_browser.most_common(), ["browser", "pv"])
    write_tsv(args.output + "/ips.tsv", pv_ip.most_common(200), ["ip", "pv"])

    # ---- 页面推荐：item-based CF（算法实现在 tools/recommend.py，与 Hadoop 链路共用）----
    recs, pairs, n_sess = build_recommendations(
        [v for v in sessions.values()], topn=args.topn)
    dump(os.path.join(args.output, "recommend.json"), os.path.join(args.output, "pairs.tsv"),
         recs, pairs, n_sess, topn=args.topn, write_tsv=write_tsv)

    status_map = dict(pv_status)
    err_cnt = sum(v for k, v in status_map.items() if k.startswith("5"))
    summary = {
        "total_lines": total,
        "parsed": good,
        "pv": sum(pv_day.values()),
        "uv": len(pv_ip),
        "days": len(daily),
        "sessions": n_sess,
        "error_rate": round(err_cnt / float(sum(pv_day.values())), 4),
        "status": status_map,
    }
    with open(args.output + "/summary.json", "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=1)
    print(json.dumps(summary, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()