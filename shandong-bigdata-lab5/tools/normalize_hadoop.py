#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""把 Hadoop Streaming 的原始输出规范化成与 Spark 版一致的 out/*.tsv。

Hadoop 输出格式（key 与 value 用 TAB 分隔，Reducer 已排好序）:
    traffic.tsv : "D\t2026-12-01\tPV\tUV" / "H\t20\tPV\tUV"
    url.tsv     : "/index.html\t25573"
    status.tsv  : "200\t440147"
    os.tsv / browser.tsv / ip.tsv : 同上
    session.tsv : "2026-12-01|10.12.10\t/a,/b,/c"

用法:
    python3 tools/normalize_hadoop.py --src out/hadoop --out out/hadoop_norm
"""
import argparse
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from recommend import build_recommendations, dump          # noqa: E402


def read_kv(path):
    rows = []
    if not os.path.exists(path):
        return rows
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.rstrip("\n")
            if line:
                rows.append(line.split("\t"))
    return rows


def write_tsv(path, rows, header):
    with open(path, "w", encoding="utf-8") as f:
        f.write("\t".join(header) + "\n")
        for r in rows:
            f.write("\t".join(str(x) for x in r) + "\n")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--src", default="out/hadoop")
    ap.add_argument("--out", default="out/hadoop_norm")
    ap.add_argument("--topn", type=int, default=10)
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)

    daily, hourly = [], []
    for parts in read_kv(os.path.join(args.src, "traffic.tsv")):
        # parts = ["D", "2026-12-01", pv, uv]
        if len(parts) != 4:
            continue
        kind, key, pv, uv = parts
        if kind == "D":
            daily.append((key, int(pv), int(uv)))
        else:
            hourly.append((key, int(pv)))
    daily.sort(key=lambda x: x[0])
    hourly.sort(key=lambda x: x[0])
    write_tsv(os.path.join(args.out, "daily.tsv"), daily, ["date", "pv", "uv"])
    write_tsv(os.path.join(args.out, "hourly.tsv"), hourly, ["hour", "pv"])

    for name in ("urls", "status", "os", "browser", "ips"):
        src_name = {"urls": "url", "ips": "ip"}.get(name, name)
        rows = [(p[0], int(p[1])) for p in read_kv(os.path.join(args.src, src_name + ".tsv"))
                if len(p) == 2]
        if name == "ips":
            uv_total = len(rows)          # 截断成 Top200 之前先数出全局 UV
        rows.sort(key=lambda x: -x[1])
        head = {"urls": "path", "status": "status", "os": "os",
                "browser": "browser", "ips": "ip"}[name]
        write_tsv(os.path.join(args.out, name + ".tsv"), rows[:200], [head, "pv"])

    sessions = []
    for parts in read_kv(os.path.join(args.src, "session.tsv")):
        if len(parts) == 2 and parts[1]:
            sessions.append(parts[1].split(","))
    recs, pairs, n_sess = build_recommendations(sessions, topn=args.topn)
    dump(os.path.join(args.out, "recommend.json"), os.path.join(args.out, "pairs.tsv"),
         recs, pairs, n_sess, topn=args.topn, write_tsv=write_tsv)

    status = dict((r[0], int(r[1])) for r in read_kv(os.path.join(args.src, "status.tsv")))
    total = sum(r[1] for r in daily)
    err = sum(int(v) for k, v in status.items() if k.startswith("5"))
    summary = {
        "total_lines": total,
        "parsed": total,
        "pv": total,
        "uv": uv_total,
        "days": len(daily),
        "sessions": n_sess,
        "error_rate": round(err / float(total), 4) if total else 0,
        "status": status,
    }
    with open(os.path.join(args.out, "summary.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=1)
    print(json.dumps(summary, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()