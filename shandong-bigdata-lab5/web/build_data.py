#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""把分析输出（out/local 或 out/spark）打包成前端可直接读的 web/data.js。

为什么不用 Flask + 接口：交作业时演示最怕"服务没起来/端口被占"。
这里把结果固化成一份 JS 字面量，index.html 双击就能打开，离线也能跑。

用法:
    python3 web/build_data.py --src out/local --out web/data.js
    python3 web/build_data.py --src out/spark --out web/data.js
"""
import argparse
import json
import os


def read_tsv(path, cast=None):
    rows = []
    if not os.path.exists(path):
        return rows
    with open(path, "r", encoding="utf-8") as f:
        header = f.readline().rstrip("\n").split("\t")
        for line in f:
            line = line.rstrip("\n")
            if not line:
                continue
            parts = line.split("\t")
            row = dict(zip(header, parts))
            if cast:
                row = cast(row)
            rows.append(row)
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--src", default="out/local")
    ap.add_argument("--out", default="web/data.js")
    ap.add_argument("--topn", type=int, default=10)
    args = ap.parse_args()

    src = args.src
    daily = read_tsv(os.path.join(src, "daily.tsv"),
                     lambda r: {"date": r["date"], "pv": int(r["pv"]), "uv": int(r["uv"])})
    hourly = read_tsv(os.path.join(src, "hourly.tsv"),
                      lambda r: {"hour": int(r["hour"]), "pv": int(r["pv"])})
    urls = read_tsv(os.path.join(src, "urls.tsv"),
                    lambda r: {"path": r["path"], "pv": int(r["pv"])})
    status = read_tsv(os.path.join(src, "status.tsv"),
                      lambda r: {"status": r["status"], "pv": int(r["pv"])})
    osrows = read_tsv(os.path.join(src, "os.tsv"),
                      lambda r: {"os": r["os"], "pv": int(r["pv"])})
    browser = read_tsv(os.path.join(src, "browser.tsv"),
                       lambda r: {"browser": r["browser"], "pv": int(r["pv"])})
    ips = read_tsv(os.path.join(src, "ips.tsv"),
                   lambda r: {"ip": r["ip"], "pv": int(r["pv"])})
    pairs = read_tsv(os.path.join(src, "pairs.tsv"),
                     lambda r: {"a": r["page_a"], "b": r["page_b"],
                                "co": int(r["co_count"]), "cos": float(r["cosine"])})

    summary = {}
    sp = os.path.join(src, "summary.json")
    if os.path.exists(sp):
        with open(sp, "r", encoding="utf-8") as f:
            summary = json.load(f)

    rec = {"sessions": 0, "items": {}}
    rp = os.path.join(src, "recommend.json")
    if os.path.exists(rp):
        with open(rp, "r", encoding="utf-8") as f:
            rec = json.load(f)

    # 只保留 TopN 热门页面做"推荐查询"下拉框，避免把上千个商品页全塞进页面
    hot_pages = [u["path"] for u in urls[:60]]
    items = {k: v[:args.topn] for k, v in rec.get("items", {}).items() if k in hot_pages}

    payload = {
        "meta": {
            "source": os.path.basename(os.path.normpath(src)),
            "generated": __import__("time").strftime("%Y-%m-%d %H:%M:%S"),
        },
        "summary": summary,
        "daily": daily,
        "hourly": hourly,
        "urls": urls[:30],
        "status": status,
        "os": osrows,
        "browser": browser,
        "ips": ips[:20],
        "pairs": pairs[:20],
        "recommend": {"sessions": rec.get("sessions", 0), "items": items},
    }

    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as f:
        f.write("// 由 build_data.py 自动生成，请勿手工修改\n")
        f.write("window.LAB5_DATA = ")
        json.dump(payload, f, ensure_ascii=False, indent=1)
        f.write(";\n")
    print("wrote %s: %d daily, %d hourly, %d urls, %d recommend pages"
          % (args.out, len(daily), len(hourly), len(urls), len(items)))


if __name__ == "__main__":
    main()
