#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""页面推荐：item-based 协同过滤（余弦相似度）。

被两条链路共用：
  - local/run_local.py 在内存里直接调 build_recommendations()；
  - tools/normalize_hadoop.py 读取 MapReduce session 作业的输出后调用同一函数。
共用同一份实现，保证"换计算引擎不换算法"。

相似度定义（余弦）:
    sim(a, b) = co(a, b) / sqrt(cnt(a) * cnt(b))
其中 co(a,b) 为同时包含 a、b 的会话数，cnt(a) 为包含 a 的会话数。
分子是共现次数，分母做流行度惩罚 —— 否则"首页"这种人人都访问的页面
会和任何页面都"相似"，推荐结果全部退化成热门榜单。
"""
import json
import math
from collections import Counter, defaultdict


def build_recommendations(session_pages, topn=10, min_len=2, max_len=30, neighbor=20):
    """session_pages: 可迭代的页面列表，每个元素是一个会话访问过的页面集合/列表。

    返回 (recommend_dict, pairs, n_sessions)。
    """
    sess = []
    for pages in session_pages:
        s = set(pages)
        if min_len <= len(s) <= max_len:      # 过滤单页会话与异常长会话（爬虫）
            sess.append(sorted(s))

    single = Counter()
    co = Counter()
    for pages in sess:
        single.update(pages)
        for i in range(len(pages)):
            for j in range(i + 1, len(pages)):
                co[(pages[i], pages[j])] += 1

    sim = defaultdict(list)
    for (a, b), c in co.items():
        s = c / math.sqrt(single[a] * single[b])
        sim[a].append((b, s, c))
        sim[b].append((a, s, c))

    recs = {}
    for p, lst in sim.items():
        lst.sort(key=lambda x: -x[1])
        recs[p] = [{"page": q, "score": round(s, 4), "co": c}
                   for q, s, c in lst[:max(topn, neighbor)]]

    top_pairs = sorted(co.items(), key=lambda kv: -kv[1])[:30]
    pairs = [(a, b, c, round(c / math.sqrt(single[a] * single[b]), 4))
             for (a, b), c in top_pairs]
    return recs, pairs, len(sess)


def dump(recommend_path, pairs_path, recs, pairs, n_sess, topn=10, write_tsv=None):
    with open(recommend_path, "w", encoding="utf-8") as f:
        json.dump({"sessions": n_sess,
                   "items": {k: v[:topn] for k, v in recs.items()}},
                  f, ensure_ascii=False, indent=1)
    if write_tsv:
        write_tsv(pairs_path, pairs, ["page_a", "page_b", "co_count", "cosine"])
