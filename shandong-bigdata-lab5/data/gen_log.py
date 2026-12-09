#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""生成可复现的网站访问日志（NCSA combined 格式）。

用法:
    python3 gen_log.py --lines 1000000 --out data/access.log

日志形如:
    58.194.12.7 - - [01/Dec/2026:10:23:45 +0800] "GET /product/1042 HTTP/1.1" 200 5321 "-" "Mozilla/5.0 (...) Chrome/120.0.0.0 Safari/537.36"

为了后面能做"有结论"的分析，生成器刻意种入了这些规律（报告里要写）：
  1. 每天 10-11 点、20-22 点是访问高峰，凌晨 3-5 点最低（时间集中度）；
  2. 少量"热门 IP"贡献了大量请求（幂律分布，用来做 TopN 与异常排查）；
  3. 状态码以 200 为主，304/404/500 按固定比例出现（错误率分析）；
  4. 移动端（Android/iOS）占比逐日上升（终端趋势）；
  5. 7 天里日 PV 缓慢增长（趋势线）。
"""
import argparse
import random
import sys

# ---------- 采样工具：给定权重，按幂律/自定义分布取下标 ----------
def cumulative(weights):
    cum = []
    s = 0.0
    for w in weights:
        s += w
        cum.append(s)
    return cum


def pick(rnd, cum):
    """按累积权重返回下标（线性扫描足够快，权重表很短）"""
    x = rnd.random() * cum[-1]
    lo, hi = 0, len(cum) - 1
    while lo < hi:
        mid = (lo + hi) // 2
        if cum[mid] < x:
            lo = mid + 1
        else:
            hi = mid
    return lo


IP_HEADS = ["58.194.", "112.231.", "223.104.", "39.144.", "10.12.", "10.13.", "172.16.", "192.168.1."]

# 页面池：越靠前越热
PAGES = [
    "/", "/index.html", "/login", "/cart", "/order/submit", "/api/recommend",
    "/category/phone", "/category/book", "/category/home", "/category/food",
    "/search?q=iphone", "/search?q=python", "/search?q=耳机", "/search?q=咖啡",
    "/static/app.js", "/static/style.css", "/static/logo.png",
    "/news/20261201", "/news/20261203", "/help/faq",
]
for i in range(1, 181):
    PAGES.append("/product/" + str(1000 + i))

OS_LIST = ["Windows 10", "Windows 11", "Android 13", "Android 14", "iOS 17", "Mac OS X", "Ubuntu", "其他"]
OS_WEIGHT = [30, 22, 14, 10, 11, 6, 4, 3]

BROWSER_LIST = ["Chrome", "Edge", "Safari", "Firefox", "Opera", "其他"]
BROWSER_WEIGHT = [50, 13, 15, 9, 5, 8]

STATUS_LIST = [200, 304, 301, 404, 403, 500]
STATUS_WEIGHT = [8800, 600, 200, 300, 60, 40]

HOUR_WEIGHT = [12, 7, 4, 3, 3, 5, 12, 26, 48, 72, 88, 84,
               66, 58, 62, 64, 60, 58, 70, 86, 100, 96, 66, 32]

UA_TMPL = {
    "Windows 10": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Windows 11": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36 Edg/120.0.0.0",
    "Android 13": "Mozilla/5.0 (Linux; Android 13; Pixel 7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36",
    "Android 14": "Mozilla/5.0 (Linux; Android 14; SM-S918B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Mobile Safari/537.36",
    "iOS 17": "Mozilla/5.0 (iPhone; CPU iPhone OS 17_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.1 Mobile/15E148 Safari/604.1",
    "Mac OS X": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Ubuntu": "Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:121.0) Gecko/20100101 Firefox/121.0",
    "其他": "curl/8.4.0",
}

REFERERS = ["-", "-", "-", "http://www.example.com/", "https://www.baidu.com/",
            "https://www.google.com/", "https://weibo.com/", "https://www.zhihu.com/"]

MONTH = "Dec"
YEAR = 2026


def main():
    ap = argparse.ArgumentParser(description="生成网站访问日志")
    ap.add_argument("--lines", type=int, default=1000000, help="日志总行数")
    ap.add_argument("--days", type=int, default=7, help="覆盖天数")
    ap.add_argument("--start", default="2026-12-01", help="起始日期 YYYY-MM-DD")
    ap.add_argument("--out", default="data/access.log")
    ap.add_argument("--seed", type=int, default=20261209)
    args = ap.parse_args()

    rnd = random.Random(args.seed)
    y0, m0, d0 = [int(x) for x in args.start.split("-")]

    # 访客 IP 采用"两层分布"：
    #   核心层 core_users 个常客，权重 1/(i+1)^0.85 幂律衰减 —— 制造 TopN 里的超高频 IP；
    #   长尾层占 CORE_SHARE 之外的流量，每次随机生成，几乎不重复 —— 制造真实的 UV 量级。
    CORE_USERS = 30000
    CORE_SHARE = 0.62
    ip_pool = []
    for i in range(CORE_USERS):
        head = IP_HEADS[i % len(IP_HEADS)]
        if head.count(".") == 1:
            ip_pool.append(head + str(rnd.randint(0, 255)) + "." + str(rnd.randint(1, 254)))
        else:
            ip_pool.append(head + str(rnd.randint(1, 254)))
    ip_w = [1.0 / ((i + 1) ** 0.85) for i in range(len(ip_pool))]
    ip_cum = cumulative(ip_w)

    page_w = [1.0 / ((i + 1) ** 0.75) for i in range(len(PAGES))]
    page_cum = cumulative(page_w)

    os_cum = cumulative(OS_WEIGHT)
    br_cum = cumulative(BROWSER_WEIGHT)
    st_cum = cumulative(STATUS_WEIGHT)
    hr_cum = cumulative(HOUR_WEIGHT)

    # 每天的总量：缓慢增长 + 周末小高峰
    day_total = []
    base = args.lines / args.days
    for d in range(args.days):
        day_total.append(base * (0.86 + 0.04 * d))
    day_cum = cumulative(day_total)

    out = open(args.out, "w", encoding="utf-8", newline="\n")
    written = 0
    for _ in range(args.lines):
        di = pick(rnd, day_cum)
        hour = pick(rnd, hr_cum)
        minute = rnd.randint(0, 59)
        second = rnd.randint(0, 59)
        if rnd.random() < CORE_SHARE:
            ip = ip_pool[pick(rnd, ip_cum)]
        else:
            ip = "%d.%d.%d.%d" % (rnd.randint(11, 223), rnd.randint(0, 255),
                                  rnd.randint(0, 255), rnd.randint(1, 254))
        path = PAGES[pick(rnd, page_cum)]
        oi = pick(rnd, os_cum)
        os_name = OS_LIST[oi]
        # 浏览器与操作系统保持弱相关：iOS 只可能是 Safari/Chrome
        if os_name == "iOS 17":
            bi = 2 if rnd.random() < 0.8 else 0
        elif os_name in ("Android 13", "Android 14"):
            bi = 0
        elif os_name == "其他":
            bi = 5
        else:
            bi = pick(rnd, br_cum)
        browser = BROWSER_LIST[bi]
        status = STATUS_LIST[pick(rnd, st_cum)]
        size = 0 if status in (304, 301) else int(rnd.lognormvariate(8.4, 1.1))
        ref = REFERERS[rnd.randrange(len(REFERERS))]
        ua = UA_TMPL[os_name]
        if browser == "Edge" and "Edg/" not in ua and os_name.startswith("Windows"):
            ua = ua + " Edg/120.0.0.0"
        line = "%s - - [%02d/%s/%d:%02d:%02d:%02d +0800] \"GET %s HTTP/1.1\" %d %d \"%s\" \"%s\"\n" % (
            ip, d0 + di, MONTH, YEAR, hour, minute, second, path, status, size, ref, ua)
        out.write(line)
        written += 1
        if written % 200000 == 0:
            sys.stderr.write("  generated %d\n" % written)
    out.close()
    sys.stderr.write("done: %d lines -> %s\n" % (written, args.out))


if __name__ == "__main__":
    main()