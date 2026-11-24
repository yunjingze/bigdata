# -*- coding: utf-8 -*-
"""
实验四 数据集生成器：购物篮事务数据集（可复现）

每一行是一条交易记录，商品之间用英文逗号分隔，例如：
    面包,牛奶,鸡蛋,薯片,可乐

生成方式：
  1) 每条交易先按平均长度随机抽取若干商品作为"背景购买行为"（噪声）；
  2) 再按给定概率整体注入若干"固定搭配"（种植的频繁项集），
     使数据集中存在明确的关联规则（如经典的"啤酒与尿布"），便于挖掘出有意义的结果。
随机种子固定，所以每次生成的数据完全相同——非并行版和并行版读的是同一份数据。

用法：
    python3 gen_data.py --trans 200000 --out transactions.txt
"""
import argparse
import random

# 60 种商品（超市常见品类）
ITEMS = [
    # 食品主食
    "面包", "牛奶", "鸡蛋", "大米", "面条", "食用油", "酱油", "食盐", "白糖", "饼干",
    # 饮料酒水
    "可乐", "矿泉水", "果汁", "咖啡", "茶叶", "啤酒", "酸奶", "豆奶", "功能饮料", "红酒",
    # 日用洗护
    "洗发水", "沐浴露", "牙膏", "牙刷", "洗衣液", "纸巾", "洗手液", "香皂", "毛巾", "垃圾袋",
    # 生鲜果蔬
    "苹果", "香蕉", "橙子", "西红柿", "土豆", "黄瓜", "白菜", "猪肉", "鸡翅", "鱼",
    # 休闲零食
    "薯片", "巧克力", "瓜子", "果冻", "牛肉干", "冰淇淋", "蛋糕", "火腿肠", "泡面", "口香糖",
    # 其他日用
    "电池", "数据线", "笔记本", "圆珠笔", "文件夹", "雨伞", "拖鞋", "尿布", "保鲜膜", "洗洁精",
]

# 种植的"固定搭配"：(商品组合, 该组合整体出现的概率)
# 概率均高于最小支持度阈值(默认 1%)，保证能被挖掘出来；
# 各搭配尽量不共用商品，避免候选集爆炸，使频繁项集的规模适中、结果便于解释。
PLANTED = [
    (("面包", "牛奶"), 0.26),
    (("尿布", "啤酒"), 0.22),          # 经典的"啤酒与尿布"
    (("牙膏", "牙刷"), 0.20),
    (("薯片", "可乐"), 0.18),
    (("泡面", "火腿肠"), 0.16),
    (("洗发水", "沐浴露"), 0.14),
    (("苹果", "香蕉"), 0.12),
    (("大米", "食用油"), 0.10),
    # 若干三元搭配，使频繁项集中出现 3 项集
    (("面包", "牛奶", "鸡蛋"), 0.09),
    (("牙膏", "牙刷", "洗手液"), 0.07),
    (("薯片", "可乐", "啤酒"), 0.06),
    (("橙子", "酸奶", "毛巾"), 0.05),
]


def main():
    ap = argparse.ArgumentParser(description="生成购物篮事务数据集")
    ap.add_argument("--trans", type=int, default=200000, help="交易条数（默认 20 万）")
    ap.add_argument("--items", type=int, default=60, help="使用的商品种类数（默认 60）")
    ap.add_argument("--avg-len", type=float, default=4.0, help="单条交易的背景商品平均个数")
    ap.add_argument("--seed", type=int, default=20241209, help="随机种子")
    ap.add_argument("--out", default="transactions.txt", help="输出文件")
    args = ap.parse_args()

    rnd = random.Random(args.seed)
    pool = ITEMS[:args.items]

    with open(args.out, "w", encoding="utf-8") as f:
        for _ in range(args.trans):
            # 1) 背景购买行为：件数近似正态分布，最少 1 件
            cnt = max(1, min(len(pool), int(rnd.gauss(args.avg_len, 1.5))))
            basket = set(rnd.sample(pool, cnt))
            # 2) 按概率注入固定搭配
            for combo, prob in PLANTED:
                if rnd.random() < prob:
                    basket.update(combo)
            # 3) 同一交易内商品不重复，按字典序排列，保证输出稳定
            f.write(",".join(sorted(basket)) + "\n")

    print("已生成数据集: %s" % args.out)
    print("  交易条数: %d" % args.trans)
    print("  商品种类: %d" % args.items)
    print("  背景平均每单商品数: %.2f" % args.avg_len)


if __name__ == "__main__":
    main()
