#!/usr/bin/env bash
# 把分析结果打包进 web/data.js，然后直接双击 web/index.html 即可看图。
# 用法: ./build_web.sh [out/local|out/spark]
set -e
SRC=${1:-out/local}
HERE=$(cd "$(dirname "$0")" && pwd)
cd "${HERE}/.."
python3 web/build_data.py --src "${SRC}" --out web/data.js
echo "打开 web/index.html 查看图表（无需起服务器）"
