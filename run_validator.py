"""验收一键入口：先跑全部一致性/取消/soak 测试，再跑性能门禁。

用法: python3 run_validator.py
退出码 0 表示功能与性能全部门禁通过。
"""

from __future__ import annotations

import os
import subprocess
import sys


ROOT = os.path.dirname(os.path.abspath(__file__))


def main() -> int:
    env = dict(os.environ, PYTHONPATH=os.path.join(ROOT, "tests")
               + os.pathsep + ROOT)

    print("=" * 64)
    print("阶段 1/2：功能一致性测试（15 个用例）")
    print("=" * 64)
    functional = subprocess.run(
        [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"],
        cwd=ROOT, env=env,
    )
    if functional.returncode != 0:
        print("功能测试失败，终止验收。")
        return functional.returncode

    print()
    print("=" * 64)
    print("阶段 2/2：性能门禁（停顿 50ms / 吞吐 10% / 固定预算）")
    print("=" * 64)
    performance = subprocess.run(
        [sys.executable, os.path.join("bench", "perf_benchmark.py")],
        cwd=ROOT, env=env,
    )
    return performance.returncode


if __name__ == "__main__":
    raise SystemExit(main())
