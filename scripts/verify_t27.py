"""T27 验收：五个页面都能渲染且有内容，关键数字与 Postgres 一致。"""

import sys
from datetime import UTC, datetime, timedelta

from streamlit.testing.v1 import AppTest

from llmobs.dashboard import data

results = []


def check(name, ok, detail=""):
    results.append(ok)
    print(f"  {'PASS' if ok else 'FAIL'}  {name}{detail and '：' + detail}", flush=True)


def page(name):
    at = AppTest.from_string(f"from llmobs.dashboard import pages\npages.{name}()", default_timeout=60).run()
    charts = len(at.get("arrow_vega_lite_chart")) + len(at.get("vega_lite_chart"))
    errors = [e.value[:200] for e in at.exception]
    return at, charts, errors


want = {"cost": (5, 5), "tasks": (4, 4), "latency": (2, 2), "alerts": (4, 1), "evaluation": (4, 1)}
pages = {}
for name, (metrics, charts) in want.items():
    at, n, errors = page(name)
    pages[name] = at
    ok = not errors and len(at.metric) >= metrics and n >= charts
    check(
        f"{at.title[0].value if at.title else name} 页有内容",
        ok,
        errors[0] if errors else f"{len(at.metric)} 个指标，{n} 张图",
    )

end = datetime.now(UTC).date() - timedelta(days=1)
total = data.query(
    "SELECT SUM(cost_usd) AS c FROM ops.ads_cost_daily WHERE dt BETWEEN %s AND %s AND feature = ANY(%s)",
    (end - timedelta(days=29), end, list(data.FEATURES[:3])),
)["c"][0]
shown = pages["cost"].metric[0].value
check("成本页的总成本与 Postgres 一致", shown == data.money(total), shown)
at = pages["cost"]
at.multiselect[0].set_value(["customer_support"]).run()
one = data.query(
    "SELECT SUM(cost_usd) AS c FROM ops.ads_cost_daily WHERE dt BETWEEN %s AND %s "
    "AND feature = 'customer_support'",
    (end - timedelta(days=29), end),
)["c"][0]
check("按功能筛选后数字正确", not at.exception and at.metric[0].value == data.money(one), at.metric[0].value)
print(f"\n结果：{sum(results)} 项通过，{len(results) - sum(results)} 项失败")
sys.exit(0 if all(results) else 1)
