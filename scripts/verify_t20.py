"""T20 验收。用本地 HTTP 服务模拟 OpenAI 兼容接口，走真实 SDK、真实 Kafka 和 Flink。

1. 第一次调用连续两次 429 后成功，再嵌套调用工具：DWD 中应有完整的 span 树，attempt 为 1、2、3
2. 停掉 Kafka 再运行同样的业务：正常返回，且耗时与 Kafka 正常时相近
3. 恢复 Kafka：实时作业自动恢复，新事件能入湖
前提：实时作业运行中。
"""

import json
import logging
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from llmobs.instrumentation import producer
from llmobs.instrumentation.client import ObservedLLMClient
from llmobs.instrumentation.context import trace
from llmobs.instrumentation.tools import traced_retrieval, traced_tool

logging.disable(logging.CRITICAL)  # Kafka 停止期间 librdkafka 会持续打印连接失败
COMPOSE = ["docker", "compose", "--env-file", "infra/versions.env", "--env-file", ".env"]
results = []


def check(name, ok, detail=""):
    results.append(ok)
    print(f"  {'PASS' if ok else 'FAIL'}  {name}{detail and '：' + detail}", flush=True)


def sh(*cmd):
    p = subprocess.run(cmd, capture_output=True, text=True)
    if p.returncode != 0:
        sys.exit(f"{' '.join(cmd)} 失败：\n{p.stdout}\n{p.stderr[-2000:]}")
    return p.stdout


class FakeAPI(BaseHTTPRequestHandler):
    fail_next = 0

    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        if FakeAPI.fail_next > 0:
            FakeAPI.fail_next -= 1
            code, body = 429, {"error": {"message": "rate limited"}}
        else:
            msg = {"role": "assistant", "content": "answer"}
            code, body = 200, {
                "id": "x", "object": "chat.completion", "created": 1, "model": "deepseek-flash",
                "choices": [{"index": 0, "finish_reason": "stop", "message": msg}],
                "usage": {"prompt_tokens": 1000, "completion_tokens": 100, "total_tokens": 1100,
                          "prompt_cache_hit_tokens": 400},
            }  # fmt: skip
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *a):
        pass


server = ThreadingHTTPServer(("127.0.0.1", 0), FakeAPI)
threading.Thread(target=server.serve_forever, daemon=True).start()
client = ObservedLLMClient(
    "deepseek-flash", base_url=f"http://127.0.0.1:{server.server_port}/v1", api_key="test", backoff=0.1
)


@traced_retrieval
def search():
    return ["doc"]


@traced_tool
def run_sql():
    return search()


def business(user):
    FakeAPI.fail_next = 2
    t0 = time.perf_counter()
    with trace("verify_t20", "v1", user_id=user) as t:
        a = client.chat([{"role": "user", "content": "q"}]).choices[0].message.content
        b = run_sql()
        c = client.chat([{"role": "user", "content": "q2"}]).choices[0].message.content
    return t.trace_id, (a, b, c) == ("answer", ["doc"], "answer"), time.perf_counter() - t0


def dwd(trace_id, want):
    sh("./scripts/flink_drain.sh")
    sql = (
        "SELECT span_type, attempt, status, COALESCE(error_type, '-'), "
        "span_id, COALESCE(parent_span_id, '-'), cost_usd "
        f"FROM paimon.ops.dwd_llm_call WHERE trace_id = '{trace_id}' ORDER BY ts_start"
    )
    for _ in range(3):
        rows = [x.split("\t") for x in sh("./scripts/flink_query.sh", sql).splitlines()]
        if len(rows) >= want:
            break
    return rows


print("== 1. Kafka 正常")
tid, ok, normal = business("u1")
assert producer.flush(15) == 0
check("业务返回正确", ok, f"{normal:.2f} 秒")
rows = dwd(tid, 6)
for r in rows:
    print("   ", *r[:4], r[4][-6:], "←", r[5][-6:], r[6])
# 各步可能落在同一毫秒，ts_start 排序不稳定，因此按内容而不是按位置取 span
find = {(r[0], r[1], r[2]): r for r in rows}
first, second, third = (
    find.get(("llm", str(n), st)) for n, st in ((1, "failed"), (2, "failed"), (3, "success"))
)
tool, retrieval, last = (find.get((k, "1", "success")) for k in ("tool", "retrieval", "llm"))
complete = len(rows) == 6 and all((first, second, third, tool, retrieval, last))
check(
    "重试 2 次产生 3 个 span，attempt 递增",
    complete and first[3] == second[3] == "rate_limit" and third[3] == "-",
)
check(
    "parent 关系正确（工具 → 最近成功的 llm，检索 → 工具，其余 llm → 根）",
    complete
    and first[5] == "-"
    and second[5] == third[5] == last[5] == first[4]
    and tool[5] == third[4]
    and retrieval[5] == tool[4],
)
# deepseek-flash：(600 × 0.15 + 400 × 0.003 + 100 × 0.60) / 1e6
check("成本按真实用量计算", complete and third[6] == "0.00015120", third[6] if third else "")

print("== 2. 停掉 Kafka")
sh(*COMPOSE, "stop", "kafka")
try:
    _, ok, down = business("u2")
    check(
        "Kafka 停止时业务正常返回，没有明显变慢",
        ok and down < normal + 0.5,
        f"{down:.2f} 秒（正常时 {normal:.2f} 秒）",
    )
finally:
    sh(*COMPOSE, "up", "-d", "--wait", "kafka")

print("== 3. 恢复 Kafka")
producer.flush(40)
tid, ok, _ = business("u3")
check("恢复后业务正常、事件发送成功", ok and producer.flush(40) == 0)
deadline = time.time() + 120
while time.time() < deadline:
    if subprocess.run(["./scripts/flink_checkpoint.sh"], capture_output=True).returncode == 0:
        break
    time.sleep(3)
check("实时作业自动恢复，新事件入湖", len(dwd(tid, 6)) == 6)

print(f"\n结果：{sum(results)} 项通过，{len(results) - sum(results)} 项失败")
sys.exit(0 if all(results) else 1)
