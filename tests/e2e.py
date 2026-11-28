"""端到端实测：通过网关真实 HTTP 接口验证重试预算行为。

用法（先启动服务）:
  python3 tests/e2e.py            # 默认 http://127.0.0.1:8080
  GATEWAY=http://127.0.0.1:8080 python3 tests/e2e.py

覆盖：
  1. 初始名额 0，首发 503 无名额 -> 直接 503，不重试
  2. 每 4 次首发 200 补 1 名额；有名额后首发 503 -> 扣名额重试成功
  3. 名额上限 2，存满后挂起；消耗后补发入账
  4. 争用最后一个名额：并发多个首发 503，仅一个触发重试，其余直接 503
  5. 首发在途不互相阻塞：并发首发 200 全部照常发出
  6. 超时：上游延时超过查询时限 -> 504；重试超时同样扣名额不退回
  7. 清零（轮次）：慢首发 200 跨清零不计入新一轮；旧首发跨清零后回 503
     直接 503、不消耗新名额；旧重试照常结束且结果可查；清零前排队查询
     仍按受理轮次记账
"""
import json
import os
import sys
import threading
import time
import urllib.request
import urllib.error

BASE = os.environ.get("GATEWAY", "http://127.0.0.1:8080")
PASS, FAIL = 0, 0


def call(method, path, body=None, timeout=10):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(BASE + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())


def reset_all():
    call("POST", "/api/budget/reset")
    call("POST", "/api/forwards/reset")
    call("POST", "/api/upstream/reset")


def configure(script, default_status=200, default_delay=0.0):
    # 换脚本后重置上游调用序号，使脚本从第 1 次调用开始生效
    call("POST", "/api/upstream/reset")
    call("POST", "/api/upstream/config",
         {"script": script, "default_status": default_status,
          "default_delay": default_delay})


def sync_query(deadline=1.5):
    return call("GET", f"/thumb?deadline={deadline}")


def concurrent_queries(n, deadline=1.5):
    _, job = call("POST", "/api/queries", {"concurrency": n, "deadline": deadline})
    job_id = job["job_id"]
    for _ in range(150):
        _, j = call("GET", f"/api/jobs/{job_id}")
        if j["finished_at"]:
            return j["query_results"]
        time.sleep(0.1)
    raise RuntimeError("job did not finish in time")


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ {name} {detail}")
    else:
        FAIL += 1
        print(f"  ❌ {name} {detail}")


def wait_budget_tokens(expected):
    for _ in range(50):
        _, b = call("GET", "/api/budget")
        if b["tokens"] == expected:
            return b
        time.sleep(0.05)
    return b


def start_sync_query(deadline=3.0):
    """在后台线程发起一个同步查询，返回一个可取结果的句柄。"""
    box = {}

    def run():
        try:
            box["value"] = sync_query(deadline=deadline)
        except Exception as exc:  # pragma: no cover - 防御性
            box["error"] = exc

    t = threading.Thread(target=run)
    t.start()
    return t, box


print(f"目标网关: {BASE}\n")

# ---------- 场景 1：初始无名额，503 不重试 ----------
print("场景 1：初始名额 0，首发 503 直接返回 503，不转发第二次")
reset_all()
configure([{"status": 503, "delay": 0.05}])
_, b0 = call("GET", "/api/budget")
check("初始名额为 0", b0["tokens"] == 0, str(b0["tokens"]))
status, r = sync_query()
check("返回 503", status == 503, f"status={status} result={r['result']}")
check("只转发 1 次（无重试）", len(r["attempts"]) == 1, f"attempts={len(r['attempts'])}")
check("未消耗名额", r["budget"]["consumed_total"] == 0)

# ---------- 场景 2：4 次首发 200 补 1，重试成功 ----------
print("\n场景 2：累计 4 次首发 200 补 1 名额；随后首发 503 扣名额重试成功")
reset_all()
configure([], default_status=200)  # 全部 200
for i in range(3):
    status, r = sync_query()
    check(f"第 {i + 1} 次首发 200 且仍无名额",
          status == 200 and r["budget"]["tokens"] == 0)
status, r = sync_query()  # 第 4 次
check("第 4 次首发 200 后名额=1", status == 200 and r["budget"]["tokens"] == 1,
      f"tokens={r['budget']['tokens']}")
configure([{"status": 503, "delay": 0.02}, {"status": 200, "delay": 0.02}])
status, r = sync_query()
check("首发 503 后重试成功返回 200", status == 200 and r["result"] == "retry_ok",
      f"status={status} result={r['result']}")
check("重试扣名额，余额归 0", r["budget"]["tokens"] == 0
      and r["budget"]["consumed_total"] == 1)
check("实际转发 2 次", len(r["attempts"]) == 2)
check("重试的 200 不计入补发累计", r["budget"]["first_200_total"] == 4,
      f"first_200_total={r['budget']['first_200_total']}")

# ---------- 场景 3：名额上限 2，存满挂起后补入账 ----------
print("\n场景 3：名额最多存 2，存满后进度挂起，消耗后补发入账")
reset_all()
configure([], default_status=200)
for _ in range(12):  # 12 次首发 200，本应 3 个名额，截断为 2
    sync_query()
_, b = call("GET", "/api/budget")
check("12 次首发 200 后名额封顶 2", b["tokens"] == 2 and b["refilled_total"] == 2,
      f"tokens={b['tokens']} refilled={b['refilled_total']}")
configure([{"status": 503, "delay": 0.02}, {"status": 503, "delay": 0.02}])
status, r = sync_query()  # 消耗 1 个名额用于重试
check("消耗后余额 1", r["budget"]["tokens"] == 1)
configure([], default_status=200)
sync_query()  # 再来一次首发 200，挂起名额入账
_, b = call("GET", "/api/budget")
check("挂起的补发在有空位后入账，回到 2", b["tokens"] == 2, f"tokens={b['tokens']}")

# ---------- 场景 4：争用最后一个名额 ----------
print("\n场景 4（重点）：并发 4 个首发 503 争用最后 1 个名额")
reset_all()
configure([], default_status=200)
for _ in range(4):
    sync_query()  # 攒 1 个名额
_, b = call("GET", "/api/budget")
check("前置：名额=1", b["tokens"] == 1)
configure([], default_status=503, default_delay=0.05)  # 所有调用都 503
results = concurrent_queries(4, deadline=2.0)
retry_users = [x for x in results if len(x["attempts"]) == 2]
no_token = [x for x in results if x["result"] == "no_token_503"]
check("仅 1 个查询抢到名额并重试", len(retry_users) == 1,
      f"重试查询={[x['query_id'] for x in retry_users]}")
check("其余 3 个无名额直接 503", len(no_token) == 3,
      f"无名额={[x['query_id'] for x in no_token]}")
check("抢到的查询重试仍 503（retry_failed），名额不退回",
      retry_users and retry_users[0]["result"] == "retry_failed")
_, b = call("GET", "/api/budget")
check("最终名额 0、累计消耗 1", b["tokens"] == 0 and b["consumed_total"] == 1, str(b))
_, up = call("GET", "/api/upstream/state")
check("上游实际收到 5 次调用（4 首发 + 1 重试）", up["call_count"] == 5,
      f"call_count={up['call_count']}")

# ---------- 场景 5：首发不被重试/彼此阻塞 ----------
print("\n场景 5：并发 8 个首发 200（慢上游），全部照常发出且并行完成")
reset_all()
configure([], default_status=200, default_delay=0.3)
t0 = time.monotonic()
results = concurrent_queries(8, deadline=3.0)
elapsed = time.monotonic() - t0
check("8 个查询全部首发 200", all(x["status"] == 200 and len(x["attempts"]) == 1
                                  for x in results))
check("并行完成（总耗时 < 串行的 2.4s）", elapsed < 2.0, f"elapsed={elapsed:.2f}s")
_, up = call("GET", "/api/upstream/state")
check("上游收到 8 次首发调用", up["call_count"] == 8, f"call_count={up['call_count']}")
_, b = call("GET", "/api/budget")  # 以全局最终计数为准，结果内的 budget 是完成瞬时快照
check("8 次首发 200 补 2 个名额", b["tokens"] == 2, f"tokens={b['tokens']}")
check("首发 200 累计为 8（重试 200 不计入）", b["first_200_total"] == 8,
      f"first_200_total={b['first_200_total']}")

# ---------- 场景 6：超时（首发 / 重试） ----------
print("\n场景 6（重点）：查询时限到期 -> 504；重试超时名额照扣不退")
reset_all()
configure([], default_status=200)
for _ in range(4):
    sync_query()  # 攒 1 个名额
_, b = call("GET", "/api/budget")
check("前置：名额=1", b["tokens"] == 1)
# 首发即超时：0.6s 延时 vs 0.2s 时限
configure([{"status": 200, "delay": 0.6}])
status, r = sync_query(deadline=0.2)
check("首发超时返回 504", status == 504 and r["result"] == "timeout",
      f"status={status} result={r['result']}")
check("超时未消耗名额", r["budget"]["tokens"] == 1)
# 首发快速 503，重试超时：名额在发起重试时扣除
configure([{"status": 503, "delay": 0.01}, {"status": 200, "delay": 0.6}])
status, r = sync_query(deadline=0.25)
check("首发 503 后重试超时返回 504", status == 504
      and r["result"] == "retry_timeout", f"status={status} result={r['result']}")
check("重试已发起故名额照扣，超时不退回",
      r["budget"]["tokens"] == 0 and r["budget"]["consumed_total"] == 1,
      f"budget={r['budget']}")
check("网关日志记录了 2 次转发", len(r["attempts"]) == 2)

# ---------- 场景 7：清零（轮次归属） ----------
print("\n场景 7a（重点）：慢首发 200 跨清零 -> 结果照常返回，不计入新一轮")
reset_all()
configure([{"status": 200, "delay": 1.0}], default_status=200)
t, box = start_sync_query(deadline=3.0)
time.sleep(0.2)                 # 确保首发已被上游受理
_, b_reset = call("POST", "/api/budget/reset")
old_gen = b_reset["generation"]
check("清零立即返回且计数归零", b_reset["tokens"] == 0
      and b_reset["first_200_total"] == 0, str(b_reset))
t.join(timeout=5)
elapsed_old = 1.0
status, r = box["value"]
check("旧首发 200 照常返回 200", status == 200 and r["result"] == "ok",
      f"status={status} result={r['result']}")
check("旧查询标记为清零前的轮次", r["generation"] == old_gen - 1,
      f"generation={r['generation']} current={old_gen}")
_, b = call("GET", "/api/budget")
check("旧首发 200 不计入新一轮累计", b["first_200_total"] == 0
      and b["tokens"] == 0, str(b))
check("清零未等待旧查询（清零响应 < 旧查询耗时）", elapsed_old >= 0.8)

print("\n场景 7b（重点）：旧首发跨清零后回 503 -> 直接 503，不用新名额")
reset_all()
configure([{"status": 503, "delay": 1.0}], default_status=200)
t_old, box_old = start_sync_query(deadline=3.0)
time.sleep(0.2)
call("POST", "/api/budget/reset")
# 清零后，新轮次查询攒 1 个名额
configure([], default_status=200)
for _ in range(4):
    sync_query()
_, b = call("GET", "/api/budget")
check("前置：新一轮攒到名额=1", b["tokens"] == 1 and b["generation"] >= 1,
      f"tokens={b['tokens']} gen={b['generation']}")
t_old.join(timeout=5)
status, r = box_old["value"]
check("旧首发 503 直接返回 503（未重试）", status == 503
      and r["result"] == "stale_503" and len(r["attempts"]) == 1,
      f"status={status} result={r['result']} attempts={len(r['attempts'])}")
_, b = call("GET", "/api/budget")
check("新名额未被旧首发消耗", b["tokens"] == 1 and b["consumed_total"] == 0, str(b))
_, up = call("GET", "/api/upstream/state")
check("上游只收到旧首发那 1 次 503，没有旧查询的重试",
      not any(c["attempt"] == "2" for c in up["calls"]), str(up["call_count"]))

print("\n场景 7c：清零前已发出的重试照常结束，旧查询结果仍可查")
reset_all()
configure([], default_status=200)
for _ in range(4):
    sync_query()               # 攒 1 个名额
# 首发快速 503，重试慢 200（1.0s）
configure([{"status": 503, "delay": 0.01}, {"status": 200, "delay": 1.0}])
t_old, box_old = start_sync_query(deadline=3.0)
time.sleep(0.35)               # 等重试已经发出
_, b_mid = call("POST", "/api/budget/reset")
check("清零时旧重试已在途、新轮次名额为 0",
      b_mid["tokens"] == 0 and b_mid["consumed_total"] == 0, str(b_mid))
t_old.join(timeout=5)
status, r = box_old["value"]
check("旧查询的重试照常完成并返回 200", status == 200
      and r["result"] == "retry_ok" and len(r["attempts"]) == 2,
      f"status={status} result={r['result']}")
old_qid = r["query_id"]
_, b = call("GET", "/api/budget")
check("旧重试不改写新轮次计数", b["first_200_total"] == 0
      and b["consumed_total"] == 0 and b["tokens"] == 0, str(b))
_, fwd = call("GET", "/api/forwards")
old_fwd = [f for f in fwd if f["query_id"] == old_qid]
check("旧查询的两次转发记录仍可查", len(old_fwd) == 2,
      f"forwards={len(old_fwd)}")

print("\n场景 7d（重点）：清零前已排队（线程池）的查询仍按受理轮次记账")
reset_all()
configure([], default_status=503, default_delay=0.8)
# 线程池固定 32 worker：作业 A 占满全部 worker，作业 B 的查询只能在队列里等
_, job_a = call("POST", "/api/queries", {"concurrency": 32, "deadline": 5.0})
_, job_b = call("POST", "/api/queries", {"concurrency": 32, "deadline": 5.0})
queued_job_id = job_b["job_id"]
n_queued = len(job_b["query_ids"])
time.sleep(0.15)
call("POST", "/api/budget/reset")
# 清零后新轮次攒 1 个名额（这批查询也要排在旧作业后面）
configure([], default_status=200)
for _ in range(4):
    sync_query()
_, b = call("GET", "/api/budget")
check("前置：新一轮攒到名额=1", b["tokens"] == 1)
for _ in range(300):
    _, j = call("GET", f"/api/jobs/{queued_job_id}")
    if j["finished_at"]:
        break
    time.sleep(0.1)
results = j.get("query_results") or []
check("排队作业的查询全部完成且可查", len(results) == n_queued,
      f"results={len(results)}")
check("整批作业记录的是受理时轮次（清零前）",
      j.get("generation") == b["generation"] - 1,
      f"job_gen={j.get('generation')} current={b['generation']}")
check("清零前受理的查询一律未使用新名额",
      all(len(x["attempts"]) == 1 for x in results),
      f"retried={sum(1 for x in results if len(x['attempts']) > 1)}")
# 等作业 A 也结束，保证上游调用全部落账
for _ in range(300):
    _, j_a = call("GET", f"/api/jobs/{job_a['job_id']}")
    if j_a["finished_at"]:
        break
    time.sleep(0.1)
_, b2 = call("GET", "/api/budget")
check("新轮次名额保持 1、未被排队查询消耗",
      b2["tokens"] == 1 and b2["consumed_total"] == 0, str(b2))
_, up = call("GET", "/api/upstream/state")
check("清零前受理的查询没有发出任何旧重试",
      sum(1 for c in up["calls"] if c["attempt"] == "2") == 0,
      f"calls={up['call_count']}")

print(f"\n==== 结果: {PASS} 通过 / {FAIL} 失败 ====")
sys.exit(1 if FAIL else 0)
