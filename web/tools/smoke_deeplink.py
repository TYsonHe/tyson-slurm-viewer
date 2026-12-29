# -*- coding: utf-8 -*-
"""无头 Edge 深链测试：URL 参数直达任务/范围/筛选，并验证变更后 URL 回写。"""
import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.request

from websockets.sync.client import connect

EDGE = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
BASE = sys.argv[1] if len(sys.argv) > 1 else "http://10.60.150.74:18085/"


def pick_running_job():
    """默认取当前第一个运行中的任务，避免写死的任务号过期后深链失效。"""
    body = json.dumps({"cmd": "fetch_snapshot", "args": {"range": "active"}}).encode()
    req = urllib.request.Request(BASE.rstrip("/") + "/api/invoke", data=body, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        data = json.loads(r.read().decode())["data"]
    jobs = data.get("jobs") or []
    running = [job for job in jobs if job.get("state") == "RUNNING"] or jobs
    return running[0]["id"] if running else ""


JOB = sys.argv[2] if len(sys.argv) > 2 else pick_running_job()
URL = f"{BASE}?range=7d&job={JOB}&state=running"
PORT = 9346
print("target job:", JOB)


def wait_json(path, timeout=30):
    end = time.time() + timeout
    while time.time() < end:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{PORT}{path}", timeout=2) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception:
            time.sleep(0.4)
    raise RuntimeError("CDP 未就绪")


profile = tempfile.mkdtemp(prefix="edge-slurm-deeplink-")
proc = subprocess.Popen([
    EDGE, "--headless=new", "--disable-gpu", "--no-first-run", "--no-default-browser-check",
    f"--remote-debugging-port={PORT}", f"--user-data-dir={profile}", "--remote-allow-origins=*",
    "--window-size=1440,1000", "about:blank",
], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

try:
    wait_json("/json/version")
    targets = wait_json("/json/list")
    page = next(t for t in targets if t.get("type") == "page")
    with connect(page["webSocketDebuggerUrl"], open_timeout=20, max_size=2 ** 26) as ws:
        cid = [0]

        def send(method, params=None):
            cid[0] += 1
            ws.send(json.dumps({"id": cid[0], "method": method, "params": params or {}}))
            return cid[0]

        def wait_id(mid, timeout=60):
            end = time.time() + timeout
            while time.time() < end:
                try:
                    msg = json.loads(ws.recv(timeout=max(0.2, end - time.time())))
                except TimeoutError:
                    continue
                if msg.get("id") == mid:
                    return msg.get("result", {})
            raise RuntimeError("timeout waiting response")

        def evaluate(expr, await_promise=False):
            res = wait_id(send("Runtime.evaluate", {"expression": expr, "returnByValue": True, "awaitPromise": await_promise}))
            return res.get("result", {}).get("value")

        for m in ("Page.enable", "Runtime.enable"):
            wait_id(send(m))

        console_errors = []
        wait_id(send("Page.navigate", {"url": URL}))
        deadline = time.time() + 50
        loaded = False
        while time.time() < deadline:
            try:
                msg = json.loads(ws.recv(timeout=0.5))
            except TimeoutError:
                msg = None
            if msg and msg.get("method") == "Runtime.exceptionThrown":
                d = msg.get("params", {}).get("exceptionDetails", {})
                console_errors.append("EXC: " + str(d.get("exception", {}).get("description", d.get("text")))[:300])
            rows = evaluate("document.querySelectorAll('#jobs-body tr').length")
            if isinstance(rows, int) and rows > 0:
                loaded = True
                break
        time.sleep(3)
        print("loaded:", loaded, "rows:", evaluate("document.querySelectorAll('#jobs-body tr').length"))
        print("range select:", evaluate("document.getElementById('history-filter') ? document.getElementById('history-filter').value : ''"))
        print("state select:", evaluate("document.getElementById('state-filter') ? document.getElementById('state-filter').value : ''"))
        print("detail header:", str(evaluate("document.getElementById('detail-header').innerText.replace(/\\s+/g,' ').slice(0,160)"))[:160])
        print("selected in url:", JOB in str(evaluate("location.search")))
        print("url after boot:", str(evaluate("location.search"))[:200])

        # 改筛选后 URL 应回写
        evaluate("(() => { const el = document.getElementById('history-filter'); el.value = '24h'; el.dispatchEvent(new Event('change', {bubbles:true})); return true; })()")
        time.sleep(2)
        print("url after range change:", str(evaluate("location.search"))[:200])
        print("range select now:", evaluate("document.getElementById('history-filter').value"))
        print("console errors:", console_errors[:6])
finally:
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except Exception:
        proc.kill()
