# -*- coding: utf-8 -*-
"""验证网页端设置分层：UI 偏好按浏览器 localStorage 保存，默认 gpu4038+gpu4039，服务器配置不被覆盖。"""
import json
import subprocess
import tempfile
import time
import urllib.request

from websockets.sync.client import connect

EDGE = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
URL = "http://10.60.150.74:18085/"
PORT = 9348


def wait_json(path, timeout=30):
    end = time.time() + timeout
    while time.time() < end:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{PORT}{path}", timeout=2) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception:
            time.sleep(0.4)
    raise RuntimeError("CDP 未就绪")


def api_settings():
    body = json.dumps({"cmd": "get_settings", "args": {}}).encode()
    req = urllib.request.Request("http://10.60.150.74:18085/api/invoke", data=body,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read().decode())["data"]


server_before = api_settings()
print("服务器 nodes（改前）:", server_before.get("nodes"))

profile = tempfile.mkdtemp(prefix="edge-local-settings-")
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
            raise RuntimeError("timeout")

        def evaluate(expr, await_promise=True):
            res = wait_id(send("Runtime.evaluate", {"expression": expr, "returnByValue": True, "awaitPromise": await_promise}))
            return res.get("result", {}).get("value")

        for m in ("Page.enable", "Runtime.enable"):
            wait_id(send(m))
        wait_id(send("Page.navigate", {"url": URL}))
        deadline = time.time() + 50
        while time.time() < deadline:
            if evaluate("document.querySelectorAll('#jobs-body tr').length"):
                break
        time.sleep(1)

        print("1) 首次访问（localStorage 空）:")
        print("   页面 settings.nodes =", evaluate("(async () => JSON.stringify((await window.__TAURI__.core.invoke('get_settings')).nodes))()"))
        print("   localStorage =", evaluate("localStorage.getItem('tyson-web-settings-v1')"))

        print("2) 模拟本机偏好：只看 gpu4038 并保存")
        evaluate("""(async () => {
          await window.__TAURI__.core.invoke('save_settings', { settings: {
            host: 'x', user: 'x', port: 22, identity: '/tmp/k',
            nodes: ['gpu4038'], log_lines: 600,
            auto_refresh_enabled: false, auto_refresh_seconds: 30, job_prefix: '',
            cache_dir: '', cache_keep: 10, cache_max_mb: 50,
            monitor: { enabled: false, interval_minutes: 20, nodes: ['gpu4038'], job_prefix: '', lookback_days: 7, retention_days: 30 }
          }});
          return true;
        })()""")
        time.sleep(1)
        print("   localStorage =", evaluate("localStorage.getItem('tyson-web-settings-v1')"))

        print("3) 模拟另一台机器（清 localStorage 后再读）:")
        evaluate("localStorage.removeItem('tyson-web-settings-v1'); true")
        print("   页面 settings.nodes =", evaluate("(async () => JSON.stringify((await window.__TAURI__.core.invoke('get_settings')).nodes))()"))
        print("   本机恢复后 nodes =", evaluate("(async () => JSON.stringify((await window.__TAURI__.core.invoke('get_settings')).nodes))()"))

        print("4) 本机偏好 gpu4038-only 时的节点概览（reload 后）:")
        evaluate("""(async () => {
          await window.__TAURI__.core.invoke('save_settings', { settings: {
            host: 'x', user: 'x', port: 22, identity: '/tmp/k',
            nodes: ['gpu4038'], log_lines: 600,
            auto_refresh_enabled: false, auto_refresh_seconds: 30, job_prefix: '',
            cache_dir: '', cache_keep: 10, cache_max_mb: 50,
            monitor: { enabled: false, interval_minutes: 20, nodes: ['gpu4038'], job_prefix: '', lookback_days: 7, retention_days: 30 }
          }});
          return true;
        })()""")
        wait_id(send("Page.navigate", {"url": URL}))
        deadline = time.time() + 50
        while time.time() < deadline:
            if evaluate("document.querySelectorAll('#node-cards > .node-card').length"):
                break
        time.sleep(1)
        print("   node-cards =", evaluate("document.querySelectorAll('#node-cards > .node-card').length"),
              "（期望 1）")

        print("5) 清掉本机偏好（模拟新机器）reload:")
        evaluate("localStorage.removeItem('tyson-web-settings-v1'); true")
        wait_id(send("Page.navigate", {"url": URL}))
        deadline = time.time() + 50
        while time.time() < deadline:
            if evaluate("document.querySelectorAll('#node-cards > .node-card').length"):
                break
        time.sleep(1)
        print("   node-cards =", evaluate("document.querySelectorAll('#node-cards > .node-card').length"),
              "（期望 2）")
finally:
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except Exception:
        proc.kill()

server_after = api_settings()
print("服务器 nodes（改后）:", server_after.get("nodes"), "| 未被覆盖:", server_before.get("nodes") == server_after.get("nodes"))

t0 = time.time()
body = json.dumps({"cmd": "fetch_snapshot", "args": {"range": "active", "force": True}}).encode()
req = urllib.request.Request("http://10.60.150.74:18085/api/invoke", data=body,
                             headers={"Content-Type": "application/json"})
with urllib.request.urlopen(req, timeout=120) as r:
    snap = json.loads(r.read().decode())["data"]
print(f"fetch_snapshot（全部 GPU 节点）: {time.time()-t0:.2f}s, nodes={len(snap.get('nodes') or [])}")