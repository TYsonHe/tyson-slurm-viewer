# -*- coding: utf-8 -*-
"""无头 Edge 冒烟测试：验证 Tyson Slurm Viewer Web 页面能加载数据、打开详情与使用统计。"""
import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.request

from websockets.sync.client import connect

EDGE = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
URL = sys.argv[1] if len(sys.argv) > 1 else "http://10.60.150.74:18085/"
OUT = sys.argv[2] if len(sys.argv) > 2 else os.path.join(tempfile.gettempdir(), "_slurm_web.png")
PORT = 9345


def wait_json(path, timeout=30):
    end = time.time() + timeout
    while time.time() < end:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{PORT}{path}", timeout=2) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception:
            time.sleep(0.4)
    raise RuntimeError("CDP 未就绪")


profile = tempfile.mkdtemp(prefix="edge-slurm-web-")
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

        def screenshot(path):
            data = wait_id(send("Page.captureScreenshot", {"format": "png"}))
            import base64
            with open(path, "wb") as f:
                f.write(base64.b64decode(data["data"]))
            print("screenshot:", path, os.path.getsize(path), "bytes")

        for m in ("Page.enable", "Runtime.enable", "Network.enable"):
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
            if msg:
                method = msg.get("method", "")
                if method == "Runtime.exceptionThrown":
                    d = msg.get("params", {}).get("exceptionDetails", {})
                    console_errors.append("EXC: " + str(d.get("exception", {}).get("description", d.get("text")))[:300])
                elif method == "Runtime.consoleAPICalled" and msg.get("params", {}).get("type") == "error":
                    console_errors.append("CONSOLE: " + " ".join(str(a.get("value", ""))[:200] for a in msg.get("params", {}).get("args", [])))
            rows = evaluate("document.querySelectorAll('#jobs-body tr').length")
            if isinstance(rows, int) and rows > 0:
                loaded = True
                break
        print("loaded:", loaded, "elapsed rows:", evaluate("document.querySelectorAll('#jobs-body tr').length"))
        print("status:", str(evaluate("document.getElementById('status-text') ? document.getElementById('status-text').innerText : ''"))[:200])
        print("error-banner:", str(evaluate("document.getElementById('error-banner') ? document.getElementById('error-banner').innerText : ''"))[:200])
        print("nodes:", evaluate("document.querySelectorAll('#node-cards > *').length"))
        print("rows:", evaluate("document.querySelectorAll('#jobs-body tr').length"))
        print("first row:", str(evaluate("document.querySelector('#jobs-body tr') ? document.querySelector('#jobs-body tr').innerText.replace(/\\s+/g,' ').slice(0,200) : ''")))
        screenshot(OUT)

        # 点击第一行查看详情
        evaluate("document.querySelector('#jobs-body tr').click()")
        deadline = time.time() + 40
        while time.time() < deadline:
            try:
                msg = json.loads(ws.recv(timeout=0.4))
            except TimeoutError:
                msg = None
            if msg and msg.get("method") == "Runtime.exceptionThrown":
                d = msg.get("params", {}).get("exceptionDetails", {})
                console_errors.append("EXC: " + str(d.get("exception", {}).get("description", d.get("text")))[:300])
            hidden = evaluate("document.getElementById('detail-content').classList.contains('hidden')")
            if hidden is False:
                header_text = evaluate("document.getElementById('detail-header').innerText || ''")
                if isinstance(header_text, str) and "读取中" not in header_text and header_text.strip():
                    break
        time.sleep(2)
        print("detail visible:", evaluate("document.getElementById('detail-content').classList.contains('hidden')") is False)
        print("detail header:", str(evaluate("document.getElementById('detail-header').innerText.replace(/\\s+/g,' ').slice(0,200)"))[:200])
        print("log-section text:", str(evaluate("document.getElementById('log-section').innerText.replace(/\\s+/g,' ').slice(0,200)"))[:200])
        screenshot(OUT.replace(".png", "_detail.png"))

        # 点击“加载完整日志”（预览已自动显示时）或“加载日志”，等待日志内容出现
        evaluate("(() => { const b = [...document.querySelectorAll('#log-section button')].find(x => x.innerText.includes('完整日志') || x.innerText.includes('加载日志')); if (b) b.click(); return !!b; })()")
        deadline = time.time() + 50
        logs_loaded = False
        clicked_full = False
        while time.time() < deadline:
            try:
                msg = json.loads(ws.recv(timeout=0.4))
            except TimeoutError:
                msg = None
            if msg and msg.get("method") == "Runtime.exceptionThrown":
                d = msg.get("params", {}).get("exceptionDetails", {})
                console_errors.append("EXC: " + str(d.get("exception", {}).get("description", d.get("text")))[:300])
            log_text = evaluate("document.getElementById('log-section').innerText || ''")
            # 预览（尾 20 行）出现后，再懒加载完整日志
            if not clicked_full and isinstance(log_text, str) and len(log_text) > 100:
                evaluate("(() => { const b = [...document.querySelectorAll('#log-section button')].find(x => x.innerText.includes('完整日志')); if (b && !b.disabled) { b.click(); return true; } return false; })()")
                clicked_full = True
            if isinstance(log_text, str) and len(log_text) > 800:
                logs_loaded = True
                break
        print("logs loaded:", logs_loaded, "chars:", len(str(evaluate("document.getElementById('log-section').innerText || ''"))))
        print("logs snippet:", str(evaluate("document.getElementById('log-section').innerText.replace(/\\s+/g,' ').slice(0,200)"))[:200])
        screenshot(OUT.replace(".png", "_logs.png"))

        # 打开使用统计弹窗并跑一次统计
        evaluate("document.getElementById('usage-btn').click()")
        time.sleep(0.5)
        print("usage modal visible:", evaluate("document.getElementById('usage-modal').classList.contains('hidden')") is False)
        evaluate("(() => { const el = document.getElementById('usage-workdir'); el.value = '/share/home/tjfbb/hsk/spec_val/repairdraft/p0'; el.dispatchEvent(new Event('input', {bubbles:true})); document.getElementById('usage-run').click(); return true; })()")
        deadline = time.time() + 60
        usage_loaded = False
        while time.time() < deadline:
            try:
                msg = json.loads(ws.recv(timeout=0.4))
            except TimeoutError:
                msg = None
            if msg and msg.get("method") == "Runtime.exceptionThrown":
                d = msg.get("params", {}).get("exceptionDetails", {})
                console_errors.append("EXC: " + str(d.get("exception", {}).get("description", d.get("text")))[:300])
            usage_text = evaluate("document.getElementById('usage-result').innerText || ''")
            if isinstance(usage_text, str) and len(usage_text) > 30 and "正在统计" not in usage_text:
                usage_loaded = True
                break
        print("usage result loaded:", usage_loaded, "text:", str(evaluate("document.getElementById('usage-result').innerText.replace(/\\s+/g,' ').slice(0,200)"))[:200])
        screenshot(OUT.replace(".png", "_usage.png"))
        print("console errors:", console_errors[:6])
finally:
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except Exception:
        proc.kill()
