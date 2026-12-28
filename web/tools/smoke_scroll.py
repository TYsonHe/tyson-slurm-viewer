# -*- coding: utf-8 -*-
"""复现任务列表虚拟滚动：测量 scrollHeight/scrollTop 行为。"""
import json
import subprocess
import sys
import tempfile
import time
import urllib.request

from websockets.sync.client import connect

EDGE = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
URL = sys.argv[1] if len(sys.argv) > 1 else "http://10.60.150.74:18085/?range=7d"
PORT = 9347


def wait_json(path, timeout=30):
    end = time.time() + timeout
    while time.time() < end:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{PORT}{path}", timeout=2) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception:
            time.sleep(0.4)
    raise RuntimeError("CDP 未就绪")


profile = tempfile.mkdtemp(prefix="edge-scroll-test-")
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

        def evaluate(expr):
            res = wait_id(send("Runtime.evaluate", {"expression": expr, "returnByValue": True, "awaitPromise": True}))
            return res.get("result", {}).get("value")

        for m in ("Page.enable", "Runtime.enable"):
            wait_id(send(m))
        wait_id(send("Page.navigate", {"url": URL}))
        deadline = time.time() + 50
        while time.time() < deadline:
            rows = evaluate("document.querySelectorAll('#jobs-body tr').length")
            if isinstance(rows, int) and rows > 0:
                break
        time.sleep(2)
        print("rows rendered:", evaluate("document.querySelectorAll('#jobs-body tr').length"))
        print("stat:", evaluate("""(() => {
          const w = document.getElementById('table-wrap');
          return JSON.stringify({scrollHeight: w.scrollHeight, clientHeight: w.clientHeight, scrollTop: w.scrollTop,
            rowH: (document.querySelector('#jobs-body tr:not(.virtual-spacer)')||{offsetHeight:-1}).offsetHeight,
            spacers: [...document.querySelectorAll('#jobs-body .virtual-spacer td')].map(td => td.style.height)});
        })()"""))
        # 模拟滚动到 500px，看 rAF 重绘后 scrollTop 是否保持
        for target in (200, 500, 1200, 2400):
            evaluate(f"document.getElementById('table-wrap').scrollTop = {target}")
            time.sleep(0.6)
            print(f"set {target} ->", evaluate("""(() => {
              const w = document.getElementById('table-wrap');
              return JSON.stringify({scrollTop: w.scrollTop, scrollHeight: w.scrollHeight,
                first: (document.querySelector('#jobs-body tr:not(.virtual-spacer)')||{innerText:''}).innerText.slice(0,24).replace(/\\s+/g,' ')});
            })()"""))
        # 模拟滚轮事件链（更接近真实交互）
        evaluate("""(() => {
          const w = document.getElementById('table-wrap');
          w.scrollTop = 0;
          let i = 0; const t = setInterval(() => {
            w.scrollTop = w.scrollTop + 120; if (++i > 10) clearInterval(t);
          }, 60);
          return true;
        })()""")
        time.sleep(1.5)
        print("wheel-sim ->", evaluate("""(() => {
          const w = document.getElementById('table-wrap');
          return JSON.stringify({scrollTop: w.scrollTop, scrollHeight: w.scrollHeight,
            last: [...document.querySelectorAll('#jobs-body tr:not(.virtual-spacer)')].pop()?.innerText.slice(0,24).replace(/\\s+/g,' ')});
        })()"""))
finally:
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except Exception:
        proc.kill()