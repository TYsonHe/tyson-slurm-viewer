# -*- coding: utf-8 -*-
"""无头 Edge 验证“使用统计”按划分方式联动字段（按任务名 / 按工作目录 / 两者）。"""
import base64
import json
import subprocess
import tempfile
import time
import urllib.request

from websockets.sync.client import connect

EDGE = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
URL = "http://10.60.150.74:18085/"
PORT = 9346


def wait_json(path, timeout=30):
    end = time.time() + timeout
    while time.time() < end:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{PORT}{path}", timeout=2) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception:
            time.sleep(0.4)
    raise RuntimeError("CDP 未就绪")


profile = tempfile.mkdtemp(prefix="edge-slurm-usage-")
proc = subprocess.Popen([
    EDGE, "--headless=new", "--disable-gpu", "--no-first-run", "--no-default-browser-check",
    f"--remote-debugging-port={PORT}", f"--user-data-dir={profile}", "--remote-allow-origins=*",
    "--window-size=1440,1000", "about:blank",
], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

try:
    wait_json("/json/version")
    page = next(t for t in wait_json("/json/list") if t.get("type") == "page")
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

        def ev(expr):
            res = wait_id(send("Runtime.evaluate", {"expression": expr, "returnByValue": True}))
            return res.get("result", {}).get("value")

        def shot(path):
            data = wait_id(send("Page.captureScreenshot", {"format": "png"}))
            with open(path, "wb") as f:
                f.write(base64.b64decode(data["data"]))
            print("screenshot:", path)

        for m in ("Page.enable", "Runtime.enable"):
            wait_id(send(m))
        wait_id(send("Page.navigate", {"url": URL}))
        deadline = time.time() + 50
        while time.time() < deadline and not (isinstance(ev("document.querySelectorAll('#jobs-body tr').length"), int) and ev("document.querySelectorAll('#jobs-body tr').length") > 0):
            time.sleep(0.5)

        def wait_usage_idle(timeout=70):
            # 打开弹窗时可能自动跑一次统计；等它跑完再点“开始统计”，
            # 否则点击会被加载中的防重入挡掉。
            end = time.time() + timeout
            while time.time() < end:
                busy = ev("document.getElementById('usage-loading').classList.contains('hidden') === false")
                if busy is False:
                    return
                time.sleep(0.4)

        ev("document.getElementById('usage-btn').click()")
        time.sleep(0.6)
        wait_usage_idle()
        print("segments element exists:", ev("document.getElementById('usage-segments') !== null"))
        print("default(both): workdir hidden=", ev("document.getElementById('usage-workdir-label').classList.contains('hidden')"), "prefix hidden=", ev("document.getElementById('usage-name-query-label').classList.contains('hidden')"))

        # 按任务名
        ev("(() => { const s=document.getElementById('usage-group-by'); s.value='name'; s.dispatchEvent(new Event('change',{bubbles:true})); const p=document.getElementById('usage-name-query'); p.value='q1utility'; p.dispatchEvent(new Event('input',{bubbles:true})); return true; })()")
        time.sleep(0.3)
        wait_usage_idle()
        print("name mode: workdir hidden=", ev("document.getElementById('usage-workdir-label').classList.contains('hidden')"), "workdir row hidden=", ev("document.getElementById('usage-workdir').closest('.usage-workdir-row').classList.contains('hidden')"), "subdirs hidden=", ev("document.getElementById('usage-subdirs-label').classList.contains('hidden')"), "prefix hidden=", ev("document.getElementById('usage-name-query-label').classList.contains('hidden')"))
        ev("document.getElementById('usage-run').click()")
        deadline = time.time() + 70
        text = ""
        while time.time() < deadline:
            text = ev("document.getElementById('usage-result').innerText || ''") or ""
            if "划分方式：按任务名" in text:
                break
            time.sleep(0.5)
        print("name result ok:", "划分方式：按任务名" in text, "| has 工作目录 in result:", "工作目录" in text, "| has 任务名 header:", "任务名" in text)
        print("name result:", " ".join(text.split())[:220])
        shot(os.path.join(tempfile.gettempdir(), "_slurm_usage_name.png"))

        # 按工作目录
        ev("(() => { const s=document.getElementById('usage-group-by'); s.value='work_dir'; s.dispatchEvent(new Event('change',{bubbles:true})); const w=document.getElementById('usage-workdir'); w.value='/share/home/tjfbb/hsk/spec_val/repairdraft/p0'; w.dispatchEvent(new Event('input',{bubbles:true})); return true; })()")
        time.sleep(0.3)
        wait_usage_idle()
        print("work_dir mode: workdir hidden=", ev("document.getElementById('usage-workdir-label').classList.contains('hidden')"), "prefix hidden=", ev("document.getElementById('usage-name-query-label').classList.contains('hidden')"), "prefix input hidden=", ev("document.getElementById('usage-name-query').classList.contains('hidden')"))
        ev("document.getElementById('usage-run').click()")
        deadline = time.time() + 70
        text2 = ""
        while time.time() < deadline:
            text2 = ev("document.getElementById('usage-result').innerText || ''") or ""
            if "划分方式：按工作目录" in text2:
                break
            time.sleep(0.5)
        print("work_dir result ok:", "划分方式：按工作目录" in text2, "| has 任务名前缀 in result:", "任务名前缀" in text2)
        print("work_dir result:", " ".join(text2.split())[:220])
        shot(os.path.join(tempfile.gettempdir(), "_slurm_usage_dir.png"))

        # 主任务列表：任务名搜索（包含匹配）
        ev("document.getElementById('usage-close').click()")
        time.sleep(0.3)
        first_name = ev("document.querySelector('#jobs-body tr td:nth-child(3)') ? document.querySelector('#jobs-body tr td:nth-child(3)').innerText.trim() : ''")
        print("first job name:", first_name)
        if first_name and len(first_name) > 8:
            mid = first_name[3:10]
            ev("(() => { const el=document.getElementById('prefix-filter'); el.value=" + json.dumps(mid) + "; el.dispatchEvent(new Event('input',{bubbles:true})); return true; })()")
            time.sleep(0.6)
            names = ev("[...document.querySelectorAll('#jobs-body tr td:nth-child(3)')].map(td=>td.innerText.trim())")
            print("list search mid=", mid, "rows=", len(names) if isinstance(names, list) else names,
                  "all contain:", all(mid.lower() in n.lower() for n in names) if isinstance(names, list) else None)
            ev("(() => { const el=document.getElementById('prefix-filter'); el.value=''; el.dispatchEvent(new Event('input',{bubbles:true})); return true; })()")
finally:
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except Exception:
        proc.kill()
