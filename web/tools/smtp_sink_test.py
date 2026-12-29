# -*- coding: utf-8 -*-
"""极简 SMTP 收件端：仅用于验证 Tyson 邮件提醒端到端投递，收完一封写盘后继续监听。"""
import socket
import threading
import time

OUT = "/root/smtp_received.eml"
LOG = "/root/smtp_sink.log"


def log(msg):
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(f"{time.strftime('%H:%M:%S')} {msg}\n")


def handle(conn):
    try:
        conn.sendall(b"220 smtp-sink ESMTP\r\n")
        reader = conn.makefile("rb")
        in_data = False
        data = []
        while True:
            line = reader.readline()
            if not line:
                break
            if in_data:
                if line == b".\r\n":
                    in_data = False
                    with open(OUT, "wb") as f:
                        f.write(b"".join(data))
                    log(f"message received {sum(len(x) for x in data)} bytes")
                    conn.sendall(b"250 OK\r\n")
                else:
                    data.append(line)
                continue
            upper = line.strip().upper()
            if upper.startswith((b"EHLO", b"HELO")):
                conn.sendall(b"250 smtp-sink\r\n")
            elif upper.startswith((b"MAIL FROM", b"RCPT TO")):
                conn.sendall(b"250 OK\r\n")
            elif upper.startswith(b"DATA"):
                in_data = True
                conn.sendall(b"354 End data with <CR><LF>.<CR><LF>\r\n")
            elif upper.startswith(b"QUIT"):
                conn.sendall(b"221 Bye\r\n")
                break
            else:
                conn.sendall(b"250 OK\r\n")
    except Exception as error:  # noqa: BLE001
        log(f"error: {error}")
    finally:
        try:
            conn.close()
        except OSError:
            pass


server = socket.socket()
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind(("0.0.0.0", 2525))
server.listen(8)
log("sink listening on 0.0.0.0:2525")
while True:
    client, _ = server.accept()
    threading.Thread(target=handle, args=(client,), daemon=True).start()
