"""Executa main.py com perdas UDP simuladas; não faz parte do caminho de produção."""
import atexit
import os
from pathlib import Path
import random
import runpy
import socket
import sys
import threading

loss = float(os.environ["TP2_TEST_LOSS"])
rng = random.Random(int(os.environ["TP2_TEST_SEED"]))
original_sendto = socket.socket.sendto
lock = threading.Lock()
dropped = 0


def lossy_sendto(sock, data, *args):
    global dropped
    if sock.type == socket.SOCK_DGRAM:
        with lock:
            if rng.random() < loss:
                dropped += 1
                return len(data)
    return original_sendto(sock, data, *args)


def report():
    print(f"[test/loss] descartados={dropped}", flush=True)


socket.socket.sendto = lossy_sendto
atexit.register(report)
main = Path(__file__).resolve().parents[2] / "src" / "main.py"
sys.path.insert(0, str(main.parent))
sys.argv[0] = str(main)
runpy.run_path(str(main), run_name="__main__")
