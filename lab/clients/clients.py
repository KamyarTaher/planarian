"""Uses a cluster of planarian's as programs do, through one of Python's client
libraries, while the cluster is split: plain commands, a pipeline, a stream, a
blocking pop. Every client compares what it gets with what it
did.

    clients.py valkey|redis ADDRESS SECONDS
"""

import importlib
import json
import sys
import threading
import time

library, address, seconds = sys.argv[1], sys.argv[2], float(sys.argv[3])
cluster = importlib.import_module(library + ".cluster")
Cluster = {"valkey": "ValkeyCluster", "redis": "RedisCluster"}[library]

lock = threading.Lock()
report = {"library": library + "-py", "requests": 0, "errors": 0, "wrong": 0, "longest_ms": {}, "said": []}


def note(what, requests, took=0.0, error=None, wrong=None):
    with lock:
        report["requests"] += requests
        report["longest_ms"][what] = max(report["longest_ms"].get(what, 0), round(took * 1000, 1))
        report["errors"] += error is not None
        report["wrong"] += wrong is not None
        for words in (error, wrong):
            if words is not None and len(report["said"]) < 5:
                report["said"].append(f"{what}: {words}"[:200])


def work(number):
    client = getattr(cluster, Cluster)(host=address, port=6379, decode_responses=True)
    tag, counted, until, turn = f"{library}{number}", {}, time.monotonic() + seconds, 0
    big = "x" * 2000
    while time.monotonic() < until:
        turn += 1
        began, what = time.monotonic(), ("set and get", "count", "list", "stream")[turn % 4]
        if turn % 40 == 2:
            what = "pipeline"
        try:
            if turn % 4 == 0:
                key = f"{tag}:{turn % 100}"
                client.set(key, turn)
                got = client.get(key)
                note(what, 2, time.monotonic() - began, wrong=None if got == str(turn) else f"{key} is {got}, not {turn}")
            elif turn % 4 == 1:
                key = f"{tag}:count:{turn % 25}"
                got, counted[key] = client.incr(key), counted.get(key, 0) + 1
                note(what, 1, time.monotonic() - began, wrong=None if got == counted[key] else f"{key} is {got}, not {counted[key]}")
                counted[key] = got
            elif turn % 40 == 2:
                pipe = client.pipeline()
                for i in range(150):
                    pipe.set(f"{tag}:pipe:{i}", big)
                    pipe.get(f"{tag}:pipe:{i}")
                answers = pipe.execute()
                fits = len(answers) == 300 and all(a == big for a in answers[1::2])
                note(what, 300, time.monotonic() - began, wrong=None if fits else "a pipeline's answers do not fit")
            elif turn % 4 == 2:
                key = f"{tag}:list:{turn % 25}"
                client.rpush(key, turn)
                got = client.blpop(key, timeout=2)
                note(what, 2, time.monotonic() - began, wrong=None if got and got[1] == str(turn) else f"{key} gave {got}, not {turn}")
            else:
                key = f"{tag}:stream:{turn % 25}"
                sent = client.xadd(key, {"turn": turn})
                got = client.xrevrange(key, count=1)
                note(what, 2, time.monotonic() - began, wrong=None if got[0][0] == sent else f"{key} ends with {got}, not {sent}")
        except Exception as error:  # noqa: BLE001: whatever a library raises is what is looked for
            note(what, 1, time.monotonic() - began, error=f"{type(error).__name__}: {error}")
        time.sleep(0.005)
    for key, want in counted.items():
        got = client.get(key)
        note("at the end", 1, wrong=None if got == str(want) else f"{key} ends at {got}, not {want}")


threads = [threading.Thread(target=work, args=(number,)) for number in range(4)]
for thread in threads:
    thread.start()
for thread in threads:
    thread.join()
print(json.dumps(report))
sys.exit(1 if report["errors"] or report["wrong"] or not report["requests"] else 0)
