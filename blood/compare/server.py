"""Run from blood/: python compare/server.py CURRENT_EXE PRIOR_EXE [--bench]."""

import asyncio
import base64
import collections
import contextlib
import hmac
import json
import random
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import zlib
from pathlib import Path


current, prior = sys.argv[1:3]
rng = random.Random(19451)
counts = collections.Counter()


def invoke(exe, op, path, text="", count=1):
    p = subprocess.run([exe, op, path, text, str(count)], capture_output=True, timeout=8)
    assert p.returncode in (0, 1) and (not p.stderr or count > 1), (op, p.returncode, p.stderr)
    if count > 1:
        assert p.returncode == 0
        return int(p.stderr) / count
    return p.stdout if p.returncode == 0 else None


def compare(op, path, text=""):
    a, b = [invoke(exe, op, path, text) for exe in (prior, current)]
    assert a == b, (op, a, b)
    counts[op] += 1
    return a


def event(seq):
    return json.dumps(dict(seq=seq, clientEventId=str(seq), op=dict(
        op="delete", model="m", id=str(rng.randrange(500)), sync_groups=None)), separators=(",", ":"))


def mixed_event(seq):
    row = dict(model="m", id=str(rng.randrange(10)), sync_groups=["a", "b"])
    fields = dict(a=dict(t="I64", v=rng.randrange(-500, 500)), b=dict(t="String", v="🎲"))
    data = list(rng.randbytes(7))
    choices = [dict(op="delete", **row), dict(op="put", fields=fields, **row),
               dict(op="patch", fields=fields, **row), dict(op="crdtUpdate", field="x", update=data, **row),
               dict(op="crdtCheckpoint", field="x", checkpoint=data, covered_seq=seq-1, **row),
               dict(op="command", name="c", payload=dict(t="Bytes", v=data), **row)]
    choices.append(dict(op="batch", ops=rng.sample(choices, 2), **row))
    return json.dumps(dict(seq=seq, clientEventId=str(seq), op=choices[(seq-1)%7],
                           syncGroups=["g"], partitionId="p"))


def audience():
    return dict(groups=rng.sample(["a", "b", "🎲"], rng.randrange(3)), hashes=[rng.randrange(1 << 32) for _ in range(rng.randrange(4))])


def told():
    """Whom an event is for."""
    row = dict(op="put", model="m", id="1", fields=dict(a=dict(t="I64", v=5)), sync_groups=["a"])
    routes = [dict(model="m", id=str(i), before=rng.choice([None, audience()]), after=audience(), full=rng.choice([
        None, row, dict(op="batch", model="m", id="1", ops=[row], sync_groups=None)])) for i in range(rng.randrange(4))]
    return dict(after=audience()["groups"], routes=routes)


def ask(exe, d, *requests):
    """What a log says to each request, held open by one process."""
    p = subprocess.run([exe, "log", d, "", "1"], input="".join(json.dumps(r)+"\n" for r in requests).encode(), capture_output=True, timeout=20)
    return p.returncode, [json.loads(x) for x in p.stdout.splitlines()]


def routes(root):
    """The groups of events go into the log and out of it, whichever server wrote them."""
    dirs, history = [root / f"routes{i}" for i in range(2)], []
    read = dict(op="read", seq=0)
    for seq in range(1, 200):
        e, g = json.loads(mixed_event(seq)), told()
        history.append(dict(event=e, groups=g))
        for i, exe in enumerate((current, prior)[::1 if seq % 2 else -1]):
            assert ask(exe, dirs[i], dict(op="stage", seq=seq, groups=g), dict(op="append", events=[e])) == (0, [dict(ok=None)]*2)
        logs = [{p.name: p.read_bytes() for p in (d/"wal").iterdir()} for d in dirs]
        assert logs[0] == logs[1], (seq, g)
        counts["routes"] += len(g["routes"])
    for i, exe in enumerate((current, prior)):
        code, (answer,) = ask(exe, dirs[i], read)
        assert code == 0 and answer["ok"] == history
    # Another form of the log is not for this version: it is refused, and kept.
    for name, version in [("one", 1), ("three", 3), ("five", 5)]:
        payload = b"SBE" + bytes([version, 0])
        old = root / name / "wal"
        old.mkdir(parents=True)
        data = len(payload).to_bytes(4, "little") + zlib.crc32(payload).to_bytes(4, "little") + payload
        (old / "1.wal").write_bytes(data)
        for exe in (current, prior):
            answers = ask(exe, old.parent, read)[1]
            assert not answers or "error" in answers[0], (exe, answers)
            assert (old / "1.wal").read_bytes() == data
            counts["refused forms"] += 1


def stores(root):
    for n in range(24):
        key = "" if not n else "../%🎲" + str(rng.randrange(100000))
        writer, reader = (prior, current) if n % 2 else (current, prior)
        assert invoke(writer, "put", root / "objects", key) == key.encode()
        assert invoke(reader, "get", root / "objects", key) == key.encode()
        counts["object"] += 1
    for append, read in [("append", "read"), ("jsonl", "lines")]:
        dirs = [root / (append + str(i)) for i in range(2)]
        history = []
        for seq in range(1, 17):
            text = mixed_event(seq) if seq < 16 else event(seq)
            history.append(json.loads(text))
            files = []
            for i, exe in enumerate((prior, current)):
                d = dirs[i]
                assert invoke(exe, append, d, text) == b""
                files.append(d / (f"wal/{seq:020}.wal" if read == "read" else "wal.jsonl"))
                assert json.loads(invoke((current, prior)[i], read, d)) == history
            assert files[0].read_bytes() == files[1].read_bytes()
            counts["reopens"] += 2
        data = files[0].read_bytes()
        offset = 0 if read == "read" else data.rfind(b"\n", 0, -1) + 1
        for cut in range(offset, len(data)):
            for i, exe in enumerate((current, prior)):
                files[i].write_bytes(data[:cut])
                assert json.loads(invoke(exe, read, dirs[i])) == history[:-1]
                assert files[i].read_bytes() == data[:offset]
                counts["cuts"] += 1
        for i, exe in enumerate((current, prior)):
            files[i].write_bytes(data[:offset] + bytes([data[offset] ^ 64]) + data[offset+1:])
            assert json.loads(invoke(exe, read, dirs[i])) == history[:-1]
            counts["corrupt_tail"] += 1
    old = root / "old" / "wal"
    old.mkdir(parents=True)
    batch = ("[" + event(1) + "]").encode()
    (old / "1.wal").write_bytes(len(batch).to_bytes(4, "little") + zlib.crc32(batch).to_bytes(4, "little") + batch)
    assert compare("read", old.parent) == batch
    for op, n, size in [("sync", 1, 4 << 20), ("append", 300, None)]:
        text = event(1).replace('"m"', '"' + "m" * (60000 if size is None else 1) + '"')
        dirs = [root / f"{op}-large-{i}" for i in range(2)]
        for exe, d in zip([prior, current], dirs):
            assert invoke(exe, op, d, text, n) is not None
        paths = sorted((dirs[0] / "wal").iterdir())
        assert len(paths) == (1 if size else 2)
        for path in paths:
            if size:
                assert path.stat().st_size == size
            assert path.read_bytes() == (dirs[1] / "wal" / path.name).read_bytes()
        events = invoke(current, "read", dirs[0])
        assert events is not None and events == invoke(prior, "read", dirs[1])
        counts["preallocated" if size else "rotated"] += 1


def tokens(root):
    def enc(b):
        return base64.urlsafe_b64encode(b).rstrip(b"=")

    for exp, valid in [(41,b'0'), (42,b'1'), (43,b'1')]:
        claims = json.dumps(dict(exp=exp,sub='u',syncGroups=['a'],workspaceId='w'))
        token = invoke(current, 'sign', root, claims)
        assert compare('verify',root,token.decode()) == valid
    for groups, valid in [([], b"1"), (["a", "b c"], b"1"), (["a", ""], b"0"), (["a,b"], b"0"), ([","], b"0"), ("a", b"0"), (None, b"0")]:
        token = invoke(current, "sign", root, json.dumps(dict(sub="u", workspaceId="w", syncGroups=groups))).decode()
        assert compare("verify", root, token) == valid, groups
    for alg in ["HS256", "none", "HS512", "RS256", None]:
        for exp in [41, 42, 43, None, "42", False]:
            body = dict(sub="a", workspaceId="w", syncGroups=["g"], exp=exp)
            data = enc(json.dumps(dict(alg=alg)).encode()) + b"." + enc(json.dumps(body).encode())
            token = (data + b"." + enc(hmac.digest(b"key", data, "sha256"))).decode()
            for t in [token, token + "=", token + ".", token[1:], token[:-2] + "!"]:
                compare("verify", root, t)


def codecs(root):
    path = root / "wire"
    for text in ["", "[", "null true", '{"__u8":[-1]}', '{"__u8":[0.5]}', '"\\ud800"', "[" * 200 + "]" * 200]:
        assert compare("json", path, text) is None
    for _ in range(80):
        text = json.dumps({"x": [rng.randint(-100000, 100000), None, False, "🎲\n", rng.randint(1,300)/8],
                           "data": {"__u8": list(rng.randbytes(12))}}, ensure_ascii=False)
        assert compare("json", path, text)
        data = compare("bin", path, text)
        for raw in [data, data[:rng.randrange(len(data))], b"SBW1\xff", data + b"!"]:
            path.write_bytes(raw)
            compare("wire", path)


def connect(port):
    return socket.create_connection(("127.0.0.1", port), timeout=2)


def exchange(port, data):
    with connect(port) as s:
        s.sendall(data)
        f = s.makefile("rb")
        status = int(f.readline().split()[1])
        headers = {}
        while (line := f.readline().strip()):
            k, v = line.split(b":", 1)
            if k.lower() not in (b"date", b"content-length", b"connection"):
                headers[k.lower()] = v.strip()
            if k.lower() == b"content-length":
                length = int(v)
        body = f.read(length) if status not in (101,204) else b""
        if status == 101:
            s.sendall(b"\x89\x82abcd\x00\x00")
            state = f.read(4)
            assert state == b"\x8a\x02ab", state
            for msg in [dict(type="hello", ackId=1, syncGroups=["c", "b"]), dict(type="subscribe", subscriptions=[1], ackId=2),
                        dict(type="ping", id="p"), dict(type="delta", id=4), dict(type="query", id=5),
                        dict(type="mutate", id=6), dict(type="delta", lastSeq=-1)]:
                payload = json.dumps(msg).encode()
                s.sendall(bytes([129, 128 + len(payload)]) + b"abcd" + bytes(v ^ b"abcd"[i%4] for i,v in enumerate(payload)))
                opcode, length = f.read(2)
                assert opcode == 129 and length < 127
                if length == 126:
                    length = int.from_bytes(f.read(2), "big")
                state += f.read(length)
        else:
            s.sendall(health)
            state = f.readline().strip()
        return status, headers, body, state


health = b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n"


async def bench_http(port):
    async def worker():
        r, w = await asyncio.open_connection("127.0.0.1", port)
        for _ in range(150):
            w.write(health)
            await w.drain()
            assert (await r.readuntil(b"\r\n\r\n")).startswith(b"HTTP/1.1 200")
            assert await r.readexactly(11) == b'{"ok":true}'
        w.close()
        await w.wait_closed()
    start = time.perf_counter()
    await asyncio.gather(*(worker() for _ in range(64)))
    return (time.perf_counter()-start)*1e9/9600


def presence(port):
    def open_ws(s, user):
        s.sendall(f"GET /sync/ws?user={user}&clientId=c{user}&groups=g HTTP/1.1\r\nHost: x\r\n"
                  "Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n".encode())
        f = s.makefile("rb")
        assert b"101" in f.readline()
        while f.readline().strip():
            pass
        return f

    def receive(f):
        opcode, n = f.read(2)
        assert opcode == 129 and n <= 126
        return f.read(n if n < 126 else int.from_bytes(f.read(2), "big"))

    with connect(port) as first, connect(port) as second:
        with open_ws(second, "b") as peer, open_ws(first, "a"):
            raw = b'{"type":"awareness","frame":{"kind":"here","userId":"spoof","payload":[3,8]}}'
            first.sendall(bytes([129,128+len(raw)]) + bytes(4) + raw)
            frame = receive(peer)
            assert json.loads(frame)["frame"]["userId"] == "a"
            first.sendall(b"\x88\x80" + bytes(4))
            gone = json.loads(receive(peer))["frame"]
            assert gone["kind"] == "gone" and gone.pop("timestampMs") > 0
            return frame, gone


@contextlib.contextmanager
def serving(exe, port, root):
    p = subprocess.Popen([exe, "serve", root, str(port)], stderr=subprocess.PIPE)
    try:
        for _ in range(100):
            try:
                connect(port).close()
                break
            except OSError:
                time.sleep(.02)
        else:
            raise RuntimeError(f"{exe} did not listen")
        yield
    finally:
        p.terminate()
        err = p.communicate(timeout=10)[1]
        assert not err and p.returncode == 0, (p.returncode, err)


def network(root, bench):
    results = []
    peers = []
    posts = []
    for route, body in [("delta", {}), ("delta", {"afterSeq": -1}), ("bootstrap", {}), *((r, {"syncGroups": g}) for r in ("delta", "bootstrap") for g in ([], ["a"], ["c", "b", "a"])), ("bootstrap", {"models": ["bad"]}),
                        ("partial", {}), ("partial-batch", {}), ("mutate", {}), ("mutate", {"mutations": [{}]}),
                        ("query", {}), ("query", []), ("aggregate", {"spec": {"model": "bad"}}), ("explain", {"model": "bad"})]:
        text = json.dumps(body)
        for mime, data in [("application/json", text.encode()), ("application/x-syncbase-bin", compare("bin", root, text))]:
            posts.append((f"POST /sync/{route}?user=u&groups=a,b HTTP/1.1\r\nHost: x\r\nContent-Type: {mime}\r\n"
                          f"Accept: {mime}\r\nContent-Length: {len(data)}\r\n\r\n").encode() + data)
    # Probes up to 0.0.18 take no port and always use 19451.
    for exe, port in [(prior,19451), (current,19452)]:
        with serving(exe, port, root):
            with connect(port) as slow:
                slow.sendall(b"GET /health HTTP/1.1\r\nHost:")
                replies = [exchange(port, request + b" HTTP/1.1\r\nHost: x\r\n" + headers + b"\r\n") for request, headers in [
                    (b"GET /health", b""), (b"GET /bad", b""), (b"OPTIONS /sync/query", b""),
                    (b"GET /sync/delta", b""), (b"GET /sync/delta?user=a&schemaVersion=0", b""),
                    (b"GET /sync/ws?user=u", b""),
                    (b"GET /sync/delta?user=u&groups=a,b&syncGroups=c,b", b""), (b"GET /sync/delta?user=u&groups=a,b&syncGroups=", b""),
                    (b"GET /sync/ws?user=u&groups=a,b", b"Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n")]]
                replies.extend(exchange(port, request) for request in posts)
                slow.sendall(b" x\r\n\r\n")
                assert b"200 OK" in slow.recv(1024)
            with connect(port) as bad:
                bad.sendall(b"GET / HTTP/1.1\r\ninvalid header\r\n\r\n")
                assert b"400" in bad.recv(1024)
            results.append(replies)
            peers.append(presence(port))
    if bench:
        with serving(prior, 19451, root), serving(current, 19452, root):
            times = paired([19451, 19452], lambda port: asyncio.run(bench_http(port)))
            print("health req/s prior current time-ratio", *(round(1e9/t) for t in times), round(times[1]/times[0], 2))
    assert peers[0] == peers[1], peers
    counts["ws"] += 2
    for a, b in zip(*results):
        assert a == b, (a,b)
        counts["http"] += 1
        if a[0] == 101:
            counts["ws"] += 8


def paired(targets, measure):
    # Alternate the first implementation on each trial, never load both at once.
    samples = collections.defaultdict(list)
    for trial in range(6):
        for target in targets if trial % 2 == 0 else reversed(targets):
            samples[target].append(measure(target))
    return [statistics.median(samples[t]) for t in targets]


def benchmark(root):
    data = event(1)
    wire = root / "bench-wire"
    wire.write_bytes(compare("bin", root, data))
    for op, n in [("append",10000), ("sync",100), ("json",10000), ("wire",10000)]:
        path = wire if op == "wire" else root / op
        times = paired([prior,current], lambda exe: invoke(exe,op,path,data,n))
        print(op, "ns/op prior current ratio", *(round(t,2) for t in times), round(times[1]/times[0],2))


with tempfile.TemporaryDirectory() as temp:
    root = Path(temp)
    bench = "--bench" in sys.argv
    stores(root)
    routes(root)
    tokens(root)
    codecs(root)
    if bench:
        benchmark(root)
    network(root, bench)
    print("PASS", dict(counts))
