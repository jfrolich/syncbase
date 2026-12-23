"""Run in blood/: python compare/workspace.py BLOOD_SERVER RUST_SERVER [--bench]."""
import collections
import concurrent.futures
import contextlib
import http.client
import json
import os
from pathlib import Path
import random
import re
import select
import subprocess
import sys
import tempfile
import time


blood, rust = sys.argv[1:3]
counts = collections.Counter()
rng = random.Random(64001)
sync = Path('../crates/syncbase-server/tests/sync.rs').read_text()
schema = re.search(r'const SCHEMA: &str = r#"(.*?)"#;', sync, re.S)[1]


@contextlib.contextmanager
def running(exe, directory, *args):
    path = directory.parent / 'schema.json'
    path.write_text(schema)
    p = subprocess.Popen([exe, '--schema', path, '--dev-auth', '--data-dir', directory, *args],
                         stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        assert select.select([p.stdout], [], [], 8)[0], 'startup timeout'
        line = p.stdout.readline()
        assert line.startswith(b'listening http://127.0.0.1:'), (exe, line)
        yield p, int(line.rsplit(b':', 1)[1])
    finally:
        if p.poll() is None:
            p.terminate()
        try:
            _, err = p.communicate(timeout=8)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()
            raise
        assert not err and p.returncode in (0, -9), (exe, p.returncode, err[:1500])


def call(port, route, body=None, groups='a,b', workspace='default', conn=None):
    c = conn or http.client.HTTPConnection('127.0.0.1', port, timeout=8)
    try:
        c.request('POST', route if route.startswith('/') else '/sync/' + route,
                  json.dumps(body or {}), {'x-user': 'client', 'x-groups': groups,
                                          'x-workspace': workspace, 'content-type': 'application/json'})
        r = c.getresponse()
        raw = r.read()
        assert r.status == 200, (route, r.status, raw[:500])
        return json.loads(raw)
    finally:
        if not conn:
            c.close()


def mutation(cid, key, action='put', groups=None):
    op = dict(op=action, model='Team', id=key)
    if action != 'delete':
        op['fields'] = dict(name='team ' + key)
    if groups is not None:
        op['syncGroups'] = groups
    return dict(clientEventId=cid, op=op)


def contract(exe, d):
    results = []
    with running(exe, d, '--delta-retain', '1') as (p, port):
        def request(route, *a, **kw):
            r = call(port, route, *a, **kw)
            results.append(r)
            return r

        def write(*m, groups='a,b'):
            return request('mutate', dict(mutations=list(m)), groups)

        first = mutation('1', 'a', groups=['a'])
        assert write(first, mutation('2', 'b', groups=['b']))['headSeq'] == 2
        assert write(first)['ackedClientEventIds'] == ['1']
        assert write(mutation('3', 'a', 'patch'), groups='b')['rejected']
        assert write(mutation('4', 'a', 'patch', ['b']))['events'][0]['op']['op'] == 'put'
        assert request('delta', groups='a')['evictedKeys'] == [dict(model='Team', id='a')]
        assert request('delta', {'limit': 1})['hasMore']
        assert request('bootstrap', groups='a')['rows'] == []
        assert write(mutation('5', 'b', 'delete'))['headSeq'] == 4
        assert write(mutation('6', 'b', 'patch'))['rejected']
        assert write(mutation('7', 'b', groups=['b']))['headSeq'] == 5
        p.stdin.write(b'describe\n')
        p.stdin.flush()
        assert select.select([p.stdout], [], [], 5)[0]
        results.append(p.stdout.readline())
        # Rust describes a HashMap in arbitrary order: open the second
        # workspace only after comparing the exact single-workspace line.
        assert request('bootstrap', workspace='../other')['rows'] == []
        assert request('/_admin/flush')['result'] == 'ok'
        assert request('/_admin/settle')['result'] == 'ok'
        assert request('delta')['rebootstrapRequired']
        assert len(request('bootstrap')['rows']) == 2
    return results


def put(port, i, c=None):
    key = str(i)
    r = call(port, 'mutate', dict(mutations=[mutation(key, key, groups=['a'])]), conn=c)
    assert not r['rejected'] and len(r['events']) == 1, r
    return key, r['events'][0]['seq']


def ids(port):
    rows = call(port, 'bootstrap')['rows']
    keys = {r['key']['id'] for r in rows}
    assert len(rows) == len(keys)
    return keys


def chaos(directory):
    confirmed = {}
    old = set()
    for epoch, exe in enumerate([blood, rust, blood, blood, rust, blood]):
        with running(exe, directory, '--flush-rows', '16', '--compact-l0', '2') as (p, port):
            before = ids(port)
            assert old <= before and confirmed.keys() <= before, ('lost on reopen', confirmed.keys()-before)
            old = before
            counts['reopened'] += 1
            if epoch == 5:
                break
            actions = [rng.choice(['bootstrap', '/_admin/flush', '/_admin/settle', 'delta']) for _ in range(9)]
            kill_after = rng.randrange(36, 68)
            with concurrent.futures.ThreadPoolExecutor(12) as clients:
                tasks = []
                for i in range(96):
                    if i % 11 == 0:
                        tasks.append(clients.submit(call, port, actions.pop()))
                    tasks.append(clients.submit(put, port, epoch*1000+i))
                for i, t in enumerate(concurrent.futures.as_completed(tasks)):
                    if i == kill_after:
                        p.kill()
                        p.wait()
                        counts['kills'] += 1
                    try:
                        value = t.result()
                    except (OSError, http.client.HTTPException):
                        assert i >= kill_after
                        continue
                    if isinstance(value, tuple):
                        key, seq = value
                        assert seq not in confirmed.values(), ('duplicate seq', seq)
                        confirmed[key] = seq
                    elif 'events' in value:
                        seqs = [e['seq'] for e in value['events']]
                        assert seqs == sorted(set(seqs))
    counts['durable'] = len(confirmed)


with tempfile.TemporaryDirectory(dir=os.environ['TMPDIR']) as tmp:
    root = Path(tmp)
    a = contract(blood, root/'blood')
    b = contract(rust, root/'rust')
    for i, (left, right) in enumerate(zip(a, b, strict=True)):
        assert left == right, (i, left, right)
        counts['contract'] += 1
    for exe, d in [(rust, 'blood'), (blood, 'rust')]:
        with running(exe, root/d) as (_, port):
            assert ids(port) == {'a', 'b'}
            counts['cross_read'] += 1
    chaos(root/'chaos')
    print('PASS', dict(counts))
