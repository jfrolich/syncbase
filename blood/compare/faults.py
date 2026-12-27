"""Run in blood/: python compare/faults.py BLOOD_SERVER RUST_SERVER [CASE...].
What hostile, unlucky or slow clients must not be able to do. Each case runs on both servers.
"""
import base64
import concurrent.futures
import hmac
import http.client
import json
import os
from pathlib import Path
import re
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time

from rows import path as route_path, with_names, with_rids

sys.argv, wanted = sys.argv[:3], sys.argv[3:]
PROBE = str(Path(sys.argv[2]).with_name('syncbase-server-probe'))
SCHEMA = re.search(r'const SCHEMA: &str = r#"(.*?)"#;', Path('../crates/syncbase-server/tests/sync.rs').read_text(), re.S)[1]


class Server:
    def __init__(self, exe, directory, *args, descriptor=SCHEMA, env=None, auth=('--dev-auth',)):
        self.exe, self.directory = exe, Path(directory)
        # Whether it may tell of errors on standard error, as Rust does.
        self.reports = False
        path = self.directory.parent/(self.directory.name+'.schema.json')
        path.write_text(descriptor)
        self.p = subprocess.Popen([exe, '--schema', path, *auth, '--data-dir', directory, *args],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env)
        line = self.p.stdout.readline()
        assert line.startswith(b'listening '), (line, self.p.stderr.read())
        self.port = int(line.rsplit(b':', 1)[1])

    def __enter__(self):
        return self

    def __exit__(self, *failure):
        if self.p.poll() is None:
            self.p.terminate()
        try:
            _, err = self.p.communicate(timeout=20)
        except subprocess.TimeoutExpired:
            self.p.kill()
            self.p.wait()
            raise
        if not failure[0]:
            assert self.p.returncode in (0, -9) and (not err or self.reports), (self.p.returncode, err[:2000])

    def kill(self):
        self.p.kill()
        self.p.wait()

    def raw(self, route, body, kind='application/json', groups='a,b', workspace='default', timeout=10, method='POST'):
        c = http.client.HTTPConnection('127.0.0.1', self.port, timeout=timeout)
        try:
            c.request(method, route if route.startswith('/') else '/sync/'+route_path(route), body,
                      {'x-user': 'u', 'x-groups': groups, 'x-workspace': workspace, 'content-type': kind})
            r = c.getresponse()
            return r.status, r.read()
        finally:
            c.close()

    def call(self, route, body=None, **kw):
        status, raw = self.raw(route, json.dumps(with_rids(body or {})), **kw)
        assert status == 200, (route, status, raw[:300])
        return with_names(json.loads(raw))

    def put(self, key, workspace='default', **fields):
        op = dict(op='put', model='Team', id=key, fields=dict(name='team '+key, **fields), syncGroups=['a'])
        r = self.call('mutate', dict(mutations=[dict(clientEventId='e'+key, op=op)]), workspace=workspace)
        assert not r['rejected'], r
        return r['headSeq']

    def ids(self, workspace='default'):
        return {r['key']['id'] for r in self.call('bootstrap', workspace=workspace)['rows']}

    def describe(self, workspace='default'):
        return json.loads(self.raw('/_admin/describe', None, method='GET', workspace=workspace)[1])['result']


class Peer:
    """A WebSocket client."""
    def __init__(self, server, name='w', after=0, groups='a', timeout=10, rcvbuf=None):
        self.s = socket.socket()
        if rcvbuf:
            self.s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
        self.s.settimeout(timeout)
        self.s.connect(('127.0.0.1', server.port))
        self.f = self.s.makefile('rb')
        self.s.sendall(f'GET /sync/ws?user={name}&clientId=c{name}&groups={groups}&lastSeq={after} HTTP/1.1\r\nHost: x\r\n'
                       'Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n'
                       'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n'.encode())
        assert self.f.readline().split()[1] == b'101'
        while self.f.readline().strip():
            pass

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.f.close()
        self.s.close()

    def frame(self, raw, op=1, fin=True):
        n = len(raw)
        size = bytes([128+n]) if n < 126 else b'\xfe'+n.to_bytes(2, 'big') if n < 65536 else b'\xff'+n.to_bytes(8, 'big')
        self.s.sendall(bytes([(128 if fin else 0)+op])+size+bytes(4)+raw)

    def send(self, **msg):
        self.frame(json.dumps(with_rids(msg)).encode())

    def send_at_once(self, *msgs):
        """In one write, for a server that may close the connection after the first."""
        raw = [json.dumps(with_rids(m)).encode() for m in msgs]
        self.s.sendall(b''.join(b'\x81\xfe'+len(b).to_bytes(2, 'big')+bytes(4)+b for b in raw))

    def read(self):
        """The next frame as it is: its opcode, with the bit for a last frame, and its bytes."""
        head = self.f.read(2)
        if len(head) < 2:
            return None, b''
        op, n = head
        if n >= 126:
            n = int.from_bytes(self.f.read(2 if n == 126 else 8), 'big')
        return op, self.f.read(n)

    def recv(self):
        op, raw = self.read()
        if op is None:
            return None
        return dict(type='close') if op == 136 else dict(type='pong') if op == 138 else decoded(raw) if op == 130 else with_names(json.loads(raw))

    def until(self, kind):
        while (m := self.recv()) and m['type'] != kind:
            pass
        return m


def encoded(v):
    """In SBW1. The text of `v` must fit in an argument of a program."""
    return subprocess.check_output([PROBE, 'bin', '/tmp', json.dumps(with_rids(v)), '1'])


def decoded(raw):
    return with_names(json.loads(subprocess.check_output([PROBE, 'unwire', '/dev/stdin', '', '1'], input=raw)))


def text(s):
    return struct.pack('<I', len(s))+s


def wait(check, seconds=10):
    end = time.time()+seconds
    while not (x := check()):
        assert time.time() < end, 'timeout'
        time.sleep(.02)
    return x


CASES = {}


def expect(ok, what):
    assert ok, what
    return what


def case(f):
    CASES[f.__name__] = f
    return f


@case
def odd_values_do_not_stop_a_workspace(exe, d, probe):
    """Deep batches and values without a JSON form are refused or stored; other writes go on."""
    with Server(exe, d) as s:
        s.put('1')
        answers = []
        for depth in (20, 60, 100, 120):
            op = dict(op='put', model='Team', id='deep', fields=dict(name='x'), syncGroups=['a'])
            for _ in range(depth):
                op = dict(op='batch', model='Team', id='deep', ops=[op])
            status, raw = s.raw('mutate', json.dumps(with_rids(dict(mutations=[dict(clientEventId=f'deep{depth}', op=op)]))))
            b = json.loads(raw)
            answers.append((depth, status, len(b.get('events', [])), len(b.get('rejected', []))))
        # NaN and infinity only exist in SBW1: patch the bytes of 1.5.
        for name, bits in [('nan', b'\0\0\0\0\0\0\xf8\x7f'), ('inf', b'\0\0\0\0\0\0\xf0\x7f')]:
            op = dict(op='put', model='Issue', id=name, fields=dict(priority=1.5, title='t'), syncGroups=['a'])
            raw = subprocess.check_output([probe, 'bin', '/tmp', json.dumps(with_rids(dict(mutations=[dict(clientEventId=name, op=op)]))), '1'])
            assert raw.count(struct.pack('<d', 1.5)) == 1
            status, _ = s.raw('mutate', raw.replace(struct.pack('<d', 1.5), bits), 'application/x-syncbase-bin')
            answers.append((name, status))
        s.put('2')
        assert s.ids() >= {'1', '2'}
        rows = {h['id'] for h in s.call('query', dict(model='Issue'))['hits']}
        s.kill()
    with Server(exe, d) as s:
        assert s.ids() >= {'1', '2'}
        s.put('3')
        assert {h['id'] for h in s.call('query', dict(model='Issue'))['hits']} == rows
        s.call('/_admin/flush')
        assert {h['id'] for h in s.call('query', dict(model='Issue'))['hits']} == rows
    return answers, sorted(rows)


@case
def files_of_compacted_segments_go(exe, d, probe):
    with Server(exe, d, '--flush-rows', '8', '--compact-l0', '2') as s:
        for i in range(120):
            s.put(str(i))
        assert s.call('/_admin/settle')['result'] == 'ok'
        live = sum(int(n) for n in re.findall(r'L\d+: (\d+)', s.describe()))
        objects = d/'ws-default'/'objects'
        def few():
            return len([p for p in objects.iterdir() if 'idx' not in p.name and 'index' not in p.name]) <= live+1
        wait(few, 5)
    return 'ok'


@case
def jobs_go_on_under_steady_writes(exe, d, probe):
    """Commits without a pause must not keep the memtable from being flushed."""
    with Server(exe, d, '--flush-rows', '64') as s:
        stop = time.time()+3
        def work(c):
            n = 0
            conn = http.client.HTTPConnection('127.0.0.1', s.port, timeout=20)
            while time.time() < stop:
                op = dict(op='put', model='Team', id=f'{c}-{n}', fields=dict(name='x'), syncGroups=['a'])
                conn.request('POST', '/sync/mutate', json.dumps(with_rids(dict(mutations=[dict(clientEventId=f'{c}-{n}', op=op)]))),
                             {'x-user': 'u', 'x-groups': 'a', 'content-type': 'application/json'})
                r = conn.getresponse()
                r.read()
                assert r.status == 200, r.status
                n += 1
            return n
        with concurrent.futures.ThreadPoolExecutor(16) as pool:
            tasks = [pool.submit(work, c) for c in range(16)]
            time.sleep(1.5)
            most = 0
            while time.time() < stop-.1:
                most = max(most, int(s.describe().split()[0]))
                time.sleep(.05)
            total = sum(t.result() for t in tasks)
        assert most < total/3, f'{most} of {total} rows unflushed under load'
    return 'ok'


@case
def jobs_start_after_a_reopen(exe, d, probe):
    with Server(exe, d, '--flush-rows', '1000') as s:
        for i in range(40):
            s.put(str(i))
        s.kill()
    with Server(exe, d, '--flush-rows', '16') as s:
        assert len(s.ids()) == 40
        wait(lambda: s.describe().startswith('0 unflushed'), 5)
    return 'ok'


@case
def flush_ends_under_steady_writes(exe, d, probe):
    with Server(exe, d) as s:
        stop = threading.Event()
        def work(c):
            n = 0
            while not stop.is_set():
                s.put(f'{c}-{n}')
                n += 1
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            tasks = [pool.submit(work, c) for c in range(8)]
            time.sleep(.3)
            try:
                for _ in range(3):
                    assert s.call('/_admin/flush', timeout=4)['result'] == 'ok'
            finally:
                stop.set()
            for t in tasks:
                t.result()
    return 'ok'


@case
def many_clients_at_once_are_served(exe, d, probe):
    """More requests in flight than any pool has threads."""
    with Server(exe, d) as s:
        with concurrent.futures.ThreadPoolExecutor(200) as pool:
            heads = list(pool.map(lambda i: s.put(str(i)), range(600)))
        assert sorted(heads)[-1] == 600 and len(s.ids()) == 600
    return 'ok'


@case
def a_connection_misses_nothing_while_it_joins(exe, d, probe):
    """Every commit reaches a new connection live, or in its catch-up to the head that it is told."""
    with Server(exe, d) as s:
        stop = threading.Event()
        def work(c):
            n = 0
            while not stop.is_set():
                s.put(f'{c}-{n}')
                n += 1
        lost = 0
        with concurrent.futures.ThreadPoolExecutor(6) as pool:
            tasks = [pool.submit(work, c) for c in range(4)]
            try:
                for i in range(150):
                    # A client that comes back with the head it has just heard of.
                    after = s.call('delta', dict(lastSeq=1 << 50))['headSeq']
                    with Peer(s, after=after) as p:
                        p.send(type='hello', subscriptions=[], lastSeq=after, schemaVersion=1)
                        # The catch-up covers what comes before the answer.
                        head = p.until('hello_ack')
                        assert head['headSeq'] >= after, head
                        cursor = head['headSeq']
                        seen = {e['seq'] for e in s.call('delta?through=%7B%22headSeq%22:'+str(cursor)+'%7D', dict(lastSeq=after))['events']}
                        gap = False
                        for _ in range(3):
                            m = p.recv()
                            assert m['type'] == 'delta'
                            b = m['batch']
                            gap = gap or b['prevSeq'] > cursor
                            seen |= {e['seq'] for e in b['events']}
                            cursor = max(cursor, b['headSeq'])
                        if gap or seen != set(range(after+1, cursor+1)):
                            lost += 1
            finally:
                stop.set()
            for t in tasks:
                t.result()
    return expect(lost == 0, f'{lost} of 150 lost')


@case
def a_row_that_moves_to_a_client_comes_whole(exe, d, probe):
    """Also when the event comes from the log: a patch alone would leave the client a part of the row."""
    def change(s, kind, key, groups, **fields):
        op = dict(op=kind, model='Issue', id=key, fields=fields, syncGroups=groups)
        return dict(clientEventId=f'{kind}{key}{groups}', op=op)
    with Server(exe, d) as s:
        s.call('mutate', dict(mutations=[change(s, 'put', 'i', ['b'], title='one', priority=1)]))
        s.call('mutate', dict(mutations=[change(s, 'patch', 'i', ['a'], priority=2)]))
        s.kill()
    with Server(exe, d) as s:
        r = s.call('delta', dict(lastSeq=1), groups='a')
        fields = r['events'][0]['op']['fields']
        assert not s.call('delta', dict(lastSeq=1), groups='b')['events']
    return expect(fields == dict(title='one', priority=2), fields)


@case
def a_row_that_comes_back_is_not_evicted(exe, d, probe):
    """One commit takes two rows from a client and brings one of them back. The client hears of both
    in one frame, or it could break off between them and never hear of the second."""
    with Server(exe, d) as s:
        def move(key, group, n):
            return dict(clientEventId=f'{key}{n}', op=dict(op='put', model='Team', id=key, fields=dict(name=f'{n}'), syncGroups=[group]))
        s.call('mutate', dict(mutations=[move('x', 'a', 1), move('y', 'a', 2)]))
        with Peer(s, after=2) as p:
            p.send(type='hello', subscriptions=[], lastSeq=2, schemaVersion=1, ackId=1)
            p.until('hello_ack')
            s.call('mutate', dict(mutations=[move('x', 'b', 3), move('x', 'a', 4), move('y', 'b', 5)]))
            batch = p.recv()['batch']
            assert [e['seq'] for e in batch['events']] == [4]
            live = [(k['id'], k['seq']) for k in batch.get('evictedKeys') or []]
        # The same to a client that catches up, whichever events its pages end with.
        later = [[(k['id'], k['seq']) for k in s.call('delta', dict(lastSeq=2, **more), groups='a').get('evictedKeys') or []] for more in ({}, dict(limit=1))]
    return expect(live == [('y', 5)] and later == [[('y', 5)], []], (live, later))


@case
def reads_show_no_commit_that_can_be_lost(exe, d, probe):
    """A head that a client got from a read is in the log: `/sync/delta` knows it too."""
    with Server(exe, d) as s:
        stop = threading.Event()
        def work(c):
            n = 0
            while not stop.is_set():
                # The same rows again, so that the bootstraps do not grow with the time they take.
                op = dict(op='put', model='Team', id=f'{c}-{n % 200}', fields=dict(name=str(n)), syncGroups=['a'])
                s.call('mutate', dict(mutations=[dict(clientEventId=f'e{c}-{n}', op=op)]))
                n += 1
        early = 0
        reads = [('bootstrap', None), ('query', dict(model='Team', limit=1)), ('partial?model=Team&index=id&value=0-0', None)]
        with concurrent.futures.ThreadPoolExecutor(6) as pool:
            tasks = [pool.submit(work, c) for c in range(4)]
            for i in range(300):
                r = s.call(*reads[i % 3])
                early += s.call('delta', dict(lastSeq=1 << 50))['headSeq'] < r.get('headSeq', r.get('firstSeq'))
            stop.set()
            for t in tasks:
                t.result()
    return expect(early == 0, f'{early} of 300 too early')


@case
def a_slow_disk_does_not_stop_the_sockets(exe, d, probe):
    """Pings are answered while mutations of other sockets wait for the disk."""
    with Server(exe, d) as s:
        with Peer(s, 'a') as a, Peer(s, 'b', groups='z') as b:
            n = 300
            for i in range(n):
                op = dict(op='put', model='Team', id=str(i), fields=dict(name='x'*2000), syncGroups=['a'])
                a.send(type='mutate', id=i, mutations=[dict(clientEventId=str(i), op=op)])
            waits = []
            for i in range(50):
                t = time.perf_counter()
                b.send(type='ping', id=i)
                assert b.until('pong')['id'] == i
                waits.append(time.perf_counter()-t)
            got = set()
            while len(got) < n:
                m = a.recv()
                if m['type'] == 'result':
                    got.add(m['id'])
    p90 = round(sorted(waits)[45]*1000, 1)
    return expect(p90 < 50, p90)


@case
def a_user_with_a_bad_group_name_is_nobody(exe, d, probe):
    """Lists of groups are joined with commas, so a name has none and is not empty."""
    answers = []
    with Server(exe, d) as s:
        for groups in ['a,,b', 'a,', ',', 'a, b ', '']:
            answers.append(s.raw('bootstrap', '{}', groups=groups)[0])
            answers.append(s.raw(f'ws?user=u&groups={groups.replace(" ", "%20")}', None, method='GET')[0])
    return expect(answers == [401]*6 + [200, 400]*2, answers)


@case
def bodies_without_a_token_are_not_read(exe, d, probe):
    s = Server(exe, d)
    with s:
        with socket.create_connection(('127.0.0.1', s.port), timeout=5) as c:
            c.sendall(b'POST /sync/mutate HTTP/1.1\r\nHost: x\r\nContent-Length: 60000000\r\n\r\n')
            c.settimeout(3)
            try:
                got = c.recv(100).split(b'\r\n')[0].decode()
            except TimeoutError:
                got = 'waits for the body'
            return expect('401' in got, got)


@case
def a_handshake_needs_a_key_of_16_bytes(exe, d, probe):
    answers = []
    with Server(exe, d) as s:
        for key in ['dGhlIHNhbXBsZSBub25jZQ==', '', 'x', 'dGhlIHNhbXBsZSBub25jZQ', 'dGhlIHNhbXBsZSBub25j', 'dGhlIHNhbXBsZSBub25jZSE=']:
            with socket.create_connection(('127.0.0.1', s.port), timeout=5) as c:
                c.sendall(b'GET /sync/ws?user=u HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n'
                          b'Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: '+key.encode()+b'\r\n\r\n')
                answers.append(int(c.recv(100).split()[1]))
    return expect(answers == [101, 400, 400, 400, 400, 400], answers)


@case
def a_handshake_of_another_version_is_told_the_version_there_is(exe, d, probe):
    answers = []
    with Server(exe, d) as s:
        for version in ['8', '14', None, '13']:
            with socket.create_connection(('127.0.0.1', s.port), timeout=5) as c:
                line = '' if version is None else f'Sec-WebSocket-Version: {version}\r\n'
                c.sendall(('GET /sync/ws?user=u HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n'
                           f'{line}Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n').encode())
                head = b''
                while b'\r\n\r\n' not in head:
                    more = c.recv(1000)
                    if not more: break
                    head += more
                lines = head.lower().split(b'\r\n')
                answers.append((int(head.split()[1]), all(h in lines for h in [b'sec-websocket-version: 13', b'upgrade: websocket', b'connection: upgrade'])))
    return expect(answers == [(426, True)]*3 + [(101, False)], answers)


@case
def a_token_is_for_the_user_that_the_request_names(exe, d, probe):
    """By `user` in the query, or else by `x-user`, which is percent-encoded UTF-8."""
    def part(raw): return base64.urlsafe_b64encode(raw).rstrip(b'=')
    name = 'zoë %/'
    data = part(b'{"alg":"HS256"}')+b'.'+part(json.dumps(dict(sub=name, workspaceId='w', syncGroups=[])).encode())
    token = (data+b'.'+part(hmac.digest(b's', data, 'sha256'))).decode()
    quoted = 'zo%C3%AB%20%25/'
    def status(s, header, query, ws):
        c = http.client.HTTPConnection('127.0.0.1', s.port, timeout=10)
        path = '/sync/'+('ws' if ws else 'bootstrap')+'?token='+token+('' if query is None else '&user='+query)
        c.putrequest('GET', path)
        if header is not None: c.putheader('x-user', header)
        if ws:
            for h in [('connection', 'Upgrade'), ('upgrade', 'websocket'), ('sec-websocket-version', '13'), ('sec-websocket-key', 'AAAAAAAAAAAAAAAAAAAAAA==')]: c.putheader(*h)
        c.endheaders()
        got = c.getresponse().status
        c.close()
        return got
    good = [(None, None), (quoted, None), ('zo%c3%ab %25%2f', None), (None, quoted), ('other', quoted), ('%', quoted)]
    bad = [('other', None), ('', None), ('zo%C3%20%25/', None), ('zo%C3%AB%20%/', None), (name.encode(), None), (name.encode('latin-1'), None),
           (None, 'other'), (None, ''), (quoted, 'other')]
    with Server(exe, d, auth=('--jwt-secret', 's')) as s:
        answers = [[status(s, h, q, ws) for h, q in good+bad] for ws in (False, True)]
    return expect(answers == [[ok]*len(good)+[401]*len(bad) for ok in (200, 101)], answers)


@case
def after_a_write_that_failed_a_socket_commits_no_later_one(exe, d, probe):
    """Its client sends the failed one again, and an older value would win. A write with an id is answered instead."""
    def write(key, n): return [dict(clientEventId=n, op=dict(op='put', model='Team', id=key, fields=dict(name=n), syncGroups=['a']))]
    with Server(exe, d) as s:
        for i in range(20): s.put(str(i))
        assert s.call('/_admin/flush')['result'] == 'ok'
    # The rows of the segment cannot be read any more, so that a write of one fails and others do not.
    for f in (d/'ws-default'/'objects').iterdir():
        if f.name.startswith('seg'):
            b = bytearray(f.read_bytes())
            for i in range(8, len(b)//3): b[i] ^= 0x55
            f.write_bytes(b)
    out = []
    with Server(exe, d) as s:
        s.reports = True
        for name in ('w', 'x'):
            with Peer(s, name) as p:
                p.send(type='hello', lastSeq=20, subscriptions=[])
                p.until('hello_ack')
                asks = [dict(type='mutate', mutations=write(key, name+key)) for key in ('1', name+'2', name+'3')]
                if name == 'w':
                    # The next writes are there before the first has failed.
                    p.send_at_once(*asks)
                    op, raw = p.read()
                    out.append((op, int.from_bytes(raw[:2], 'big'), raw[2:].decode()))
                else:
                    for k, ask in enumerate(asks):
                        p.send(id=k, **ask)
                        while (m := p.recv())['type'] not in ('error', 'result'): pass
                        out.append((m['type'], m['id']))
        head = s.call('delta?lastSeq=9007199254740991')['headSeq']
    return expect(head == 22 and out == [(136, 1012, 'commit failed'), ('error', 0), ('result', 1), ('result', 2)], (head, out))


@case
def the_drivers_commands_need_dev_auth(exe, d, probe):
    """They ask for no token. On standard input they are always there."""
    with Server(exe, d, auth=('--jwt-secret', 's')) as s:
        answers = [s.raw(f'/_admin/{name}', None, method=method)[0] for method, name in [('POST', 'flush'), ('POST', 'settle'), ('GET', 'describe')]]
        s.p.stdin.write(b'describe\nflush\n')
        s.p.stdin.flush()
        said = [s.p.stdout.readline() for _ in range(2)]
    return expect(answers == [404]*3 and said == [b'describe workspace not loaded\n', b'flush ok\n'], (answers, said))


@case
def a_commit_repeated_after_a_flush_and_a_restart_is_known(exe, d, probe):
    """Whichever version wrote the ids: the log that had them is gone."""
    def send(s, key):
        op = dict(op='put', model='Team', id=key, fields=dict(name=key), syncGroups=['a'])
        r = s.call('mutate', dict(mutations=[dict(clientEventId='e'+key, op=op)]))
        return r['headSeq'], len(r['events']), r.get('ackedClientEventIds')
    others = [x for x in sys.argv[1:3] if x != exe]
    for n, x in enumerate([exe, *others, exe], 1):
        with Server(x, d) as s:
            for old in range(1, n):
                got = send(s, str(old))
                assert got == (n-1, 0, [f'e{old}']), (Path(x).name, n, old, got)
            assert send(s, str(n)) == (n, 1, None)
            assert s.call('/_admin/flush')['result'] == 'ok'
            assert not list((d/'ws-default'/'wal').iterdir())
            if n % 2:
                s.kill()
    return 'ok'


@case
def data_that_starts_over_has_another_id(exe, d, probe):
    """A client tells by it that its rows are of data that is gone, whatever the head is."""
    def ids(workspace='default'):
        with Peer(s, 'w&workspace='+workspace) as p:
            p.send(type='hello', subscriptions=[], lastSeq=0, schemaVersion=1)
            hello = p.until('hello_ack')['dataIds']
        assert s.call('bootstrap', workspace=workspace)['dataIds'] == hello and list(hello) == [''], hello
        return hello['']
    with Server(exe, d) as s:
        s.put('1')
        first, other = ids(), ids('other')
        s.kill()
    # Either server knows the data of the other.
    for again in sys.argv[1:3]:
        with Server(again, d) as s:
            assert (ids(), ids('other')) == (first, other)
    shutil.rmtree(d/'ws-default')
    with Server(exe, d) as s:
        s.put('1')
        return expect(ids() != first and ids('other') == other and re.fullmatch('[0-9a-f]{32}', first), (first, ids(), other, ids('other')))


@case
def ids_that_could_not_be_saved_go_with_the_next_flush(exe, d, probe):
    """The log has them until then."""
    with Server(exe, d) as s:
        s.put('1')
        assert s.call('/_admin/flush')['result'] == 'ok'
        ids, away = d/'ws-default'/'ids', d/'away'
        ids.rename(away)
        ids.write_text('')
        s.put('2')
        failed = s.call('/_admin/flush')['result']
        ids.unlink()
        away.rename(ids)
        s.put('3')
        after = s.call('/_admin/flush')['result']
        left = len(list((d/'ws-default'/'wal').iterdir()))
        s.kill()
        s.p.stderr.read()
    with Server(exe, d) as s:
        heads = [s.put(key) for key in '123']
    return expect(failed.startswith('error') and after == 'ok' and left == 0 and heads == [3]*3, (failed, after, left, heads))


@case
def a_batch_over_a_row_that_cannot_be_read_is_not_rejected(exe, d, probe):
    """A client drops an edit that is rejected, and tries again after a failure."""
    with Server(exe, d) as s:
        s.put('1')
        assert s.call('/_admin/flush')['result'] == 'ok'
    with Server(exe, d) as s:
        assert s.raw('/_admin/describe', None, method='GET')[0] == 200
        assert s.call('delta', dict(lastSeq=1))['headSeq'] == 1
        objects, away = d/'ws-default'/'objects', d/'away'
        op = dict(op='batch', model='Team', id='1', ops=[dict(op='patch', model='Team', id='1', fields=dict(name='new'))])
        body = json.dumps(with_rids(dict(mutations=[dict(clientEventId='batch', op=op)])))
        objects.rename(away)
        objects.mkdir()
        answers = [s.raw('mutate', body)]
        objects.rmdir()
        away.rename(objects)
        status, raw = s.raw('mutate', body)
        answers.append((status, len(json.loads(raw).get('events', []))))
        s.kill()
        s.p.stderr.read()
    return expect(answers == [(500, b'{"error":"storage error"}'), (200, 1)], answers)


@case
def malformed_frames_close_only_their_socket(exe, d, probe):
    answers = []
    with Server(exe, d) as s, Peer(s, 'ok') as ok:
        frames = [
            b'\x81\x05hello',                     # not masked
            b'\xf1\x80'+bytes(4),                 # reserved bits
            b'\x83\x80'+bytes(4),                 # an unknown opcode
            b'\x80\x80'+bytes(4),                 # a continuation of nothing
            b'\x09\x80'+bytes(4),                 # a fragmented ping
            b'\x89\xfe\x00\x7e'+bytes(4+126),     # a ping over 125 bytes
            b'\x81\xff'+b'\xff'*8+bytes(4),       # a length past 2^63
            b'\x81\xff'+(1 << 40).to_bytes(8, 'big')+bytes(4),
            b'\x01\x81'+bytes(4)+b'a'+b'\x81\x81'+bytes(4)+b'b',  # text inside a fragmented text
        ]
        for raw in frames:
            with Peer(s, 'bad', timeout=5) as p:
                p.s.sendall(raw)
                try:
                    m = p.recv()
                    while m and m['type'] == 'awareness':
                        m = p.recv()
                    answers.append(m is None or m['type'] == 'close')
                except (ConnectionResetError, TimeoutError) as e:
                    answers.append(isinstance(e, ConnectionResetError))
        ok.send(type='ping', id=1)
        assert ok.until('pong')['id'] == 1
    return answers


@case
def bad_messages_are_ignored(exe, d, probe):
    """Text that is no message, extreme numbers and wrong types leave the socket open."""
    with Server(exe, d) as s, Peer(s) as p:
        for raw in ['{', '[]', '1', '"x"', '{"type":1}', '['*5000, '{"type":"hello","lastSeq":1e308,"subscriptions":[1e308,-1e308,-1,4294967296,0.5,"a"]}',
                    '{"type":"subscribe","subscriptions":[-9223372036854775808,9223372036854775807]}',
                    '{"type":"hello","lastSeq":-5,"schemaVersion":1e300}', '{"type":"awareness","frame":{"payload":[1e308,-7,300]}}',
                    '{"type":"delta","lastSeq":-1}', '{"type":"delta","lastSeq":1e300,"limit":1e300}', '{"type":"mutate","mutations":7}',
                    '{"type":"query","spec":{"model":"Team","limit":1e300}}', '{"type":"query","spec":{"model":"Team","limit":-1}}']:
            p.frame(raw.encode())
        p.frame(b'\xff\xfe', op=2)
        p.send(type='ping', id='end')
        answers = []
        while (m := p.recv())['type'] != 'pong':
            answers.append((m['type'], m.get('status')))
    return answers


@case
def a_silent_reader_is_told_to_catch_up(exe, d, probe):
    """A socket that never reads costs bounded memory and later learns of the gap."""
    with Server(exe, d) as s, Peer(s, 'slow', rcvbuf=4096, timeout=20) as p:
        rss = lambda: int(re.search(r'VmRSS:\s+(\d+)', Path(f'/proc/{s.p.pid}/status').read_text())[1])//1024
        def push(base):
            for i in range(60):
                ops = [dict(clientEventId=f'{base}-{i}-{k}', op=dict(op='put', model='Team', id=f'{k}', fields=dict(name='y'*20000), syncGroups=['a'])) for k in range(20)]
                s.call('mutate', dict(mutations=ops))
        push('a')
        first = rss()
        push('b')
        push('c')
        grown = rss()-first
        s.put('last')
        cursor, gap = 0, False
        while cursor < 3601:
            b = p.recv()
            if b['type'] != 'delta':
                continue
            b = b['batch']
            if b['prevSeq'] > cursor:
                gap = True
                cursor = b['prevSeq']
            cursor = max(cursor, b['headSeq'])
    return 'gap' if gap else 'all', 'memory bounded' if grown < 150 else f'{grown} MB'


@case
def shutdown_answers_what_it_took(exe, d, probe):
    """Every acknowledged write is there after a SIGTERM under load, and it ends soon."""
    acked = set()
    s = Server(exe, d)
    with s, Peer(s, 'open'):
        def work(c):
            for n in range(100000):
                try:
                    s.put(f'{c}-{n}')
                except (OSError, http.client.HTTPException, AssertionError):
                    return
                acked.add(f'{c}-{n}')
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            tasks = [pool.submit(work, c) for c in range(8)]
            time.sleep(.5)
            t = time.time()
            s.p.terminate()
            code = s.p.wait(15)
            took = time.time()-t
            for x in tasks:
                x.result()
        assert code == 0
    with Server(exe, d) as s:
        assert acked <= s.ids(), acked-s.ids()
    return 'ok' if took < 8 else took


@case
def workspaces_do_not_wait_for_each_other(exe, d, probe):
    """A long scan of one workspace leaves another's point reads fast."""
    with Server(exe, d) as s:
        for b in range(10):
            ops = [dict(clientEventId=f'{b}-{k}', op=dict(op='put', model='Team', id=f'{b}-{k}', fields=dict(name=f'n{k} '*20), syncGroups=['a'])) for k in range(4000)]
            s.call('mutate', dict(mutations=ops), workspace='big')
        s.put('1', workspace='small')
        stop = threading.Event()
        def scan():
            while not stop.is_set():
                s.raw('bootstrap', '{}', workspace='big', timeout=60)
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            tasks = [pool.submit(scan) for _ in range(2)]
            time.sleep(.3)
            waits = []
            for _ in range(60):
                t = time.perf_counter()
                s.call('partial?model=Team&index=id&value=1', workspace='small', timeout=60)
                waits.append(time.perf_counter()-t)
            stop.set()
            for t in tasks:
                t.result()
    p90 = round(sorted(waits)[54]*1000, 1)
    return expect(p90 < 50, p90)


if __name__ == '__main__':
    failed = 0
    with tempfile.TemporaryDirectory(dir=os.environ.get('TMPDIR')) as tmp:
        for name, f in CASES.items():
            if wanted and name not in wanted:
                continue
            for label, exe in [('rust', sys.argv[2]), ('blood', sys.argv[1])]:
                t = time.time()
                try:
                    out = f(exe, Path(tmp)/f'{label}-{name}', PROBE)
                except Exception as e:
                    failed += 1
                    out = f'FAILED {type(e).__name__}: {str(e)[:300]}'
                print(f'{name}: {label}: {out} ({time.time()-t:.1f} s)', flush=True)
    print('PASS' if not failed else f'{failed} FAILED')
    sys.exit(bool(failed))
