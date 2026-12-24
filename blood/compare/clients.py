"""Run in blood/: python compare/clients.py BLOOD_SERVER RUST_SERVER [--seconds N] [--seed N] [--only blood|rust].
Random clients write, read and listen while the server is killed at random moments, and either
version opens the directory again. Each writer knows what its rows must hold, each listener keeps
a copy of the rows it may see, and every number the server gave to a commit is remembered.
"""
import argparse
import collections
import http.client
import json
import os
from pathlib import Path
import random
import shutil
import signal
import socket
import sys
import tempfile
import threading
import time
import traceback

parser = argparse.ArgumentParser()
parser.add_argument('blood')
parser.add_argument('rust')
parser.add_argument('--seconds', type=float, default=60)
parser.add_argument('--seed', type=int, default=1)
parser.add_argument('--only', choices=['blood', 'rust'])
parser.add_argument('--slow', type=float, default=1, help='longer waits, for a server with a checker')
opts = parser.parse_args()
sys.argv = sys.argv[:1]+[opts.blood, opts.rust]
from faults import Peer, Server  # noqa: E402

GONE = (OSError, IndexError, http.client.HTTPException, AssertionError, ValueError)
SPACES = ['w0', 'w1', 'w2']
GROUPS = 'abc'
counts = collections.Counter()
errors = []
lock = threading.Lock()
numbers = {}  # (workspace, seq) -> client event id, over every restart
commits = {}  # (workspace, client event id) -> seqs


class Wrong(Exception):
    """The server broke a promise."""


def check(ok, *what):
    if not ok:
        raise Wrong(' '.join(map(str, what)))


def note(space, events):
    with lock:
        for e in events:
            old = numbers.setdefault((space, e['seq']), e['clientEventId'])
            check(old == e['clientEventId'], space, 'seq', e['seq'], 'was', old, 'and is', e['clientEventId'])
            commits.setdefault((space, e['clientEventId']), set()).add(e['seq'])


class Fragment(Exception):
    """Rust sent a part of a row that this listener never had, or took one that it should keep."""


class Now:
    """The server that runs at the moment."""
    server = None
    stop = threading.Event()   # the run is over
    quiet = threading.Event()  # writers pause
    paused = 0


def row_of(r):
    return {k: v['value'] for k, v in r['fields'].items()}, sorted(r['syncGroups'])


def live(rows):
    return {(r['key']['model'], r['key']['id']): row_of(r['row']) for r in rows if r['row']['deletedAt'] is None}


class Writer(threading.Thread):
    def __init__(self, n, rng):
        super().__init__(daemon=True)
        self.n, self.rng, self.space, self.ws = n, rng, SPACES[n % len(SPACES)], n % 3 == 2
        self.rows = {}   # key -> (fields, groups), or None once deleted
        self.count, self.server, self.conn = 0, None, None
        self.over = set()  # commits sent to more than one server

    def close(self):
        if self.conn:
            self.conn.__exit__() if self.ws else self.conn.close()
        self.conn = None

    def call(self, route, body, timeout=20):
        if self.server is not Now.server:
            self.close()
            self.server = Now.server
        if self.ws and route == 'mutate':
            if not self.conn:
                self.conn = WsWriter(self.server, self.n, self.space)
            self.conn.send(type='mutate', id=self.count, **body)
            while True:
                m = self.conn.recv()
                if not m:
                    raise OSError('closed')
                if m['type'] in ('result', 'error') and m.get('id') == self.count:
                    if m['type'] == 'error' and m['status'] == 500 and self.server.stopping:
                        raise OSError('stopping')
                    check(m['type'] == 'result', m)
                    return m['result']
        c = http.client.HTTPConnection('127.0.0.1', self.server.port, timeout=timeout*opts.slow) if self.ws or not self.conn else self.conn
        if not self.ws:
            self.conn = c
        try:
            c.request('POST', '/sync/'+route, json.dumps(body), {
                'x-user': f'u{self.n}', 'x-groups': 'a,b,c', 'x-workspace': self.space, 'content-type': 'application/json'})
            if route == 'mutate' and self.rng.random() < .01:
                counts['answers not read'] += 1
                self.close()
                raise OSError('gave up')
            r = c.getresponse()
            raw = r.read()
        finally:
            if self.ws:
                c.close()
        if r.status == 500 and self.server.p.poll() is None and not self.server.stopping:
            raise Wrong(route, r.status, raw[:300])
        if r.status != 200:
            raise OSError(r.status)
        return json.loads(raw)

    def commit(self, mutations):
        """Until the server says what became of it: over kills, a retry has the same id."""
        tries, servers = 0, set()
        while not Now.stop.is_set():
            self.count += 1
            try:
                r = self.call('mutate', dict(mutations=mutations))
            except GONE:
                tries += 1
                self.close()
                time.sleep(.05)
                servers.add(self.server)
                continue
            if servers-{self.server}:
                self.over.update(m['clientEventId'] for m in mutations)
            counts['commits'] += 1
            counts['retries'] += tries > 0
            counts['retries known'] += bool(tries and r.get('ackedClientEventIds'))
            note(self.space, r['events'])
            return r
        return None

    def change(self):
        shared = self.rng.random() < .2
        out, after = [], {}
        for _ in range(self.rng.choice([1, 1, 1, 2, 5])):
            model = self.rng.choice(['Team', 'Issue'])
            key = (model, ('shared' if shared else f'{self.n}')+f'-{self.rng.randrange(12)}')
            old = after.get(key, self.rows.get(key))
            fresh = key not in self.rows and key not in after
            self.count += 1
            cid = f'{self.n}-{self.count}'
            op = dict(model=model, id=key[1])
            text = f'{cid} '+'x'*self.rng.choice([0, 10, 300])
            fields = dict(name=text) if model == 'Team' else dict(
                title=text, teamId=f't{self.n}', status=self.rng.choice(['open', 'done']), priority=self.rng.randrange(100))
            public = hash(key[1][-1]) % 5 == 0  # these never have groups
            groups = [] if public else sorted(self.rng.sample(GROUPS, self.rng.choice([1, 1, 2])))
            kind = self.rng.random()
            if (old or shared) and kind < .15:
                op.update(op='delete')
                after[key] = None
            elif (old or shared and not fresh) and kind < .5:
                some = {k: v for k, v in fields.items() if k != 'teamId' and self.rng.random() < .7}
                op.update(op='patch', fields=some)
                if groups and self.rng.random() < .5:
                    op['syncGroups'] = groups
                    counts['groups changed'] += 1
                elif old:
                    groups = old[1]
                after[key] = ({**(old[0] if old else {}), **some}, groups)
            else:
                op.update(op='put', fields=fields, syncGroups=groups)
                after[key] = (fields, groups)
            out.append(dict(clientEventId=cid, op=op))
        r = self.commit(out)
        if not r:
            return
        done = {e['clientEventId'] for e in r['events']} | set(r.get('ackedClientEventIds') or [])
        check(done | {x['clientEventId'] for x in r['rejected']} == {m['clientEventId'] for m in out}, 'answer', r)
        if shared:
            for k in after:
                self.rows[k] = None if after[k] is None else self.rows.get(k)
        else:
            check(not r['rejected'], r['rejected'])
            self.rows.update(after)

    def own(self):
        return {k: v for k, v in self.rows.items() if not k[1].startswith('shared')}

    def look(self):
        """A read after an acknowledged write sees it."""
        mine, how = self.own(), self.rng.randrange(8)
        if not mine:
            return
        if how < 5:
            key = self.rng.choice(list(mine))
            got = live(self.call(f'partial?model={key[0]}&index=id&value={key[1]}', {})['rows'])
            check(got.get(key) == mine[key], self.space, key, 'is', got.get(key), 'expected', mine[key])
            counts['point reads'] += 1
        elif how < 7:
            f = dict(type='and', clauses=[dict(type='eq', field='teamId', value=f't{self.n}'), dict(type='eq', field='status', value='open')])
            r = self.call('query', dict(model='Issue', filter=f, limit=100))
            got = {h['id'] for h in r['hits'] if not h['id'].startswith('shared')}
            want = {k[1] for k, v in mine.items() if v and k[0] == 'Issue' and v[0]['status'] == 'open'}
            check(got == want, self.space, 'query', sorted(got ^ want))
            counts['queries'] += 1
        else:
            got = live(self.call('bootstrap', dict(models=['Team', 'Issue']))['rows'])
            got = {k: v for k, v in got.items() if k[1].startswith(f'{self.n}-')}
            want = {k: v for k, v in mine.items() if v}
            check(got == want, self.space, 'bootstrap', {k: (got.get(k), want.get(k)) for k in got.keys() | want.keys() if got.get(k) != want.get(k)})
            counts['bootstraps'] += 1

    def run(self):
        try:
            while not Now.stop.is_set():
                if Now.quiet.is_set():
                    with lock:
                        Now.paused += 1
                    while Now.quiet.is_set() and not Now.stop.is_set():
                        time.sleep(.01)
                    with lock:
                        Now.paused -= 1
                self.change()
                if self.rng.random() < .4:
                    try:
                        self.look()
                    except GONE:
                        self.close()
        except Exception as e:
            errors.append(f'writer {self.n}: {type(e).__name__}: {str(e)[:1500]}')
            Now.stop.set()


class WsWriter(Peer):
    def __init__(self, server, n, space):
        super().__init__(server, f'u{n}&workspace={space}', groups='a,b,c', timeout=20*opts.slow, after=1 << 50)


class Listener(threading.Thread):
    """Keeps the rows of its groups by what it hears, and catches up when told of a gap."""
    def __init__(self, n, rng):
        super().__init__(daemon=True)
        self.n, self.rng, self.space = n, rng, SPACES[n % len(SPACES)]
        self.groups = rng.choice(['a', 'b', 'a,b', 'c', 'a,b,c'])
        self.rows, self.cursor, self.heard, self.unsure = None, 0, None, False
        self.past = collections.defaultdict(lambda: collections.deque(maxlen=8))  # what became of each row
        self.trail = collections.deque(maxlen=16)  # what the listener did, and when
        self.latest = set()  # the rows of the last events: rows can leave before there were any

    def did(self, what):
        self.trail.append((round(time.time()-start, 1), *what))

    def http(self, route, body):
        self.did(('asks', route))
        return self.server.call(route, body, groups=self.groups, workspace=self.space, timeout=20*opts.slow)

    def load(self):
        r = self.http('bootstrap', dict(models=['Team', 'Issue']))
        self.rows = {(x['key']['model'], x['key']['id']): [x['row']['updatedSeq'], *row_of(x['row'])] for x in r['rows'] if x['row']['deletedAt'] is None}
        self.cursor, self.unsure = r['headSeq'], False
        self.did(('loaded', self.cursor))
        for k, v in self.rows.items():
            self.past[k].append(('loaded', v[0]))
        counts['listeners loaded'] += 1

    def take(self, events, evicted, seq, delta=False):
        note(self.space, events)
        self.latest = {(e['op']['model'], e['op']['id']) for e in events}
        last = 0
        for e in events:
            check(e['seq'] > last, 'order', last, e['seq'])
            last = e['seq']
            if last <= self.cursor and self.server.exe == opts.rust:
                continue  # loaded before it was durable
            check(last > self.cursor, self.space, 'listener', self.n, 'at', self.cursor, 'heard', last, 'again')
            op, key = e['op'], (e['op']['model'], e['op']['id'])
            if key[1] == 'mark':
                self.heard = op['fields'].get('name') or op['fields'].get('title')
            groups = sorted(e.get('syncGroups') or op.get('syncGroups') or [])
            old = self.rows.get(key)
            self.past[key].append((op['op'], last, groups))
            if op['op'] == 'delete':
                self.rows.pop(key, None)
            elif op['op'] == 'put':
                self.rows[key] = [last, op['fields'], groups]
            else:
                if not old and op['op'] == 'patch' and self.server.exe == opts.rust and not key[1].startswith('shared'):
                    counts['fragments from Rust'] += 1
                    raise Fragment()
                fine = op['op'] == 'patch' and (key[1].startswith('shared') or old)
                if not fine and op['op'] == 'patch' and delta:
                    # The row has left again since: what follows must say so, or the copies differ.
                    counts['parts of rows that left again'] += 1
                    fine = True
                if not fine:
                    check(False, self.space, 'listener', self.n, 'of', self.groups, 'has no row for', e, list(self.past[key]), list(self.trail), self.cursor, history(self.space, key))
                self.rows[key] = [last, {**(old[1] if old else {}), **op['fields']}, groups]
            counts['events heard'] += 1
        for k in evicted:
            k = (k['model'], k['id'])
            self.past[k].append(('evicted', seq, self.rows.get(k, [None])[0]))
            if k in self.rows and self.rows[k][0] < seq:
                del self.rows[k]
                counts['rows evicted'] += 1

    def catch_up(self):
        while True:
            r = self.http('delta', dict(lastSeq=self.cursor, limit=self.rng.choice([0, 0, 7])))
            if r['rebootstrapRequired']:
                counts['too old to catch up'] += 1
                return self.load()
            if r['headSeq'] < self.cursor and self.server.exe == opts.rust:
                counts['heads that Rust took back'] += 1
                return self.load()
            check(r['headSeq'] >= self.cursor, self.space, 'head', r['headSeq'], 'after', self.cursor)
            self.did(('delta', self.cursor, r['headSeq'], len(r['events']), r['hasMore']))
            self.take(r['events'], r.get('evictedKeys') or [], r['headSeq']+1, True)
            counts['catch-ups'] += 1
            if not r['hasMore']:
                self.cursor = r['headSeq']
                return
            self.cursor = r['events'][-1]['seq']

    def session(self):
        self.server = Now.server
        if self.rows is None or self.unsure or self.rng.random() < .1:
            self.load()
        self.did(('joins', Path(self.server.exe).name, self.cursor))
        with Peer(self.server, f'l{self.n}&workspace={self.space}', after=self.cursor, groups=self.groups, timeout=.5) as p:
            p.send(type='hello', subscriptions=[], lastSeq=self.cursor, schemaVersion=1, ackId=1)
            if self.server.exe == opts.rust:
                # Rust does not say what was committed before the socket joined.
                p.until('subscribed')
                self.catch_up()
            end = time.time()+self.rng.choice([.2, 1, 5])
            while (time.time() < end or Now.quiet.is_set()) and not Now.stop.is_set():
                if p.f.peek(1) == b'':
                    return
                p.s.settimeout(20*opts.slow)
                m = p.recv()
                p.s.settimeout(.5)
                if m is None or m['type'] == 'close':
                    return
                self.unsure = False
                if m['type'] == 'evict':
                    if self.server.exe == opts.rust and any((k['model'], k['id']) in self.latest for k in m['keys']):
                        # Rust also names a row that came back with the same commits.
                        counts['rows that Rust drops wrongly'] += 1
                        raise Fragment()
                    if m['headSeq'] >= self.cursor:
                        self.take([], m['keys'], m['seq'])
                    continue
                if m['type'] != 'delta':
                    continue
                b = m['batch']
                if b['prevSeq'] > self.cursor:
                    counts['gaps'] += 1
                    self.did(('gap', b['prevSeq'], b['headSeq']))
                    self.catch_up()
                elif b['headSeq'] > self.cursor:
                    self.take(b['events'], b.get('evictedKeys') or [], b['headSeq']+1)
                    self.cursor = b['headSeq']
                    counts['live batches'] += 1
                    # Rust says in a second frame which rows left by the same commits: whoever
                    # breaks off before it never hears of them.
                    self.unsure = self.server.exe == opts.rust
                else:
                    counts['live batches had'] += 1

    def run(self):
        while not Now.stop.is_set():
            try:
                self.session()
                counts['sessions'] += 1
            except Fragment:
                self.rows = None
            except GONE as e:
                self.did(('gone', type(e).__name__, str(e)[:40]))
                time.sleep(.02)
            except Exception as e:
                errors.append(f'listener {self.n}: {type(e).__name__}: {str(e)[:1500]}')
                Now.stop.set()


def hostile(rng):
    """Clients that break off or send rubbish."""
    while not Now.stop.is_set():
        time.sleep(rng.random()*.2)
        try:
            with socket.create_connection(('127.0.0.1', Now.server.port), timeout=1) as s:
                kind = rng.randrange(3)
                if kind == 0:
                    s.sendall(b'POST /sync/mutate HTTP/1.1\r\nhost: x\r\nx-user: u\r\nx-workspace: w0\r\ncontent-length: 5000\r\n\r\n{"mut')
                elif kind == 1:
                    s.sendall(rng.randbytes(200))
                else:
                    with Peer(Now.server, 'bad&workspace=w1') as p:
                        p.s.sendall(rng.randbytes(rng.randrange(1, 60)))
                counts['hostile clients'] += 1
        except GONE:
            pass


def where(thread):
    return [f'{f.name}:{f.lineno}' for f in traceback.extract_stack(sys._current_frames().get(thread.ident))][-6:]


def history(space, key):
    """The last events of a row as the server has them."""
    r = Now.server.call('delta', dict(lastSeq=0), workspace=space, groups='a,b,c', timeout=60)
    return [(e['seq'], e['op']['op'], e.get('syncGroups'), e.get('removedSyncGroups')) for e in r['events'] if (e['op']['model'], e['op']['id']) == key][-6:]


def settle(server, listeners):
    """With the writers at rest, every listener comes to hold the rows it may see."""
    Now.quiet.set()
    end = time.time()+20*opts.slow
    while Now.paused < sum(w.is_alive() for w in writers) and not Now.stop.is_set():
        check(time.time() < end, 'writers do not come to rest')
        time.sleep(.01)
    mark = f'm{time.time()}'
    for w in SPACES:
        op = dict(op='put', model='Team', id='mark', fields=dict(name=mark), syncGroups=[])
        server.call('mutate', dict(mutations=[dict(clientEventId=mark, op=op)]), workspace=w, groups='a,b,c')
    for l in listeners:
        while not Now.stop.is_set():
            rows = live(server.call('bootstrap', dict(models=['Team', 'Issue']), groups=l.groups, workspace=l.space)['rows'])
            got = {k: (v[1], v[2]) for k, v in list((l.rows or {}).items())}
            if got == rows:
                break
            if time.time() > end:
                raise Wrong(f"{l.space} listener {l.n} of {l.groups} at {l.cursor} heard {l.heard} of {mark}, did {list(l.trail)}, is in {where(l)}, differs: " + str(
                    {k: (got.get(k), rows.get(k), list(l.past[k]), history(l.space, k)) for k in got.keys() | rows.keys() if got.get(k) != rows.get(k)}))
            time.sleep(.02)
        counts['copies compared'] += 1
    Now.quiet.clear()


def same_in_both(d, rng):
    """Both versions read the same out of a directory."""
    answers = []
    for exe in (opts.blood, opts.rust):
        copy = d.with_name('copy')
        shutil.copytree(d, copy)
        with Server(exe, copy) as s:
            answers.append([[s.call(r, b, groups=g, workspace=w, timeout=60) for g in ('a', 'b,c')
                             for r, b in [('bootstrap', dict(models=['Team', 'Issue'])), ('delta', dict(lastSeq=0)),
                                          ('query', dict(model='Issue', filter=dict(type='eq', field='status', value='open'), limit=1000))]] for w in SPACES])
        shutil.rmtree(copy)
    for a, b in zip(*answers):
        for i, (x, y) in enumerate(zip(a, b)):
            if i % 3 == 1:
                # Blood completes rows that a patch moved to the caller.
                x, y = [{**r, 'events': [dict(e, op=(e['op']['model'], e['op']['id'])) for e in r['events']]} for r in (x, y)]
            check(x == y, 'versions differ', str(x)[:600], '|', str(y)[:600])
    counts['directories compared'] += 1


rng = random.Random(opts.seed)
writers = [Writer(i, random.Random(rng.random())) for i in range(12)]
listeners = [Listener(i, random.Random(rng.random())) for i in range(9)]
start = time.time()
with tempfile.TemporaryDirectory(dir=os.environ.get('TMPDIR')) as tmp:
    d = Path(tmp)/'data'
    begun = False
    while time.time() < start+opts.seconds and not Now.stop.is_set():
        name = opts.only or rng.choice(['blood', 'blood', 'rust'])
        args = ['--flush-rows', str(rng.choice([20, 100, 1000])), '--compact-l0', '2', '--delta-retain', str(rng.choice([30, 1000, 50000])),
                '--cache-mb', str(rng.choice([1, 8, 256])), '--job-step-us', str(rng.choice([50, 500]))]
        try:
            s = Server(getattr(opts, name), d, *args)
            s.stopping = False
            Now.server = s
            counts[f'{name} started'] += 1
            if not begun:
                begun = True
                for t in [*writers, *listeners, threading.Thread(target=hostile, args=(random.Random(opts.seed),), daemon=True)]:
                    t.start()
            Now.stop.wait(rng.choice([.05, .5, 2, 4])*opts.slow)
            if rng.random() < .4 and not Now.stop.is_set():
                settle(s, listeners)
                Now.stop.wait(rng.random())
            check(s.p.poll() is None, name, 'ended by itself', s.p.poll())
            s.stopping = True
            if rng.random() < .3:
                s.p.send_signal(signal.SIGTERM)
                s.__exit__(None)
                counts['stops'] += 1
            else:
                s.kill()
                err = s.p.stderr.read()
                check(not err, name, err[:3000])
                counts['kills'] += 1
            if rng.random() < .15 and not Now.stop.is_set():
                same_in_both(d, rng)
        except Exception as e:
            errors.append(f'{name}: {type(e).__name__}: {str(e)[:3000]}')
            Now.stop.set()
            if Now.server:
                Now.server.kill()
    Now.stop.set()
    for t in writers+listeners:
        if begun:
            t.join(60)
    if errors:
        keep = Path(os.environ.get('TMPDIR', '/tmp'))/'failed'
        shutil.rmtree(keep, ignore_errors=True)
        shutil.copytree(d, keep)
twice = {k: v for k, v in commits.items() if len(v) > 1}
# A server that starts knows the commits in its log, which a flush empties. Without a restart none may repeat.
known = set().union(*(w.over for w in writers))
errors += [f'{k} committed at {v} without a restart' for k, v in twice.items() if k[1] not in known]
counts['committed twice'] = len(twice)
print(dict(counts))
print('\n'.join(errors) if errors else f'PASS {time.time()-start:.0f} s, seed {opts.seed}')
sys.exit(bool(errors))
