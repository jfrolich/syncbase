"""Run in blood/: python compare/audiences.py CURRENT_SERVER PRIOR_SERVER [--rounds N] [--seed N].
Both servers get the same writes and the same readers: rows that move between groups and slices,
batches over several rows, refused writes, sockets with a part of the groups and of the slices, and
catch-ups in pages, over HTTP and sockets, in JSON and SBW1. Every byte of an answer, every live
frame and every byte of the logs must be the same, also after each server has opened the directory of the other.
"""
import argparse
import collections
import http.client
import json
import os
from pathlib import Path
import random
import subprocess
import sys
import tempfile
import urllib.parse

parser = argparse.ArgumentParser()
parser.add_argument('current')
parser.add_argument('prior')
parser.add_argument('--rounds', type=int, default=40)
parser.add_argument('--seed', type=int, default=1)
opts = parser.parse_args()
sys.argv = [sys.argv[0], opts.current, opts.prior]
from faults import Peer, Server, decoded, encoded  # noqa: E402
from rows import covered, rid, same_data, with_names, with_rids  # noqa: E402

rng = random.Random(opts.seed)
counts = collections.Counter()
GROUPS = 'abc'


def field(name, kind='string', **more):
    return dict(name=name, fieldType=kind, **more)


SCHEMA = json.dumps(dict(models=dict(
    Team=dict(name='Team', loadStrategy='instant', fields=[field('name')]),
    Issue=dict(name='Issue', loadStrategy='partial', fields=[
        field('title'), field('team', indexed=True), field('rank', 'number', indexed=True), field('done', 'boolean', indexed=True),
        field('note', 'json', indexed=True), field('raw', 'bytes', indexed=True), field('count', 'crdt', crdtCodec='pn_counter'),
        field('doc', 'crdt', crdtCodec='yrs'), field('own', 'crdt', crdtCodec='custom')],
        indexes=[dict(name='team_rank', fields=['team', 'rank']), dict(name='all_three', fields=['done', 'team', 'rank'])]),
    Own=dict(name='Own', loadStrategy='instant', fields=[field('name', indexed=True)], allowedSyncGroupPrefixes=['a', 'b']))))
VALUES = dict(
    title=['x', 'y'], team=['t1', 't2', '', None], done=[True, False], note=[None, {'k': [1]}, 'text', 1.5],
    rank=[0, 1, -1, 0.5, 1e21, 1e-7, 123456789012, 5e-324, 0.1, 1e20, None], raw=[{'__u8': [1, 2]}, {'__u8': []}])


def counter(n):
    state = json.dumps(dict(p={'x': n}, n={}))
    return list(subprocess.check_output([Path(opts.current).with_name('server-probe'), 'bin', '/tmp', state, '1']))


UPDATES = dict(count=[counter(n) for n in range(5)], doc=[
    [1, 1, 5, 0, 4, 1, 1, 116, 1, 97, 0],  # "a" of client 5
    [1, 1, 6, 0, 132, 5, 0, 1, 98, 0],  # "b" of client 6 after it
    [1, 1, 7, 0, 6, 1, 1, 116, 4, 98, 111, 108, 100, 4, 116, 114, 117, 101, 0],  # the mark bold
    [0, 1, 5, 1, 0, 1]])  # without the "a"


def update(field):
    data = list(rng.choice(UPDATES.get(field, [[1, 2, 3]])))
    kind = rng.randrange(20)
    if kind == 0:
        data = data[:rng.randrange(len(data))]
    elif kind == 1:
        data[rng.randrange(len(data))] = rng.choice([0, 1, 9, 128, 255, rng.randrange(256)])
    elif kind == 2 and field == 'doc':
        data[2:3] = [128, 128, 128, 128, 16]  # a client id over 32 bits
    return data


def slice_of(model, index, value):
    h = 0x811c9dc5
    for b in f'{model}\x1f{index}\x1f{value}'.encode():
        h = ((h ^ b)*0x01000193) & 0xffffffff
    return h & 0x3fffffff


MARK = slice_of('Team', 'id', rid('mark'))
SLICES = [slice_of(*x) for x in [
    ('Issue', '*', ''), ('Team', '*', ''), ('Own', 'name', 'n1'), ('Issue', 'id', rid('i1')), ('Issue', 'team', 't1'), ('Issue', 'team', ''),
    ('Issue', 'rank', '0.5'), ('Issue', 'rank', '1e+21'), ('Issue', 'rank', '1e-7'), ('Issue', 'rank', '5e-324'), ('Issue', 'rank', '100000000000000000000'),
    ('Issue', 'done', 'true'), ('Issue', 'raw', '1,2'), ('Issue', 'raw', ''), ('Issue', 'note', '{"k":[1]}'),
    ('Issue', 'team_rank', 't1\x1f0.5'), ('Issue', 'team_rank', 't2\x1f1'), ('Issue', 'all_three', 'true\x1ft1\x1f1')]]


def some(items, least=0):
    return sorted(rng.sample(list(items), rng.randint(least, len(items))))


def ask_groups():
    """What a request says of groups: nothing, that it wants none, or some, also those the caller has not."""
    return rng.choice([{}, dict(syncGroups=rng.sample('abcz', rng.randint(0, 4)))])


def primitive(depth=0):
    model = rng.choice(['Issue', 'Issue', 'Issue', 'Team', 'Own'])
    op = dict(model=model, id=f'{model[0].lower()}{rng.randrange(6)}')
    names = VALUES if model == 'Issue' else dict(name=['n1', 'n2'])
    fields = {k: rng.choice(names[k]) for k in some(names)}
    kind = rng.random()
    if rng.random() < .5:
        op['syncGroups'] = some(GROUPS)
    if kind < .4:
        op.update(op='put', fields=fields)
    elif kind < .75:
        op.update(op='patch', fields=fields)
    elif kind < .87:
        op.update(op='delete')
    elif model == 'Issue':
        name = rng.choice(['count', 'doc', 'own'])
        if rng.random() < .9:
            op.update(op='crdtUpdate', field=name, update=update(name))
        else:
            op.update(op='crdtCheckpoint', field=name, checkpoint=update(name), coveredSeq=0)
    else:
        op.update(op='delete')
    if rng.random() < .03:  # refused
        op.update(rng.choice([dict(model='None'), dict(op='command', name='c', payload=1), dict(op='patch', fields=dict(count=1), model='Issue'),
                              dict(op='crdtUpdate', field='title', update=[1], model='Issue'), dict(op='merge'), dict(syncGroups=['a,b']),
                              dict(syncGroups=['']), dict(syncGroups='a'), dict(id=''), dict(op='put', fields=None), dict(model='__sb_x')]))
    return op


def operation():
    if rng.random() < .75:
        return primitive()
    ops = [primitive() for _ in range(rng.choice([1, 2, 3, 6]))]
    if rng.random() < .05:
        ops = rng.choice([[], [dict(op='batch', model='Team', id='t1', ops=ops)]])
    first = rng.choice(ops+[primitive()])
    op = dict(op='batch', model=first['model'], id=first['id'], ops=ops)
    if rng.random() < .4:
        op['syncGroups'] = some(GROUPS)
    return op


class Both:
    """The two servers, asked the same."""
    def __init__(self, root):
        self.root, self.exes = root, [opts.current, opts.prior]
        same_data(root/'0', root/'1')
        self.open()

    def open(self):
        args = ['--delta-retain', str(rng.choice([1, 20, 50000])), '--flush-rows', '1000000']
        self.servers = [Server(exe, self.root/str(i), *args, descriptor=SCHEMA) for i, exe in enumerate(self.exes)]
        self.peers = []
        for groups in ['a', 'b,c', 'a,b,c', 'c,a', 'z']:
            hello = dict(type='hello', lastSeq=self.head(), schemaVersion=1, ackId=rng.choice([1, 'x']),
                         subscriptions=[] if rng.random() < .3 else [MARK]+some(SLICES, 1))
            hello.update(ask_groups())
            pair = [Peer(s, groups, after=0, groups=groups) for s in self.servers]
            for p in pair:
                if groups == 'b,c':  # and so it hears all in SBW1
                    p.frame(encoded(hello), op=2)
                else:
                    p.send(**hello)
            ack = self.same('hello', [p.until('hello_ack') for p in pair])
            assert ack['syncGroups'] == covered(groups.split(','), hello.get('syncGroups')), ack
            self.peers.append(pair)

    def close(self):
        for pair in self.peers:
            for p in pair:
                p.__exit__()
        for s in self.servers:
            s.kill()
        # The same bytes in the logs.
        logs = [{p.name: p.read_bytes() for p in (self.root/str(i)/'ws-default'/'wal').iterdir()} for i in range(2)]
        assert logs[0].keys() == logs[1].keys(), [x.keys() for x in logs]
        for name in logs[0]:
            a, b = logs[0][name], logs[1][name]
            at = next((i for i, (x, y) in enumerate(zip(a, b)) if x != y), None)
            assert at is None and len(a) == len(b), (name, len(a), len(b), at, a[max(0, (at or 0)-40):(at or 0)+80], b[max(0, (at or 0)-40):(at or 0)+80])
            counts['log files'] += 1
        counts['directories swapped'] += 1
        self.exes.reverse()

    def same(self, what, answers):
        a, b = [json.dumps(x, default=repr) for x in answers]  # with the order of the fields
        if a != b:
            current = self.exes.index(opts.current)
            raise AssertionError(f'{what}\n current {(a, b)[current][:3000]}\n prior  {(a, b)[1-current][:3000]}')
        return answers[0]

    def ask(self, method, route, body=None, groups='a,b,c'):
        answers, mime = [], rng.choice(['application/json', 'application/x-syncbase-bin'])
        for s in self.servers:
            c = http.client.HTTPConnection('127.0.0.1', s.port, timeout=20)
            c.request(method, route, None if body is None else json.dumps(with_rids(body)), {'x-user': 'u', 'x-groups': groups, 'content-type': 'application/json', 'accept': mime})
            r = c.getresponse()
            answers.append([r.status, r.headers.get('content-type'), r.read()])
            c.close()
        status, kind, raw = self.same((method, route, groups, body), answers)
        counts['answers in SBW1'] += kind == 'application/x-syncbase-bin'
        return [status, raw.decode() if kind == 'text/plain' else decoded(raw) if kind != 'application/json' else with_names(json.loads(raw))]

    def covers(self, answer, groups, asked):
        """The groups that an answer names."""
        status, r = answer
        want = covered(groups.split(','), asked.get('syncGroups'))
        assert status == 200 and r['syncGroups'] == want, (groups, asked, r)
        counts['answers for fewer groups' if len(want) < len(groups.split(',')) else 'answers for all groups'] += 1
        return r

    def over_sockets(self, groups, messages):
        """The same messages in JSON and in SBW1. A delta without an id is answered as a live one."""
        for binary in (False, True):
            asked = ask_groups()
            hello = dict(type='hello', lastSeq=0, schemaVersion=1, subscriptions=[], **asked)
            pair = [Peer(s, 'reader', groups=groups) for s in self.servers]
            for p in pair:
                p.frame(encoded(hello), op=2) if binary else p.send(**hello)
                assert p.until('hello_ack')
            mine = ','.join(covered(groups.split(','), asked.get('syncGroups')))
            for message in messages:
                heard = []
                for p in pair:
                    p.frame(encoded(message), op=2) if binary else p.send(**message)
                    op, raw = p.read()
                    while b'awareness' in raw[:40]:  # of the sockets before this one
                        op, raw = p.read()
                    heard.append([op, raw])
                op, raw = self.same(('socket', groups, asked, message), heard)
                r = decoded(raw) if binary else with_names(json.loads(raw))
                assert (op == 130) == binary and r['type'] == ('result' if 'id' in message else 'delta'), r
                r = r['result' if 'id' in message else 'batch']
                # A delta is for the groups of the socket, a query can name fewer.
                want = covered([g for g in mine.split(',') if g], message.get('syncGroups') if message['type'] != 'delta' else None)
                assert r.get('syncGroups') == (None if message['type'] == 'explain' else want), (groups, asked, message, r)
                counts['answers on sockets'] += 1
                counts['evicted, on request'] += len(r.get('evictedKeys', []))
            for p in pair:
                p.__exit__()

    def head(self):
        return self.ask('GET', '/sync/delta?lastSeq=9007199254740991')[1]['headSeq']

    def settle(self, name='settle'):
        """Jobs run when a server gets to them, and what they store leaves the log."""
        assert self.ask('POST', '/_admin/'+name, {}) == [200, dict(result='ok')]

    def mark(self, n):
        """A row that every socket sees: what came before it has arrived."""
        op = dict(op='put', model='Team', id='mark', fields=dict(name=n))
        head = self.ask('POST', '/sync/mutate', dict(mutations=[dict(clientEventId=f'mark{n}', op=op)]))[1]['headSeq']
        for k, pair in enumerate(self.peers):
            heard = []
            for p in pair:
                frames, own = [], []
                while not frames or frames[-1]['batch']['headSeq'] < head:
                    m = p.recv()
                    if m and m['type'] == 'awareness':  # of the sockets of `refused_names`
                        continue
                    assert m and m['type'] == 'delta', m
                    # What only the sender is told can come before or after the events.
                    (own if m['batch']['headSeq'] == 0 else frames).append(m)
                    assert len(m['batch']['events']) <= 500
                heard.append([frames, own])
            frames, own = self.same(f'socket {k}', heard)
            counts['frames'] += len(frames)
            counts['full frames'] += sum(len(f['batch']['events']) == 500 for f in frames)
            counts['frames to the sender'] += len(own)
            counts['events'] += sum(len(f['batch']['events']) for f in frames)
            counts['evicted'] += sum(len(f['batch'].get('evictedKeys', [])) for f in frames)
            at = frames[0]['batch']['prevSeq']
            for f in frames:
                assert f['batch']['prevSeq'] == at, (at, f)
                at = f['batch']['headSeq']

    def write(self, n):
        big = rng.random() < .05
        # Sometimes one that every reader sees all of.
        plain = big and rng.random() < .5
        public = dict(op='put', model='Issue', fields=dict(title='x', team='t1', rank=0.5))
        mutations = [dict(clientEventId=f'{n}-{i}', op=dict(public, id=f'p{i}') if plain else operation()) for i in range(rng.randint(600, 1300) if big else rng.choice([1, 1, 2, 3, 10]))]
        if rng.random() < .1:
            mutations.append(dict(mutations[0], clientEventId=f'{n-1}-0'))
        if rng.random() < .3:
            pair = rng.choice(self.peers)
            for p in pair:
                p.send(type='mutate', mutations=mutations)
            for p in pair:
                # The answer of an awaited message says that this one was taken.
                p.send(type='mutate', id='end', mutations=[])
            counts['writes by a socket'] += 1
            for p in pair:
                self.drain(p)
            return
        status, r = self.ask('POST', '/sync/mutate', dict(mutations=mutations), groups=rng.choice(['a,b,c', 'a,b,c', 'a,b', 'c']))
        assert status == 200, r
        counts['committed'] += len(r['events'])
        for x in r['rejected']:
            counts['refused: '+' '.join(x['reason'].split()[:4])] += 1

    def drain(self, p):
        """Keep what comes before the answer for `mark`."""
        kept, plain = [], p.recv
        while (m := plain())['type'] != 'result':
            kept.append(m)

        def recv():
            if kept:
                return kept.pop(0)
            p.recv = plain
            return plain()
        p.recv = recv

    def catch_up(self):
        head = self.head()
        after, limit = max(0, head-rng.choice([0, 3, 30, 300, 5000])), rng.choice([0, 0, 1, 7])
        groups, method = rng.choice(['a', 'b', 'c,a', 'a,b,c', 'z']), rng.choice(['GET', 'POST'])
        subs = [] if rng.random() < .3 else some(SLICES, 1)
        query = dict(lastSeq=after, limit=limit)
        if rng.random() < .3:
            query['through'] = json.dumps(dict(headSeq=rng.randint(after, head+3)))
        body, asked = {}, ask_groups()
        if method == 'GET':
            if subs or rng.random() < .5:
                query['subscriptions'] = rng.choice(['{}', '[{}]']).format(','.join(map(str, subs)))
            if asked:
                query['syncGroups'] = ','.join(asked['syncGroups'])
        else:
            body = dict(subscriptions=subs, **asked)
        for _ in range(50):
            r = self.covers(self.ask(method, '/sync/delta?'+urllib.parse.urlencode(query), None if method == 'GET' else body, groups), groups, asked)
            counts['pages'] += 1
            counts['bootstraps forced'] += r['rebootstrapRequired']
            counts['pages with evictions'] += 'evictedKeys' in r
            for k in r.get('evictedKeys', []):
                assert query['lastSeq'] < k['seq'] <= r['headSeq'], r
            if query['lastSeq'] == r['headSeq'] or not (r['hasMore'] or rng.random() < .3):  # or once more, with nothing to hear
                break
            query['lastSeq'] = r['headSeq']

    def read(self):
        groups, named, head = rng.choice(['a', 'c,b', 'a,b,c', 'z']), ask_groups(), self.head()
        param = '&syncGroups='+','.join(named['syncGroups']) if named else ''
        query = dict(spec=dict(model='Issue', sort=[dict(field='_id')]), **named)
        count = dict(spec=dict(model='Issue', aggregate=dict(measures=[dict(kind='countAll', name='n')])), **named)
        slices = [dict(model='Issue', indexName='team', keyValue='t1', **more) for more in ({}, dict(limit=1))]
        for method, route, body in [
                ('POST', 'bootstrap', dict(models=['Team', 'Issue', 'Own'], **named)), ('GET', 'bootstrap?models=Issue'+param, None),
                ('GET', 'partial?model=Issue&index=team&value=t1'+param, None), ('GET', f'partial?model=Issue&index=id&value={rid("i1")}'+param, None),
                # With nothing to hear, all, and as much as a page.
                *(('GET', f'delta?lastSeq={at}'+param, None) for at in (head, 0, f'{max(0, head-9)}&limit=2')),
                *(('POST', 'partial', dict(s, **named)) for s in slices), ('POST', 'query', query), ('POST', 'aggregate', count)]:
            self.covers(self.ask(method, '/sync/'+route, body, groups), groups, named)
        # A POST names its groups in the body only.
        self.covers(self.ask('POST', '/sync/query?syncGroups=a', dict(spec=query['spec']), groups), groups, {})
        assert 'syncGroups' not in self.ask('POST', '/sync/explain', query, groups)[1]
        requests = [dict(model='Issue', indexName='team', keyValue=v, **ask_groups()) for v in ('t1', 't2', 't1')]
        status, r = self.ask('POST', '/sync/partial-batch', dict(requests=requests, **named), groups)
        have = covered(groups.split(','), named.get('syncGroups'))
        assert status == 200 and [x['syncGroups'] for x in r['results']] == [covered(have, x.get('syncGroups')) for x in requests], (groups, named, requests, r)
        counts['reads'] += 14
        self.over_sockets(groups, [dict(type='delta', id=1, lastSeq=max(0, head-30)), dict(type='delta', lastSeq=max(0, head-30)), dict(type='delta', lastSeq=head),
                                   dict(query, type='query', id='q'), dict(count, type='aggregate', id=2), dict(query, type='explain', id=3)])


def refused_names(both):
    """A name that is empty or has a comma is no group."""
    for groups in [['a,b'], [''], [1], 'a', {}]:
        for route, body in [('delta', {}), ('bootstrap', {}), ('query', dict(spec=dict(model='Team'))), ('mutate', dict(mutations=[]))]:
            assert both.ask('POST', '/sync/'+route, dict(syncGroups=groups, **body))[0] == 400
        assert both.ask('POST', '/sync/partial-batch', dict(requests=[dict(model='Team', indexName='id', keyValue='x', syncGroups=groups)]))[0] == 400
        pair = [Peer(s) for s in both.servers]
        for p in pair:
            p.send(type='hello', syncGroups=groups, lastSeq=0, subscriptions=[])
            head = p.f.read(2)
            code = int.from_bytes(p.f.read(2), 'big')
            assert head[0] == 136 and code == 1008, (head, code)
            assert p.f.read(head[1]-2) == b'invalid sync group name'
            p.__exit__()
        counts['bad names'] += 6
    for query in ['a,', ',', ',a', 'a,,b']:
        assert both.ask('GET', '/sync/bootstrap?syncGroups='+query)[0] == 400
        assert both.ask('POST', '/sync/bootstrap?syncGroups='+query, {})[0] == 400
        counts['bad names'] += 2
    for query in ['subscriptions=x', 'subscriptions=-1', 'subscriptions=4294967296', 'subscriptions=1.5', 'through=5', 'through=%7B%7D', 'through=%7B%22headSeq%22:-1%7D',
                  'through=%7B%22headSeq%22:1.5%7D', 'through=', 'subscriptions=[1]&through=x']:
        assert both.ask('GET', '/sync/delta?'+query)[0] == 400, query
        counts['bad catch-ups'] += 1
    for subs in [1, 'x', [1.5], [-1], [2**32], ['1'], [None], {}, None]:
        assert both.ask('POST', '/sync/delta', dict(subscriptions=subs))[0] == 400, subs
        counts['bad catch-ups'] += 1


with tempfile.TemporaryDirectory(dir=os.environ.get('TMPDIR')) as tmp:
    both = Both(Path(tmp))
    try:
        refused_names(both)
        n = 0
        for _ in range(max(1, opts.rounds//10)):
            for _ in range(10):
                for _ in range(3):
                    n += 1
                    both.write(n)
                    both.settle()
                    if rng.random() < .5:
                        both.catch_up()
                both.mark(n)
                both.catch_up()
                if rng.random() < .3:
                    both.read()
                if rng.random() < .05:
                    both.settle('flush')
                    counts['flushes'] += 1
            both.close()
            both.open()
            both.read()
    finally:
        for s in both.servers:
            s.kill()
print('PASS', dict(sorted(counts.items())))
