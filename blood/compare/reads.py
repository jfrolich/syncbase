"""Run in blood/: python compare/reads.py CURRENT_SERVER PRIOR_SERVER [--histories N] [--seed N].
Rows that are written again and deleted over many flushes, with few compactions, so that a read
joins versions from several segments. Many readers at once ask both servers the same, and the current one with
caches that hold no block, a few of them and all.
"""
import argparse
import collections
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import random
import sys
import tempfile

parser = argparse.ArgumentParser()
parser.add_argument('current')
parser.add_argument('prior')
parser.add_argument('--histories', type=int, default=4)
parser.add_argument('--seed', type=int, default=1)
opts = parser.parse_args()
sys.argv = sys.argv[:1]+[opts.current, opts.prior]
from faults import Server  # noqa: E402
from rows import covered, same_data  # noqa: E402

SCHEMA = json.dumps({'models': {'Item': {'name': 'Item', 'fields': [
    {'name': 'team', 'fieldType': 'string', 'indexed': True}, {'name': 'n', 'fieldType': 'number', 'indexed': True},
    {'name': 'text', 'fieldType': 'string', 'fullText': True}]}}})
counts = collections.Counter()


def rid(n, kind):
    """Random ids, ids that begin with the time, and some that differ only at their end."""
    head = [f'{n*2654435761 % 2**32:08x}', f'{0x0194a000+n//700:08x}', '01940000'][kind]
    return f'{head}-0000-7000-8000-{n:012x}'


def history(seed, directory):
    rng = random.Random(seed)
    kind, words = rng.randrange(3), 'x'*rng.choice([10, 300, 3000])
    args = ['--flush-rows', '1000000', '--compact-l0', str(rng.choice([4, 100, 100])), '--delta-retain', '500']
    caches = ['0', '1', str(rng.choice([4, 8, 16])), '256']
    same_data(directory/'prior', *(directory/f'current{mb}' for mb in caches))
    servers = [Server(opts.prior, directory/'prior', *args, descriptor=SCHEMA)]
    servers += [Server(opts.current, directory/f'current{mb}', *args, '--cache-mb', mb, descriptor=SCHEMA) for mb in caches]
    head = 0
    for step in range(rng.randint(4, 14)):
        ops = []
        for _ in range(rng.choice([1, 40, 900, 2500])):
            n, key = rng.randrange(4000), f'{seed}-{head}-{len(ops)}'
            op = dict(op='delete', model='Item', id=rid(n, kind))
            if rng.random() > .1:
                fields = dict(team=f't{rng.randrange(7)}', n=rng.randrange(40), text=f'word{rng.randrange(9)} {words} {key}')
                if rng.random() < .2:
                    del fields['text']
                op.update(op='patch' if len(fields) == 2 else 'put', fields=fields, syncGroups=rng.sample('abcd', rng.randint(1, 2)))
            ops.append(dict(clientEventId=key, op=op))
        job = rng.choice(['flush', 'flush', 'flush', None])
        for s in servers:
            for at in range(0, len(ops), 500):
                status, answer = s.raw('/sync/mutate', json.dumps(dict(mutations=ops[at:at+500])), groups='a,b,c,d')
                assert status == 200, answer
            if job:
                assert json.loads(s.raw('/_admin/'+job, b'')[1])['result'] == 'ok'
        head = json.loads(answer)['headSeq']
        asked = []
        for _ in range(12):
            groups = ','.join(rng.sample('abcd', rng.randint(1, 4)))
            named = rng.choice([{}, dict(syncGroups=rng.sample('abcde', rng.randint(0, 5)))])
            team, one = f't{rng.randrange(7)}', rid(rng.randrange(4000), kind)
            order = [dict(field=rng.choice(['n', '_id']), direction=rng.choice(['asc', 'desc']))]
            asked += [(f'/sync/partial?model=Item&index=team&value={team}', named, groups),
                      (f'/sync/partial?model=Item&index=id&value={one}', named, groups),
                      ('/sync/query', dict(model='Item', filter=dict(type='eq', field='team', value=team), sort=order, limit=rng.choice([1, 20, 900]), **named), groups),
                      ('/sync/query', dict(model='Item', filter=dict(type='text', field='text', query=f'word{rng.randrange(9)}'), limit=30, **named), groups),
                      (f'/sync/delta?lastSeq={rng.randrange(head+2)}&limit=50', named, groups)]
        asked.append(('/sync/bootstrap?models=Item', {}, 'a,b'))
        with ThreadPoolExecutor(8) as pool:
            answers = [list(pool.map(lambda q: s.raw(q[0], json.dumps(q[1]), groups=q[2]), asked)) for s in servers]
        for q, (status, expected), *others in zip(asked, *answers):
            assert status == 200, (q, expected)
            raw, expected = expected, json.loads(expected)
            assert expected['syncGroups'] == covered(q[2].split(','), q[1].get('syncGroups')), (q, expected['syncGroups'])
            for s, (status, other) in zip(servers[1:], others):
                assert status == 200 and other == raw, (seed, step, q, s.directory, raw, other)
            counts[q[0].split('?')[0]] += 1
            counts['rows'] += len(expected.get('rows', expected.get('hits', [])))
            counts['cursors too old'] += expected.get('rebootstrapRequired', False)
        counts['segments'] = max(counts['segments'], *(int(x.split(',')[0].split()[0]) for x in servers[1].describe().split('L0: ')[1:]), 0)
    for s in servers:
        s.kill()


for seed in range(opts.seed, opts.seed+opts.histories):
    with tempfile.TemporaryDirectory(prefix='syncbase-reads-') as t:
        history(seed, Path(t))
print('reads: both servers agree', dict(counts))
