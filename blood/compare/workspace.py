"""Run in blood/: python compare/workspace.py BLOOD_SERVER RUST_SERVER [--bench].
Build compare/server-rust in the same target directory as the Rust server.
"""
import asyncio
import ast
import base64
import collections
import concurrent.futures
import contextlib
import hmac
import http.client
import json
import os
from pathlib import Path
import random
import re
import select
import socket
import subprocess
import sys
import tempfile
import time

from rows import covered, path as route_path, rid, same_data, with_names, with_rids

blood, rust = sys.argv[1:3]
probe = Path(rust).with_name('syncbase-server-probe')
counts = collections.Counter()
rng = random.Random(64001)
sync = Path('../crates/syncbase-server/tests/sync.rs').read_text()
schema = re.search(r'const SCHEMA: &str = r#"(.*?)"#;', sync, re.S)[1]


@contextlib.contextmanager
def running(exe, directory, *args, descriptor=schema):
    path = directory.parent / 'schema.json'
    path.write_text(descriptor)
    same_data(directory)
    auth = [] if '--jwt-secret' in args else ['--dev-auth']
    p = subprocess.Popen([exe, '--schema', path, *auth, '--data-dir', directory, *args],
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
        c.request('POST', route if route.startswith('/') else '/sync/' + route_path(route),
                  json.dumps(with_rids(body or {})), {'x-user': 'client', 'x-groups': groups,
                                          'x-workspace': workspace, 'content-type': 'application/json'})
        r = c.getresponse()
        raw = r.read()
        assert r.status == 200, (route, r.status, raw[:500])
        return with_names(json.loads(raw))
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
            r.pop('dataIds', None)  # random in the other workspace
            results.append(r)
            return r

        def write(*m, groups='a,b'):
            return request('mutate', dict(mutations=list(m)), groups)

        first = mutation('1', 'a', groups=['a'])
        assert write(first, mutation('2', 'b', groups=['b']))['headSeq'] == 2
        assert write(first)['ackedClientEventIds'] == ['1']
        assert write(mutation('3', 'a', 'patch'), groups='b')['rejected']
        # Its writer gets the event as it is, and who gains the row all of it.
        assert write(mutation('4', 'a', 'patch', ['b']))['events'][0]['op']['op'] == 'patch'
        assert request('delta', dict(lastSeq=2), groups='b')['events'][0]['op']['op'] == 'put'
        assert request('delta', groups='a')['evictedKeys'] == [dict(model='Team', id='a', seq=3)]
        assert request('delta', {'limit': 1})['hasMore']
        assert request('bootstrap', groups='a')['rows'] == []
        assert write(mutation('5', 'b', 'delete'))['headSeq'] == 4
        assert request('partial?model=Team&index=id&value=b')['rows'] == []
        assert request('partial?model=Team&index=id&value=a',groups='a')['rows'] == []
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
        assert request('partial?model=Team&index=_id&value=a')['rows'][0]['key']['id'] == 'a'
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


@contextlib.contextmanager
def peer(port, name, groups, after=0, token='', status=101, binary=False, version=1, ping=True):
    with socket.create_connection(('127.0.0.1', port), timeout=5) as s, s.makefile('rb') as f:
        s.sendall(f'GET /sync/ws?workspace=default&user={name}&clientId=c{name}&groups={groups}&lastSeq={after}&token={token} HTTP/1.1\r\nHost: x\r\n'
                  'Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n'
                  'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n'.encode())
        assert int(f.readline().split()[1]) == status
        if status != 101:
            yield None
            return
        while f.readline().strip():
            pass

        def send(**msg):
            raw = json.dumps(with_rids(msg)).encode()
            if binary:
                raw = subprocess.check_output([probe,'bin',root,raw,'1'])
            n = len(raw)
            length = bytes([128+n]) if n < 126 else b'\xfe'+n.to_bytes(2, 'big')
            s.sendall(bytes([130 if binary else 129])+length+bytes(4)+raw)

        def recv():
            op, n = f.read(2)
            assert op in (136, 130 if binary else 129) and n <= 127, (op, n)
            if n >= 126:
                n = int.from_bytes(f.read(2 if n == 126 else 8), 'big')
            raw = f.read(n)
            if op == 136:
                return dict(type='close',code=int.from_bytes(raw[:2],'big'))
            if binary:
                path = root/'ws-frame'
                path.write_bytes(raw)
                raw = subprocess.check_output([probe,'unwire',path,'','1'])
                counts['binary_ws'] += 1
            return with_names(json.loads(raw))

        send(type='hello', subscriptions=[], lastSeq=after, schemaVersion=version)
        if not ping:
            yield send, recv
            return
        frame = recv()
        while frame['type'] == 'awareness':
            frame = recv()
        assert frame['type'] == 'hello_ack' and frame['capabilities'] == ['unsupported_command_host'], frame
        send(type='ping')
        frame = recv()
        # A disconnect in the preceding scope can be noticed after the
        # watcher upgrades. Never consume a delta here, even on reconnect.
        while name == 'watch' and frame['type'] == 'awareness':
            assert frame['frame']['kind'] == 'gone' and frame['frame']['userId'] in ('a','b')
            frame = recv()
        assert frame['type'] == 'pong', frame
        yield send, recv


def authentication(exe, directory):
    def encode(raw):
        return base64.urlsafe_b64encode(raw).rstrip(b'=')

    def sign(exp, workspace='w1'):
        claims = dict(sub='u1', workspaceId=workspace, syncGroups=['a'], exp=exp)
        data = encode(b'{"alg":"HS256"}') + b'.' + encode(json.dumps(claims).encode())
        return (data + b'.' + encode(hmac.digest(b's3cret', data, 'sha256'))).decode()

    with running(exe, directory, '--jwt-secret', 's3cret') as (_, port):
        c = http.client.HTTPConnection('127.0.0.1',port,timeout=5)
        for token, status in [('',401), (sign(1),401), (sign(4000000000),200)]:
            headers = {'x-user':'u1', 'x-groups':'a', 'authorization':'Bearer '+token}
            c.request('POST','/sync/mutate',json.dumps(with_rids(dict(mutations=[mutation('c1','t1',groups=['a'])]))),headers)
            r = c.getresponse()
            assert r.status == status, (r.status, r.read())
            r.read()
            with peer(port, 'u1','a', token=token, status=101 if status == 200 else 401) as session:
                if session:
                    send, recv = session
                    send(type='ping',id=9)
                    assert recv()['id'] == 9
            counts['jwt'] += 2
        for w, n in [('w1',1), ('w2',0)]:
            c.request('GET','/sync/bootstrap?token='+sign(4000000000,w))
            assert len(json.loads(c.getresponse().read())['rows']) == n
            counts['jwt'] += 1
        c.request('OPTIONS','/sync/mutate')
        assert c.getresponse().status == 204
        c.close()
    lock = re.search(r'let lock = json!\((\{.*?\})\);',sync,re.S)[1]
    for i, desc in enumerate([lock, json.dumps(json.loads(lock)['ir'])]):
        with running(exe, directory.parent/(directory.name+'-lock'+str(i)), descriptor=desc) as (_,port):
            c = http.client.HTTPConnection('127.0.0.1',port,timeout=5)
            for version, status in [('1',426),('2',200)]:
                c.request('GET','/sync/bootstrap',headers={'x-user':'u','x-syncbase-schema-version':version})
                r = c.getresponse()
                result = json.loads(r.read())
                assert r.status == status, result
                if status == 426:
                    assert result['error'] == 'upgrade_required' and result['minClientSchemaVersion'] == 2
                else:
                    assert result['schemaVersion'] == 3
                counts['lock'] += 1
            c.close()
            with peer(port,'old','upgrade',version=1,ping=False) as (_,recv):
                reason = recv()
                assert reason['type'] == 'upgrade_required' and reason['minClientSchemaVersion'] == 2
                assert recv() == dict(type='close',code=4426)
            with peer(port,'b','a',version=2) as (ping,recv), peer(port,'c','other',version=2) as (check,outsider):
                with peer(port,'a','a',version=2) as (send,_):
                    send(type='awareness',frame=dict(kind='state',userId='admin',clientId='tab1',channel='doc',connectionId='x',payload=[1,2,3],timestampMs=5))
                    frame = recv()['frame']
                    assert (frame['userId'],frame['connectionId'],frame['channel'],frame['payload']) == ('a','ca','doc',{'__u8':[1,2,3]})
                    send(type='awareness',frame=dict(kind='gone',userId='b',clientId='',channel='',payload=[],timestampMs=5))
                gone = recv()['frame']
                assert (gone['kind'],gone['userId'],gone['connectionId']) == ('gone','a','ca')
                ping(type='ping')
                check(type='ping')
                assert recv()['type'] == outsider()['type'] == 'pong'
                counts['presence'] += 1


def reads(exe, directory):
    results = []
    with running(exe, directory) as (_, port):
        def req(route, *args):
            result = call(port, route, *args)
            results.append(result)
            return result

        def row_ids(batch):
            return [r['key']['id'] for r in batch['rows']]

        section = sync.split('async fn bootstrap_partial_loads_and_explain')[1].split('let row_ids')[0]
        ops = [dict(clientEventId=cid, op=dict(op='put', model=model, id=key, fields=json.loads(fields), syncGroups=[group]))
               for cid, model, key, fields, group in re.findall(r'put\("(.*?)", "(.*?)", "(.*?)", json!\((.*?)\), &\["(.*?)"\]\)',section)]
        assert req('mutate',dict(mutations=ops))['headSeq'] == 5
        assert row_ids(req('bootstrap',{},'a')) == ['ta']
        assert row_ids(req('bootstrap',dict(models=['Issue']),'a')) == ['i1','i2']
        url = 'partial?model=Issue&index='
        for key, expected in [('teamId&value=a',['i1','i2']), ('team_status&value=a%1Fdone',['i2']), ('priority&value=3',['i3'])]:
            assert row_ids(req(url+key)) == expected
        assert row_ids(req(url+'teamId&value=b',{},'a')) == []
        page = req(url+'teamId&value=a&limit=1')
        assert row_ids(page) == ['i1']
        encoded = ''.join(f'%{b:02X}' for b in json.dumps(page['nextCursor']).encode())
        assert row_ids(req(url+'teamId&value=a&limit=1&cursor='+encoded)) == ['i2']
        rows = req('partial-batch',dict(requests=[dict(model='Issue',indexName=k,keyValue=v) for k,v in [('teamId','a'),('status','open')]]))
        assert list(map(row_ids,rows['results'])) == [['i1','i2'],['i1','i3']]
        spec = dict(model='Issue',filter=dict(type='eq',field='status',value='open'))
        x = req('explain',dict(spec=spec, analyze=True),'a')
        assert x['done'] and x['counts']['rowsReturned'] == 1 and x['headSeq'] == 5
        assert x['text'].startswith('explain Issue (analyzed)') and 'syncGroups' not in x
        with peer(port,'reader','a') as (send, recv):
            send(type='query',id=1,spec=spec)
            assert [h['id'] for h in recv()['result']['hits']] == ['i1']
            send(type='aggregate',id=2,spec=dict(model='Issue'))
            assert recv()['status'] == 400
    section = Path('../crates/syncbase-server/tests/server.rs').read_text().split('async fn queries_sort_page_count_search_and_aggregate')[1].split('#[tokio::test')[0]
    rows = ast.literal_eval(re.search(r'let rows = (\[.*?\]);',section,re.S)[1])
    specs = [json.loads(raw) for raw in re.findall(r'r#"(\{.*?\})"#',section)]
    with running(exe,directory.parent/(directory.name+'-search')) as (_,port):
        ops = [dict(clientEventId='c-'+k,op=dict(op='put',model='Issue',id=k,syncGroups=[t],fields=dict(teamId=t,status=s,priority=p,title=title))) for k,t,s,p,title in rows]
        assert req('mutate',dict(mutations=ops))['headSeq'] == 5
        for phase in range(2):
            if phase:
                req('/_admin/flush')
            spec = specs[0].copy()
            seen = []
            for _ in range(3):
                page = req('query',spec)
                assert page['total'] == 5
                seen.extend(h['id'] for h in page['hits'])
                if 'nextCursor' not in page:
                    break
                spec['after'] = page['nextCursor']
            assert seen == ['r3','r5','r1','r2','r4']
            assert [h['id'] for h in req('query',specs[1])['hits']] == ['r1','r4']
            assert req('query',specs[2])['total'] == 3
            hits = [h['id'] for h in req('query',specs[3])['hits']]
            assert hits[0] == 'r5' and set(hits) == {'r1','r2','r5'}
            assert [h['id'] for h in req('query',specs[4],'a')['hits']] == ['r1']
            groups = req('aggregate',specs[5],'a')['groups']
            assert {g['columns']['status']:g['columns']['n'] for g in groups} == {'open':2,'done':1}
    return results


def wire(exe, directory):
    section = Path('../crates/syncbase-server/tests/server.rs').read_text().split('async fn http_contract_in_json_and_sbw1')[1]
    def fixture(name):
        return json.dumps(with_rids(json.loads(re.search(r'let '+name+r' = b?r#"(.*?)"#\s*[;.]',section,re.S)[1]))).encode()

    def binary(json_bytes):
        return subprocess.check_output([probe,'bin',directory,json_bytes,'1'])

    responses = []
    with running(exe,directory) as (_,port):
        c = http.client.HTTPConnection('127.0.0.1',port,timeout=5)
        def post(route, body, sbw=False, status=200):
            mime = 'application/x-syncbase-bin' if sbw else 'application/json'
            headers = {'x-user':'u','x-groups':'a,b','accept':mime,'content-type':mime}
            c.request('POST','/sync/'+route,binary(body) if sbw else body,headers)
            r = c.getresponse()
            raw = r.read()
            assert r.status == status, raw
            responses.append(raw)
            return raw

        b = json.loads(post('mutate',fixture('body')))
        assert b['headSeq'] == 2 and len(b['events']) == 2 and b['rejected'][0]['clientEventId'] == 'c3'
        slices = [dict(model='Issue',indexName='teamId',keyValue='a',**named) for named in ({},dict(syncGroups=['b','c']),dict(syncGroups=[]))]
        asked = [('query',fixture('spec')),('aggregate',fixture('narrowed')),('delta',b'{"lastSeq":0,"limit":1}')]
        asked += [(route,json.dumps(dict(body,syncGroups=['c','b'])).encode()) for route, body in [
            ('query',json.loads(fixture('spec'))),('delta',{}),('delta',dict(lastSeq=2)),('bootstrap',{}),('partial',slices[0]),('partial',dict(slices[0],limit=1)),('partial-batch',dict(requests=slices))]]
        for route, body in asked:
            raw = post(route,body)
            named = [r['syncGroups'] for r in json.loads(raw).get('results',[json.loads(raw)])]
            wanted = json.loads(body).get('syncGroups')
            if route == 'partial-batch':
                assert named == [['b'],['b'],[]], named
            else:
                assert named == [covered(['a','b'],wanted)], (route,named)
            # Round-trip SBW1, not JSON: reparsing the JSON score with
            # serde_json can change its low bit. Compare both raw formats
            # across the servers separately below.
            frame = post(route,body,True)
            path = directory.parent/'frame'
            path.write_bytes(frame)
            assert subprocess.check_output([probe,'wire',path,'','1']) == frame
            assert subprocess.check_output([probe,'unwire',path,'','1']) == raw
            if route == 'query' and wanted is None:
                q = json.loads(raw)
                assert q['total'] == 2 and q['hasNext'] and q['hits'][0]['id'] == rid('i2') and q['nextCursor']
        assert b'requires spec.aggregate' in post('aggregate',b'{"spec":{"model":"Issue"}}',status=400)
        post('query',b'{"model":"Nope"}',status=400)
        post('explain',b'{"spec":{"model":"Issue"},"analyze":"yes"}',status=400)
        invalid = [{},dict(op='put'),dict(op='delete',model='Team')]
        invalid.extend(dict(model='Team',id='bad',**body) for body in [
            dict(op='put'),dict(op='delete',syncGroups=[1]),dict(op='delete',syncGroups='a'),
            dict(op='patch',fields=[]),dict(op='sum'),dict(op='batch',ops=[{}]),
            dict(op='crdtUpdate',field='doc',update=[256]),dict(op='crdtUpdate')])
        ops = [dict(clientEventId=f'bad{i}',op=op) for i,op in enumerate(invalid)]
        # Older clients name the ids of writes that they put into one.
        ops[0]['coalescedClientEventIds'] = ['bad0','extra']
        ops.insert(3, mutation('valid','valid',groups=['a']))
        batch = json.loads(post('mutate',json.dumps(with_rids(dict(mutations=ops))).encode()))
        assert len(batch['rejected']) == len(invalid)
        assert batch['headSeq'] == 3 and batch['events'][0]['clientEventId'] == 'valid'
        c.close()
    return responses


def segments(exe, other, directory):
    section = Path('../crates/syncbase-server/tests/server.rs').read_text().split('async fn flush_and_compaction_read_segments_and_tail_together')[1].split('ws.close();')[0]
    patch, delete, *specs = [json.loads(raw) for raw in re.findall(r'r#"(\{.*?\})"#',section)]
    def check(port):
        results = [call(port,'query',spec) for spec in specs]
        assert results[0]['total'] == 250
        expected = [f'r{i:03}' for i in range(250) if i%7 == 3 and i not in (10,11)]
        assert [[h['id'] for h in r['hits']] for r in results[1:]] == [
            ['r010','r999'],['r010','r999'],expected,['r999','r249','r248']]
        counts['segment_reads'] += len(results)

    def issue(i):
        group = 'a' if i%2 == 0 else 'b'
        fields = dict(teamId=group,status='open',priority=i,title=f'word{i%7} common')
        return dict(clientEventId=f'c{i}',op=dict(op='put',model='Issue',id=f'r{i:03}',fields=fields,syncGroups=[group]))

    with running(exe,directory,'--flush-rows','40','--compact-l0','3') as (p,port):
        def describe():
            p.stdin.write(b'describe\n')
            p.stdin.flush()
            assert select.select([p.stdout],[],[],5)[0]
            return p.stdout.readline()

        for batch in range(10):
            ops = [issue(i) for i in range(batch*25,batch*25+25)]
            assert not call(port,'mutate',dict(mutations=ops))['rejected']
            assert call(port,'/_admin/settle')['result'] == 'ok'
        assert b'L1' in describe()
        new = issue(999)
        new['clientEventId'] = 'u3'
        new['op'].update(syncGroups=['a'],fields=dict(teamId='a',status='done',priority=999,title='fresh'))
        ops = [dict(clientEventId='u1',op=patch),dict(clientEventId='u2',op=delete),new]
        assert not call(port,'mutate',dict(mutations=ops))['rejected']
        check(port)
        assert call(port,'/_admin/flush')['result'] == 'ok'
        assert b'0 unflushed rows' in describe()
        check(port)
    with running(other,directory) as (_,port):
        check(port)


def history(exe, other, directory):
    def change(i):
        op = dict(op='put', model='Issue', id=f'r{i}', syncGroups=['a'],
                  fields=dict(title=f'r{i}', teamId='a', status='open', priority=1))
        if i == 6:
            op.update(op='patch', id='r1', syncGroups=['b'], fields={})
        result = call(port,'mutate',dict(mutations=[dict(clientEventId=f'c{i}',op=op)]))
        assert result['headSeq'] == i and not result['rejected']

    def delta(after, expected, group='a', evicted=True, bootstrap=False):
        batch = call(port,'delta',dict(lastSeq=after), group)
        assert batch['rebootstrapRequired'] == bootstrap
        assert [e['seq'] for e in batch['events']] == expected
        assert [(k['id'],k['seq']) for k in batch.get('evictedKeys',[])] == ([('r1',6)] if evicted else [])
        assert batch['syncGroups'] == [group]
        assert batch['headSeq'] == (7 if expected == [7] else 6)
        counts['history'] += 1

    with running(exe,directory,'--delta-retain','2') as (_,port):
        for i in range(1,7):
            change(i)
        delta(4,[5])
        delta(1,[2,3,4,5])
        moved = call(port,'delta',dict(lastSeq=5),'b')['events'][0]
        assert moved['op']['op'] == 'put' and moved['op']['fields']['title'] == 'r1'
        assert moved['syncGroups'] == ['b']
    with running(other,directory,'--delta-retain','2') as (_,port):
        delta(0,[1,2,3,4,5])
        delta(0,[6],'b',False)
        assert call(port,'/_admin/flush')['result'] == 'ok'
        delta(1,[],evicted=False,bootstrap=True)
        delta(6,[],evicted=False)
        change(7)
        delta(6,[7],evicted=False)


def retries(exe, directory):
    with running(exe, directory,'--max-group-mutations','4') as (_,port):
        def issue(n):
            i = n%64
            group = 'b' if i%2 else 'a'
            fields = dict(teamId=group,status='open',priority=i,title='t')
            op = dict(op='put',model='Issue',id=f'r{i:02}',fields=fields,syncGroups=[group])
            return call(port,'mutate',dict(mutations=[dict(clientEventId=f'c{i}',op=op)]))

        with concurrent.futures.ThreadPoolExecutor(32) as pool:
            responses = list(pool.map(issue,range(128)))
        assert not any(r['rejected'] for r in responses)
        assert sum(len(r.get('ackedClientEventIds',[])) for r in responses) == 64
        assert sorted(e['seq'] for r in responses for e in r['events']) == list(range(1,65))
        assert call(port,'query',dict(model='Issue',limit=1,includeTotal=True))['total'] == 64
        assert [e['seq'] for e in call(port,'delta')['events']] == list(range(1,65))
        counts['retry'] += 64


def live(exe, directory):
    with running(exe, directory, '--flush-rows','16','--compact-l0','2') as (_, port):
        with peer(port, 'a', 'a,b', binary=True) as (send, sender), peer(port, 'b', 'a') as (reply, receiver):
            send(type='mutate', mutations=[mutation('m1','x1',groups=['a']),mutation('m2','x2',groups=['b'])])
            assert [e['op']['id'] for e in sender()['batch']['events']] == ['x1','x2']
            b = receiver()['batch']
            assert (b['prevSeq'], b['headSeq'], [e['op']['id'] for e in b['events']]) == (0,2,['x1'])
            call(port, 'mutate', dict(mutations=[mutation('m3','x1','patch')]))
            assert receiver()['batch']['prevSeq'] == 2 and sender()['batch']['headSeq'] == 3
            send(type='mutate', mutations=[mutation('m4','x1','patch',['b'])])
            b = receiver()['batch']
            assert (b['events'],b['headSeq'],b['evictedKeys']) == ([],4,[dict(model='Team',id='x1',seq=4)])
            assert sender()['batch']['events'][0]['op']['op'] == 'put'
            reply(type='mutate', mutations=[mutation('m5','x4',groups=['b'])])
            b = receiver()['batch']
            assert b['headSeq'] == 0 and b['rejected'][0]['clientEventId'] == 'm5'
            h = 0x811c9dc5
            for byte in b'Issue\x1fteamId\x1ft-a':
                h = ((h ^ byte)*0x01000193) & 0xffffffff
            reply(type='subscribe', subscriptions=[h & 0x3fffffff], ackId=7)
            ack = receiver()
            assert (ack['type'],ack['ackId']) == ('subscribed',7)
            def issue(key, team, action='put'):
                op = dict(op=action,model='Issue',id=key,fields=dict(teamId=team),syncGroups=['a'])
                return dict(clientEventId=action+key,op=op)
            send(type='mutate',mutations=[issue('y1','t-a'),issue('y2','t-z')])
            assert [e['op']['id'] for e in receiver()['batch']['events']] == ['y1']
            send(type='mutate',mutations=[issue('y2','t-a','patch')])
            assert [e['op']['id'] for e in receiver()['batch']['events']] == ['y2']
            reply(type='query',id=1,spec=dict(model='Issue',sort=[dict(field='_id')]))
            assert [hit['id'] for hit in receiver()['result']['hits']] == ['y1','y2']
            # For its slices, of which the row that left was none.
            reply(type='delta',lastSeq=0)
            assert [e['op']['id'] for e in receiver()['batch']['events']] == ['y1','y2']
            reply(type='mutate',id='w1',mutations=[issue('z1','t-a')])
            event,result = sorted([receiver(),receiver()],key=lambda x:x['type'])
            assert result['result']['headSeq'] == 8 and event['batch']['events'][0]['op']['id'] == 'z1'
        cursor = 8
        for epoch in range(3):
            put(port, epoch)
            with peer(port, 'watch', 'a,b', cursor) as (request, recv):
                request(type='delta', lastSeq=cursor)
                catchup = recv()['batch']
                assert [e['seq'] for e in catchup['events']] == [cursor+1], catchup
                # The RPC reply does not advance the live broadcast cursor.
                pushed = cursor
                cursor += 1
                with concurrent.futures.ThreadPoolExecutor(8) as pool:
                    written = dict(pool.map(lambda i: put(port, i), range(cursor+1, cursor+33)))
                heard = []
                while len(heard) < 32:
                    batch = recv()['batch']
                    # The server named the head when the peer said hello.
                    assert batch['prevSeq'] == (pushed if heard else pushed+1), batch
                    for e in batch['events']:
                        cursor += 1
                        assert e['seq'] == cursor == written[e['op']['id']]
                        heard.append(e['op']['id'])
                    assert batch['headSeq'] == cursor
                    pushed = cursor
                assert set(heard) == written.keys()
                counts['live'] += len(heard)
                counts['reconnect'] += 1
        # Drop the socket with writes in flight. Recover the unread suffix
        # from the last fully consumed group, including any jobs run meanwhile.
        for cut in random.Random(107).sample(range(1,16),3):
            start = cursor
            with concurrent.futures.ThreadPoolExecutor(8) as pool:
                with peer(port,'watch','a,b',cursor) as (_,recv):
                    pending = [pool.submit(put,port,i) for i in range(start+1,start+33)]
                    while cursor-start < cut:
                        batch = recv()['batch']
                        assert batch['prevSeq'] == cursor
                        for e in batch['events']:
                            cursor += 1
                            assert e['seq'] == cursor
                written = dict(task.result() for task in pending)
            with peer(port,'watch','a,b',cursor) as (send,recv):
                send(type='delta',lastSeq=cursor)
                batch = recv()['batch']
                assert not batch['rebootstrapRequired']
                for e in batch['events']:
                    cursor += 1
                    assert e['seq'] == cursor == written[e['op']['id']]
                assert cursor == start+32 == batch['headSeq']
                counts['interrupted_stream'] += 1


def stall(exe, directory):
    # The syncs of the log are the disk's time, not the jobs', which this measures.
    with running(exe, directory, '--flush-rows', '100', '--compact-l0', '2', '--no-fsync') as (p, port):
        words = 'alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu '*4

        def write(c):
            waits = []
            conn = http.client.HTTPConnection('127.0.0.1', port, timeout=8)
            try:
                for i in range(60):
                    key = f'r{c}-{i}'
                    fields = dict(title=f'{words} {i}', teamId='a', status='open', priority=i)
                    op = dict(op='put', model='Issue', id=key, fields=fields, syncGroups=['a'])
                    start = time.perf_counter()
                    b = call(port, 'mutate', dict(mutations=[dict(clientEventId='c-'+key, op=op)]), conn=conn)
                    waits.append(time.perf_counter()-start)
                    assert not b['rejected'] and b['events'][0]['op']['id'] == key
            finally:
                conn.close()
            return waits

        # The first commit opens the workspace and begins the log, with seven syncs of directories.
        op = dict(op='put', model='Issue', id='first', fields=dict(title='', teamId='a', status='open', priority=0), syncGroups=['a'])
        assert not call(port, 'mutate', dict(mutations=[dict(clientEventId='first', op=op)]))['rejected']
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            waits = sorted(w for ws in pool.map(write, range(8)) for w in ws)
        p99 = waits[len(waits)*99//100]
        assert p99 < .25, p99
        assert call(port,'delta',dict(lastSeq=480))['headSeq'] == 481
        assert call(port,'/_admin/settle')['result'] == 'ok'
        p.stdin.write(b'describe\n')
        p.stdin.flush()
        assert select.select([p.stdout], [], [], 5)[0]
        state = p.stdout.readline()
        assert b'L1' in state, state
        print(exe, 'stall p99 ms', round(p99*1000, 2))
        counts['stall'] += len(waits)


def torn(writer, reader, directory):
    with running(writer, directory) as (p, port):
        assert put(port, 1) == ('1', 1)
        assert put(port, 2) == ('2', 2)
        p.kill()
        p.wait()
    log, = directory.rglob('*.wal')
    with log.open('r+b') as f:
        for _ in range(2):
            f.seek(4 + int.from_bytes(f.read(4), 'little'), 1)
        end = f.tell()
        f.write(b'\x20\x00\x00\x00bad')
    with running(reader, directory) as (_, port):
        assert ids(port) == {'1', '2'}
        assert log.stat().st_size == end
        b = call(port, 'mutate', dict(mutations=[mutation('1','1',groups=['a'])]))
        assert b['ackedClientEventIds'] == ['1'] and not b['events']
        assert put(port, 3) == ('3', 3)
        assert [e['seq'] for e in call(port, 'delta')['events']] == [1,2,3]
        counts['torn'] += 1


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


async def benchmark(port, mode):
    def request(i):
        if mode == 'commit' or (mode == 'mixed' and i%2 == 0):
            key = mode+str(i)
            body = json.dumps(with_rids(dict(mutations=[mutation(key,key,groups=['a'])]))).encode()
            route, check = 'mutate', b'"clientEventId":"'+key.encode()+b'"'
        else:
            key = str(i%128)
            route, body, check = 'partial?model=Team&index=id&value='+rid(key), b'{}', b'"id":"'+rid(key).encode()+b'"'
        return (f'POST /sync/{route} HTTP/1.1\r\nHost: x\r\nx-user: bench\r\nx-groups: a\r\n'
                f'Content-Type: application/json\r\nContent-Length: {len(body)}\r\n\r\n'.encode()+body, check)

    streams = await asyncio.gather(*(asyncio.open_connection('127.0.0.1',port) for _ in range(64)))
    requests = [request(i) for i in range(2048)]

    async def worker(c, r, w):
        for data, check in requests[c::64]:
            w.write(data)
            await w.drain()
            headers = await r.readuntil(b'\r\n\r\n')
            assert headers.startswith(b'HTTP/1.1 200'), headers
            n = int(re.search(rb'content-length: (\d+)',headers.lower())[1])
            body = await r.readexactly(n)
            assert check in body, body

    start = time.perf_counter()
    await asyncio.wait_for(asyncio.gather(*(worker(i,*s) for i,s in enumerate(streams))), 15)
    elapsed = time.perf_counter()-start
    for _, w in streams:
        w.close()
    return round(len(requests)/elapsed)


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
    for i, (a,b) in enumerate(zip(reads(blood,root/'read-b'), reads(rust,root/'read-r'), strict=True)):
        assert a == b, (i,a,b)
        counts['read'] += 1
    for i, (a,b) in enumerate(zip(wire(blood,root/'wire-b'), wire(rust,root/'wire-r'), strict=True)):
        assert a == b, (i,a,b)
        counts['wire'] += 1
    for name, exe in [('blood',blood), ('rust',rust)]:
        history(exe, rust if exe == blood else blood, root/('history-'+name))
        segments(exe, rust if exe == blood else blood, root/('segments-'+name))
        retries(exe, root/('retry-'+name))
        authentication(exe, root/('auth-'+name))
        torn(rust if exe == blood else blood, exe, root/('torn-'+name))
        live(exe, root/('live-'+name))
        stall(exe, root/('stall-'+name))
    chaos(root/'chaos')
    if '--bench' in sys.argv:
        samples = collections.defaultdict(list)
        servers = [('rust',rust), ('blood',blood)]
        for trial in range(3):
            for name, exe in servers:
                with running(exe, root/f'bench-{name}-{trial}') as (_,port):
                    call(port,'mutate',dict(mutations=[mutation(str(i),str(i),groups=['a']) for i in range(128)]))
                    call(port,'/_admin/flush')
                    for mode in ['commit','point','mixed']:
                        samples[name,mode].append(asyncio.run(benchmark(port,mode)))
            servers.reverse()
        for (name,mode), rates in samples.items():
            print(name, mode, sorted(rates)[1], 'req/s', rates)
    print('PASS', dict(counts))
