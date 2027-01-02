"""The same calls to an earlier native library and to the current one, whose answers must be the same text:
SYNCBASE_FFI_PRIOR=... SYNCBASE_FFI_LIB=... python compare/ffi/test_compare.py
SYNCBASE_FFI_SEEDS sets how many random histories (200 for the usual run).
"""
import contextlib
import itertools
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from library import FfiError, Library, Slice, Task, current, load, result, rid, shown

ROOT = Path(__file__).resolve().parents[3]
PRIOR = os.environ.get('SYNCBASE_FFI_PRIOR')
SEEDS = int(os.environ.get('SYNCBASE_FFI_SEEDS', 200))
libs = [Library(PRIOR), current()] if PRIOR else []


def setUpModule():
    if not libs:
        print('SYNCBASE_FFI_PRIOR is not set: nothing is compared', file=sys.stderr)
        raise unittest.SkipTest('SYNCBASE_FFI_PRIOR is not set')
    assert libs[0].c._handle != libs[1].c._handle, 'SYNCBASE_FFI_PRIOR and SYNCBASE_FFI_LIB are the same file'


def js(v):
    return json.dumps(v, ensure_ascii=False, separators=(',', ':'), sort_keys=True)


def ran(f, *args):
    """A call whose answer is not compared, such as an update, which has the random id of its document."""
    f(*args)
    return ()


class Compare(unittest.TestCase):
    def setUp(self):
        self.wrong = []

    def tearDown(self):
        """Fail for every difference at once."""
        if self.wrong:
            self.fail(f'{len(self.wrong)} differences\n' + '\n'.join(self.wrong[:40]))

    def same(self, what, prior, now):
        if prior == now:
            return
        at = max(0, len(os.path.commonprefix([prior, now]))-60)
        self.wrong.append(f'{what}\n   prior   {prior[at:at+300]}\n   current {now[at:at+300]}')

    def both(self, what, f):
        """`f` gets a library."""
        self.same(what, *(f(x) for x in libs))

    def on(self, pair):
        """`both` for two engines, one of each library. It gives the current answer."""
        def compare(what, f):
            a, b = (f(x) for x in pair)
            self.same(what, a, b)
            return b
        return compare


BAD_JSON = [
    '', ' ', '{', '[', '[1', '[1,', '[1,]', '{"a"', '{"a":', '{"a":1', '{"a":1,', '{"a":1,}', '{a:1}', 'nul', 'nulL', 'tru', 'truth', '"abc', r'"a\x"',
    r'"\u12"', r'"\ud800"', r'"\ud800\u0041"', '"a\nb"', '01', '-', '1.', '1e', '1e999', '+1', '1 2', '{} x', '[1 2]', '{"a" 1}', '\n\n  ?', '[1,\n2,\n x]', '\ufeff1',
    '{"a":[{"b":}]}', "'a'", 'NaN', r'"\udc00"',
]
# An update whose text ends early.
CUT = [1, 1, 128, 128, 128, 128, 16, 0, 4, 1, 1, 97, 1, 33, 0]
ISSUES = js(dict(models=dict(Issue=dict(name='Issue', fields=[
    dict(name='title', fieldType='string', fullText=True), dict(name='priority', fieldType='number', indexed=True),
    dict(name='teamId', fieldType='string', indexed=True), dict(name='tags', fieldType='json'),
    dict(name='votes', fieldType='crdt', crdtCodec='pn-counter'), dict(name='body', fieldType='crdt', crdtCodec='yrs')],
    indexes=[dict(name='team_priority', fields=['teamId', 'priority'])]))))


def put(id, title, priority, team):
    return dict(op='put', model='Issue', id=rid(id), sync_groups=[f'team:{team}'], fields=dict(
        title=dict(t='String', v=title), priority=dict(t='I64', v=priority), teamId=dict(t='String', v=team),
        tags=dict(t='Json', v='{"b":1,"a":[2.5,"é"]}')))


def event(seq, op):
    return dict(seq=seq, clientEventId=None, op=op)


PAGE = js(dict(events=[event(41, put('z', 'z', 1, 'eng'))], headSeq=41))  # What follows after `filled`.


def filled(e):
    events = [event(i+1, put(f'i{i:02}', f'Fix "login" flow {i}', i % 7, ['eng', 'ops', 'qa'][i % 3])) for i in range(40)]
    e.apply_server_batch(js(dict(events=events[:25], headSeq=25)))
    e.flush_l0()
    e.apply_server_batch(js(dict(events=events[25:], headSeq=40)))
    e.apply_local('me:1', js(put('local', 'Local \U0001f98a edit', 3, 'eng')))
    e.create_overlay('draft', True)
    return e


def engines():
    return [filled(lib.open(ISSUES)) for lib in libs]


class Script:
    def apply(self, name, model, id, current, payload):
        p = load(payload)
        if p['do'] == 'say':
            return p['text']
        if p['do'] == 'show':
            return js(dict(ops=[dict(op='patch', model='Issue', id=rid('seen'), fields=dict(title=(current or 'none')+payload))]))
        raise Exception('the app\'s "handler" broke\n')


def command(name, payload):
    return libs[0].engine_op_from_client(js(dict(op='command', name=name, model='Issue', id=rid('i01'), payload=payload)))


def after_bold(lib, index):
    d = lib.document()
    d.xml_insert_nodes_json('f', [], 0, '[{"kind":"text","deltas":[{"insert":"bold","attrs":{"b":{}}}]}]')
    d.xml_text_insert('f', [0], index, 'end')
    return d.get_xml_fragment_json('f')


class CallTest(Compare):
    def test_malformed_json_is_refused_with_the_same_text(self):
        for bad in BAD_JSON:
            self.both(f'eval_sync_groups {bad!r}', lambda lib: result(lib.eval_sync_groups, bad, '{}'))
            self.both(f'encode_wire_json {bad!r}', lambda lib: result(lib.encode_wire_json, bad))
            self.both(f'engine_op_from_client {bad!r}', lambda lib: result(lib.engine_op_from_client, bad))
            self.both(f'engine_rows_from_server {bad!r}', lambda lib: result(lib.engine_rows_from_server, bad))
            self.both(f'schema_json_from_lockfile {bad!r}', lambda lib: result(lib.schema_json_from_lockfile, bad))
            self.both(f'open {bad!r}', lambda lib: result(ran, lib.open, bad))
            self.both(f'xml_insert {bad!r}', lambda lib: shown(ran, lib.document().xml_insert_nodes_json, 'f', [], 0, bad))
            self.both(f'open_with_commands {bad!r}', lambda lib: result(ran, lib.open_with_commands, ISSUES, None, bad, []))
        on = self.on(engines())
        for bad in BAD_JSON:
            on(f'query {bad!r}', lambda e: shown(e.query_json, bad))
            on(f'filter {bad!r}', lambda e: shown(e.query_json, '{"model":"Issue"}', bad))
            on(f'apply_local {bad!r}', lambda e: shown(e.apply_local, 'x', bad))
            on(f'batch {bad!r}', lambda e: shown(e.apply_server_batch, bad))
            on(f'hydrate {bad!r}', lambda e: shown(e.hydrate_rows, bad))
            on(f'evict {bad!r}', lambda e: shown(e.evict_rows, bad))

    def test_engine_calls_answer_the_same_text(self):
        pair = engines()
        on = self.on(pair)

        def value(v):
            return dict(t='String', v=v)
        on('scan_model', lambda e: shown(e.scan_model, 'Issue'))
        on('scan_model Nope', lambda e: shown(e.scan_model, 'Nope'))
        on('get', lambda e: shown(e.get, 'Issue', rid('i03')))
        on('get none', lambda e: shown(e.get, 'Issue', rid('zz')))
        on('get Nope', lambda e: shown(e.get, 'Nope', rid('zz')))
        for index, key in [('teamId', 'eng'), ('teamId', 'none'), ('title', 'x'), ('nope', 'x'), ('team_priority', 'eng\x1f3'), ('priority', '3')]:
            on(f'scan_index {index} {key}', lambda e: shown(e.scan_index, 'Issue', index, key))
            for lo, hi, limit, down in [(None, None, None, False), (key, None, 4, True), (None, key, 3, False), (key, key, None, False), ('a', 'b', 0, False)]:
                on(f'range {index} {lo} {hi} {limit} {down}', lambda e: shown(e.scan_index_range, 'Issue', index, lo, hi, down, not down, limit, down))
        on('scan_index Nope', lambda e: shown(e.scan_index, 'Nope', 'a', 'b'))
        on('scan_index_range Nope', lambda e: shown(e.scan_index_range, 'Nope', 'a', None, None, True, True, None, False))
        for field, words, limit in [('title', 'login', None), ('title', 'LOGIN flow 1', 2), ('title', '', None), ('title', 'x', 0), ('teamId', 'eng', None), ('nope', 'x', None), ('', 'x', None)]:
            on(f'search {field} {words} {limit}', lambda e: shown(e.search_full_text, 'Issue', field, words, limit))
        on('search Nope', lambda e: shown(e.search_full_text, 'Nope', 'a', 'b', None))

        deep = dict(type='all')
        for _ in range(40):
            deep = dict(type='not', clause=deep)

        def eq(field):
            return dict(type='eq', field=field, value=value('eng'))

        def measures(n):
            return [dict(name=f'm{i}', kind='countAll') for i in range(n)]
        issues = [
            dict(),
            dict(filter=eq('teamId'), sort=[dict(field='priority', direction='desc'), dict(field='title')], limit=3, includeTotal=True),
            dict(filter=dict(type='text', query='login 1'), sort=[dict(field='_score', direction='desc')], limit=4),
            dict(filter=eq('')),
            dict(filter=eq('a\0b')),
            dict(filter=deep),
            dict(filter=dict(type='or', clauses=[dict(type='all')]*1100)),
            dict(filter={'type': 'in', 'field': 'teamId', 'values': [value('x')]*1025}),
            dict(filter=dict(type='range', field='priority')),
            dict(filter=dict(type='range', field='priority', gt=value('a'), gte=value('a'))),
            dict(filter=dict(type='range', field='priority', lt=value('a'), lte=value('a'))),
            dict(filter=dict(type='range', field='priority', lt=dict(t='Null'))),
            dict(filter=dict(type='wat')),
            dict(limit=0),
            dict(limit=100001),
            dict(sort=[dict(field='title')]*16),
            dict(distinctBy='teamId', sort=[dict(field='priority')]),
            dict(distinctBy=''),
            dict(distinctBy='nope'),
            dict(distinctBy='votes'),
            dict(after=dict(version=1, model='Issue', bindingHash='x', sortValues=[], lastId='a')),
            dict(aggregate=dict(measures=[])),
            dict(aggregate=dict(measures=measures(17))),
            dict(aggregate=dict(measures=[dict(name='s', kind='sum')])),
            dict(aggregate=dict(measures=[dict(name='s', kind='min', field='priority', elements=True)])),
            dict(aggregate=dict(measures=measures(1), limit=0)),
            dict(aggregate=dict(measures=measures(1), orderBy=[dict(field='a')]*17)),
            dict(aggregate=dict(measures=measures(1), groups=[dict(name='g', field='teamId', form='value')]*9)),
            dict(sort=[dict(field='a')], aggregate=dict(measures=measures(1))),
            dict(aggregate=dict(groups=[dict(name='team', field='teamId', form='value')], orderBy=[dict(field='team')],
                                measures=[dict(name='n', kind='countAll'), dict(name='avg', kind='avg', field='priority'), dict(name='max', kind='max', field='title')])),
        ]
        nobody = js(dict(syncGroups=['team:eng'], subscriptions=[]))
        for spec in [dict(model=''), dict(model='Nope'), [], *(dict(model='Issue', **s) for s in issues)]:
            s = js(spec)
            for allowed in [None, '', nobody]:
                short = f'{s[:200]} for {allowed}'
                on(f'query {short}', lambda e: shown(e.query_json, s, allowed))
                on(f'count {short}', lambda e: shown(e.count_query_json, s, allowed))
                on(f'aggregate {short}', lambda e: shown(e.aggregate_json, s, allowed))
                on(f'explain {short}', lambda e: shown(e.explain_json, s, allowed, False))
                on(f'overlay query {short}', lambda e: shown(e.query_in_overlay_json, 'draft', s, allowed))
                on(f'overlay count {short}', lambda e: shown(e.count_query_in_overlay_json, 'draft', s, allowed))
                on(f'overlay aggregate {short}', lambda e: shown(e.aggregate_in_overlay_json, 'draft', s, allowed))
                on(f'overlay explain {short}', lambda e: shown(e.explain_in_overlay_json, 'draft', s, allowed, True))
        on('query nope', lambda e: shown(e.query_in_overlay_json, 'nope', '{', None))
        on('filter shape', lambda e: shown(e.query_json, '{"model":"Issue"}', '[]'))

        nested = put('n', 'n', 1, 'eng')
        for _ in range(40):
            nested = dict(op='batch', model='Issue', id=rid('n'), ops=[nested])

        def op(kind, id, **more):
            return dict(op=kind, model='Issue', id=rid(id), **more)
        for w in [
            put('w1', 'one', 1, 'eng'),
            op('patch', 'i01', fields=dict(priority=dict(t='F64', v=2.5)), sync_groups=None),
            op('delete', 'i02'),
            op('batch', 'i03', ops=[put('i03', 'b', 9, 'qa'), op('delete', 'i04')], sync_groups=['z', 'a']),
            op('crdtUpdate', 'i05', field='votes', update=[1, 2, 3]),
            op('crdtCheckpoint', 'i05', field='votes', checkpoint=[1], covered_seq=3),
            op('command', 'i05', name='nope', payload=dict(t='Null')),
            op('batch', 'i03', ops=[op('command', 'i05', name='deep', payload=dict(t='Null'))]),
            nested,
            op('put', 'i03', fields={}, sync_groups=None),
            dict(op='wat'),
            {},
        ]:
            short = js(w)[:200]
            on(f'apply_local {short}', lambda e: shown(e.apply_local, 'me:9', js(w)))
            on(f'to draft {short}', lambda e: shown(e.apply_local_to_overlay, 'draft', 'me:10', js(w)))
            on(f'as event {short}', lambda e: shown(e.apply_server_batch, js(dict(events=[event(e.head_seq()+1, w)], headSeq=e.head_seq()+1))))
            on(f'after {short}', lambda e: f"{e.head_seq()} {e.pending_mutations_json()} {e.scan_model('Issue')}")
        on("overlay ''", lambda e: shown(e.create_overlay, '', False))
        on('overlay taken', lambda e: shown(e.create_overlay, 'draft', False))
        on('overlay b', lambda e: shown(e.create_overlay, 'b é', False))
        on('to nope', lambda e: shown(e.apply_local_to_overlay, 'nope', 'x', js(put('a', 'a', 1, 'a'))))
        on('list', lambda e: shown(e.list_overlays))
        on('promote nope', lambda e: shown(e.promote_overlay, 'nope'))
        on('promote', lambda e: shown(e.promote_overlay, 'draft'))
        on('discard', lambda e: shown(e.discard_overlay, 'draft'))
        on('evict', lambda e: shown(e.evict_rows, js([dict(model='Issue', id=rid('i10')), dict(model='Issue', id=rid('none'))])))
        on('evict shape', lambda e: shown(e.evict_rows, '[1]'))
        on('purge', lambda e: shown(e.purge_unauthorized_rows, ['team:eng', 'team:qa']))
        on('version', lambda e: shown(e.set_schema_version, 7))
        on('flush', lambda e: shown(e.flush_l0))
        on('compact', lambda e: shown(e.compact_all, 5))
        on('flush none', lambda e: shown(e.flush_l0))
        rows = pair[0].scan_model('Issue')
        on('hydrate', lambda e: shown(e.hydrate_rows, rows, 90))
        on('hydrate shape', lambda e: shown(e.hydrate_rows, '[[1,2]]', None))
        on('state', lambda e: f"{e.head_seq()} {e.schema_version()} {e.scan_model('Issue')}")

    def test_documents_answer_the_same_text(self):
        nodes = js([
            dict(kind='element', tag='p', attrs=dict(level=2, on=True, s='x', n=None, o=dict(b=1, a=2)),
                 children=[dict(kind='text', deltas=[dict(insert='Hello '), dict(insert='w\U0001f98arld', attrs=dict(bold={}, link=dict(href='x')))])]),
            dict(kind='text', deltas=[dict(insert='loose')])])

        def script(lib):
            d = lib.document()

            def seen():
                return f"{d.get_xml_fragment_json('f')} {d.get_xml_fragment_plain_text('f')} {d.get_text('t')!r}"

            def tell(f, *args):
                log.append(shown(ran, f, 'f', *args))
            log = []
            tell(d.xml_insert_nodes_json, [], 0, nodes)
            log.append(seen())
            for p in [[], [0], [0, 0], [1], [9], [0, 9], [1, 0]]:
                log.append(f'{p}')
                tell(d.xml_text_insert, p, 3, '+é', '{"i":true}')
                tell(d.xml_text_insert, p, 4, 'end', None)
                tell(d.xml_text_insert, p, 0, 'x', '[]')
                tell(d.xml_text_insert, p, 0, 'x', '{')
                tell(d.xml_text_format, p, 1, 4, '{"bold":{},"i":null}')
                tell(d.xml_text_format, p, 1, 4, '7')
                tell(d.xml_text_delete, p, 1, 2)
                tell(d.xml_text_delete, p, 500, 2)
                tell(d.xml_set_element_attr, p, 'k', '{"z":1,"a":[1.5]}')
                tell(d.xml_set_element_attr, p, 'k', '{')
                tell(d.xml_insert_nodes_json, p, 77, '[{"kind":"element","tag":"q"}]')
                tell(d.xml_delete_children, p, 5, 9)
                # A position has the random id of the document.
                for index, assoc in [(1, -1), (5000, 0)]:
                    log.append(shown(lambda: d.xml_relative_position_json('f', p, index, assoc) is not None))
                log.append(seen())
            for bad in ['{}', '[1]', '[{"kind":"x"}]', '[{"kind":"element"}]', '[{"kind":"text","deltas":[{}]}]', '{"kind":"element","tag":"p"}', 'null', '3']:
                tell(d.xml_insert_nodes_json, [], 0, bad)
                tell(d.xml_replace_fragment_json, bad)
                log.append(shown(d.xml_resolve_relative_position_json, 'f', bad))
            tell(d.xml_replace_fragment_json, nodes)
            d.set_text('t', 'a\U0001f98ab\0c')
            d.insert_text('t', 900, '\r\n')
            d.delete_text('t', 1, 2)
            log.append(seen())
            return log
        logs = [script(lib) for lib in libs]
        self.assertEqual(*map(len, logs))
        for i, (a, b) in enumerate(zip(*logs)):
            self.same(f'document, line {i}', a, b)
        for data in [[], [0], [0, 0], [1], [255]*3, [255]*12, [1, 1, 1, 0, 4], [0, 5], [2, 0], [0, 1, 128, 128, 128, 128, 16, 1, 0, 1], CUT]:
            self.both(f'apply {data}', lambda lib: shown(lib.document().apply_update, data))
            self.both(f'from {data}', lambda lib: result(ran, lib.document, bytes(data)))
            self.both(f'diff {data}', lambda lib: shown(lib.document().encode_diff, data))
            self.both(f'merge {data}', lambda lib: result(lib.merge_yrs_updates, [data]))
            self.both(f'merge twice {data}', lambda lib: result(lib.merge_yrs_updates, [data, data]))
        self.both('merge none', lambda lib: result(lib.merge_yrs_updates, []))

    def test_state_vectors_may_have_more_behind_them(self):
        for data in [[0, 0], [0, 5], [1, 1, 1, 0, 4]]:
            self.both(f'diff {data}', lambda lib: shown(lib.document().encode_diff, data))

    def test_diffs_of_documents_are_the_same(self):
        """What peers lack of a document of few and of many clients, for good vectors and damaged ones."""
        whole = libs[0].document()
        for clients in range(1, 40):
            # The same bytes for both, as each new document takes a client id of its own.
            vector, more = whole.encode_state_vector(), libs[0].document()
            more.insert_text('t', 0, f'client {clients}')
            if clients % 3 == 0:
                more.delete_text('t', 1, 2)
            whole.apply_update(more.encode_state_as_update())
            known, every = whole.encode_state_as_update(), whole.encode_state_vector()
            on = self.on([lib.document(known) for lib in libs])
            vectors = [b'', bytes([0]), bytes([0, 7]), bytes([1, 5, 3]), bytes([1, 128, 128, 128, 128, 16, 1]), bytes([200]), vector, every, every+b'more']
            for n in range(0, len(every), 1+len(every)//12):
                vectors += every[:n], every[:n]+bytes([every[n] ^ 1])+every[n+1:]
            for v in vectors:
                on(f'{clients} clients: {list(v)}', lambda d: shown(d.encode_diff, v))

    def test_text_at_the_end_of_bold_text_is_bold(self):
        self.both('insert at 4', lambda lib: after_bold(lib, 4))

    def test_text_past_the_end_of_bold_text_is_bold(self):
        self.both('insert at 99', lambda lib: after_bold(lib, 99))

    def test_frames_of_long_lists_and_numbers_are_the_same(self):
        """Where the short way to a frame ends: long lists and objects, numbers of more digits, `$bytes`."""
        def many(n):
            return '[' + ','.join(['7']*n) + ']'

        def names(n):
            return '{' + ','.join(f'"k{i}":{i}' for i in range(n)) + '}'
        numbers = '[0,-0,7,-7,999999999,1000000000,2147483647,2147483648,4294967296,0.5,1e3,10E-1]'
        for j in [many(127), many(128), many(300), names(127), names(128), numbers, f'[{many(3)},{names(200)}]',
                  '{"a":[{"$bytes":[1,2]},{"$bytes":[]}],"$bytes":3}', r'{"\u0024bytes":[9]}', ' [ 1 , {} , [] ] ',
                  '[01]', '[1,]', '[1] 2', r'["\ud800"]', '[1']:
            self.both(f'encode {j}', lambda lib: result(lib.encode_wire_json, j))

    def test_groups_of_odd_rows_are_the_same(self):
        """Where the short way to the groups of a row ends: escapes, long numbers, lists, equal names."""
        values = ['1', '0', '-0', '-7', '999999999', '1000000000', '12345678901234567890', '1.50', '1e3', '1e999', '01', 'true', 'false', 'null', 'tru',
                  '""', '"x y"', '"é{b}"', r'"a\n\""', r'"\ud800"', '"\x7f"', '"\n"', '[]', '[1,null,"q"]', '[1e999]', '{"b":2}']
        templates = ['["a:{a}"]', '[ "{a}{b}" , "{b","{}","{{a}}","{a b}",""]', r'["\u007ba}","{a}\n"]', '["é{aé}{A_1}"]', '[]', '["{a}",]', '["{a}"] 1', '["{a}",1]', '["{b}"']
        for v in values:
            rows = ['{"a":%s}' % v, ' { "a" : 5 , "b" : %s , "a" : "last" } ' % v, r'{"\u0061":%s,"A_1":2}' % v, '{"a":%s}}' % v, '{"a":%s,}' % v, '{"a":%s' % v]
            for t in templates:
                for row in rows:
                    self.both(f'groups {t} of {row}', lambda lib: result(lib.eval_sync_groups, t, row))
        for n in [126, 127, 128]:
            row = '{"b":1,"a":' + '['*n + ']'*n + '}'
            self.both(f'groups {n} deep', lambda lib: result(lib.eval_sync_groups, '["{b}"]', row))

    def test_functions_answer_the_same_text(self):
        odd = '{"a":1.5,"a":[1,null,{}]}'
        for j in ['1', '1.0', '-0.0', '1e300', '123456789012345678901', '18446744073709551615', '-9223372036854775808', '[]', '{}', '{"b":1,"a":{"$bytes":[1,2]}}', '{"$bytes":[256]}',
                  '{"$bytes":1}', '{"$bytes":[1],"x":1}', '{"$bytes":[-1]}', '{"a":1,"a":2}', r'"\u0000\ud83e\udd8a"', 'null']:
            self.both(f'encode {j}', lambda lib: result(lib.encode_wire_json, j))
            self.both(f'round {j}', lambda lib: result(lambda: lib.decode_wire_json(lib.encode_wire_json(j))))
            self.both(f'op {j}', lambda lib: result(lib.engine_op_from_client, j))
            self.both(f'rows {j}', lambda lib: result(lib.engine_rows_from_server, j))
            self.both(f'batch {j}', lambda lib: result(lib.engine_batch_from_server, j, 3))
            self.both(f'spec {j}', lambda lib: result(lib.engine_query_spec_from_client, j))
            self.both(f'mutations {j}', lambda lib: result(lib.client_mutations_from_engine, j))
            self.both(f'client rows {j}', lambda lib: result(lib.client_rows_from_engine, j))
            self.both(f'result {j}', lambda lib: result(lib.client_query_result_from_engine, j, 'M'))
            self.both(f'lock {j}', lambda lib: result(lib.schema_json_from_lockfile, j))
            self.both(f'groups of {j}', lambda lib: result(lib.eval_sync_groups, j, odd))
            self.both(f'groups of [{j},..]', lambda lib: result(lib.eval_sync_groups, r'["é{a}\n{}",%s]' % j, odd))
            self.both(f'groups {j}', lambda lib: result(lib.eval_sync_groups, '["a:{b}","{x}","{"]', j))
            for op in ['increment', 'set', 'setAdd', 'setRemove', 'append', 'serverOnly', 'wat']:
                ir = js(dict(kind=op, field='a', byPayloadField='b', fromPayloadField='b', payloadField='b'))
                self.both(f'command {op} {j}', lambda lib: result(lib.eval_declarative_command, ir, j, '{"b":2}'))
        frame = libs[0].encode_wire_json('{"a":[1,2.5,"xyz",null,true]}')
        for n in range(len(frame)):
            self.both(f'decode {n}', lambda lib: result(lib.decode_wire_json, frame[:n]))
            for x in [0, 9, 10, 255]:
                self.both(f'decode {n}={x}', lambda lib: result(lib.decode_wire_json, frame[:n]+bytes([x])+frame[n+1:]))
        for codec in ['pn_counter', 'pn-counter', 'lww_set', 'fractional-order', 'yrs', '']:
            for u in ['{}', '{"p":{"a":1},"n":{}}', '{"p":{"a":"x"},"n":{}}', '{"adds":{"a":1},"removes":{}}', '{"positions":{"a":{"key":"a0","ts":1}}}', '{"positions":{"a":{}}}', '[1]']:
                self.both(f'merge {codec} {u}', lambda lib: result(lambda: lib.merge_builtin_crdt(codec, [lib.encode_wire_json(u), b''])))
            self.both(f'merge {codec} junk', lambda lib: result(lib.merge_builtin_crdt, codec, [[1, 2, 3]]))
        rooms = '{"lockfileVersion":1,"ir":{"models":[{"name":"M","scope":{"kind":"s","parent":"P","foreignKey":"f"}},{"name":"P","scope":null}]}}'
        self.both('lock with rooms', lambda lib: result(lib.schema_json_from_lockfile, rooms))
        for lock in ['canvas', 'spreadsheet', 'docs']:
            text = (ROOT/'examples'/lock/'syncbase.lock.json').read_text()
            self.both(lock, lambda lib: result(lib.schema_json_from_lockfile, text))

    def test_handlers_fail_with_the_same_text(self):
        commands = js([dict(name='run', op=dict(kind='serverOnly')), dict(name='later', op=dict(kind='serverOnly')),
                       dict(name='up', op=dict(kind='increment', field='priority', byPayloadField='by'))])
        on = self.on([filled(lib.open_with_commands(ISSUES, None, commands, ['run'], Script())) for lib in libs])
        for s in ['', '{', '3', '{}', '{"error":"no"}', '{"error":{"b":1,"a":2}}', '{"error":null}', '{"ops":3}', '{"ops":[]}', '{"ops":[3]}', '{"ops":[{"op":"wat"}]}',
                  '{"ops":[{"op":"put","model":"Issue","id":"n","fields":{"title":"x"}}]}', '{"ops":[{"op":"command","name":"up","model":"Issue","id":"n","payload":1}]}',
                  '{"ops":[{"op":"batch","model":"Issue","id":"n","ops":[{"op":"command","name":"nope","model":"Issue","id":"n","payload":1}]}]}',
                  # Ops that no new write may be, though commands made them.
                  '{"ops":[{"op":"delete","model":"Issue","id":"n"},{"op":"patch","model":"Issue","id":"short","fields":{}}]}',
                  '{"ops":[{"op":"delete","model":"Issue","id":"n"},{"op":"patch","model":"Issue","id":"n","fields":{"votes":1}}]}',
                  '{"ops":[{"op":"crdtUpdate","model":"Issue","id":"n","field":"title","update":[1]}]}',
                  '{"ops":[{"op":"crdtUpdate","model":"Issue","id":"n","field":"body","update":[1,2,3]}]}',
                  '{"ops":[{"op":"crdtUpdate","model":"Issue","id":"n","field":"votes","update":[1,2,3]}]}',
                  '{"ops":[{"op":"crdtUpdate","model":"Issue","id":"n","field":"body","update":%s}]}' % js(CUT)]:
            s = s.replace('"id":"n"', f'''"id":"{rid('n')}"''')
            say = command('run', dict(do='say', text=s))
            on(f'say {s}', lambda e: shown(e.apply_local, 'me:2', say))
            on(f'say to a draft {s}', lambda e: shown(e.apply_local_to_overlay, 'draft', 'me:2', say))
        show = command('run', dict(do='show', z=[1, dict(b=2, a=1.5)]))
        on('show', lambda e: shown(e.apply_local, 'me:3', show))
        gone = command('run', dict(do='show')).replace(rid('i01'), rid('gone'))
        on('payload', lambda e: shown(e.apply_local, 'me:3', gone))
        up = command('up', dict(by=3))
        on('up', lambda e: shown(e.apply_local, 'me:4', up))
        on('up by text', lambda e: shown(e.apply_local, 'me:4', command('up', dict(by='x'))))
        on('later', lambda e: shown(e.apply_local, 'me:5', up.replace('"up"', '"later"')))
        say = load(command('run', dict(do='say', text='{}')))
        on('batch', lambda e: shown(e.apply_server_batch, js(dict(events=[event(41, say)], headSeq=41))))
        on('before', lambda e: e.scan_model('Issue'))
        on('throw', lambda e: shown(e.apply_local, 'me:6', command('run', dict(do='throw'))))
        on('after a throw', lambda e: shown(e.apply_local, 'me:7', js(put('p', 'p', 1, 'eng'))))
        on('get after a throw', lambda e: shown(e.get, 'Issue', rid('i01')))
        on('numbers after a throw', lambda e: f'{e.head_seq()} {e.schema_version()}')

    def files(self, f):
        """`f` gets a new directory and what opens a replica somewhere below it."""
        def run(lib):
            with tempfile.TemporaryDirectory() as d:
                return f(Path(d), lambda at: lib.open(ISSUES, str(at))).replace(d, 'DIR')
        self.both(f.__name__, run)

    def test_file_stores_fail_with_the_same_text(self):
        @self.files
        def a_file_in_place_of_the_directory(d, opened):
            (d/'x').write_text('')
            return result(ran, opened, d/'x')

        @self.files
        def a_file_in_place_of_the_parent(d, opened):
            (d/'x').write_text('')
            return result(ran, opened, d/'x/y')

        @self.files
        def a_flush_without_the_directory(d, opened):
            e = filled(opened(d/'a/b'))
            shutil.rmtree(d/'a')
            return shown(e.flush_l0)

        @self.files
        def a_compaction_without_the_objects(d, opened):
            e = filled(opened(d))
            shutil.rmtree(d/'objects')
            return shown(e.compact_all, 0)

        @self.files
        def an_open_without_the_segments(d, opened):
            filled(opened(d)).let_go()
            for f in (d/'objects').glob('seg*'):
                f.unlink()
            return result(ran, opened, d)

        @self.files
        def a_batch_without_the_log(d, opened):
            e = filled(opened(d))
            shutil.rmtree(d/'wal')
            return shown(e.apply_server_batch, PAGE)

        @self.files
        def a_file_in_place_of_the_log(d, opened):
            e = filled(opened(d))
            shutil.rmtree(d/'wal')
            (d/'wal').write_text('')
            return shown(e.set_schema_version, 4)

        if sys.platform == 'linux':
            @self.files
            def a_log_that_takes_no_more(d, opened):
                """A write that fails knows only the descriptor, but the error names the file."""
                e, log = filled(opened(d)), d/'wal/wal.jsonl'
                log.unlink()
                # It takes nothing but a number, and unlike `/dev/full` it can be read afterwards.
                log.symlink_to('/proc/self/oom_score_adj')
                said = shown(e.apply_server_batch, PAGE)
                self.assertIn('wal.jsonl: ', said)
                return said

        @self.files
        def a_manifest_that_cannot_be_saved(d, opened):
            """The log takes the event, the save fails, and so do later writes until a reopen."""
            e, manifest = filled(opened(d)), d/'wal/manifest.json'
            manifest.unlink()
            (manifest/'x').mkdir(parents=True)
            self.assertRegex(shown(e.apply_server_batch, PAGE), '^error')
            return shown(e.apply_server_batch, PAGE)

    def test_deep_nesting_is_refused_with_the_same_text(self):
        """On a stack of 512 KB, as Apple's threads other than the first have. A development build needs
        more: SYNCBASE_FFI_STACK_KB=8192."""
        before = threading.stack_size(int(os.environ.get('SYNCBASE_FFI_STACK_KB', 512)) << 10)
        try:
            task = Task(self.nest)
        finally:
            threading.stack_size(before)
        task.result()

    def nest(self):
        on = self.on(engines())
        for n in [100, 126, 127, 128, 129, 200, 1000, 200_000]:
            for start, core, end in [('[', '1', ']'), ('{"a":', '1', '}'), ('[{"a":', '[]', '}]')]:
                s, name = start*n + core + end*n, f'{n} {start}'
                self.both(f'encode {name}', lambda lib: result(ran, lib.encode_wire_json, s))
                self.both(f'round {name}', lambda lib: result(lambda: len(lib.decode_wire_json(lib.encode_wire_json(s)))))
                self.both(f'groups {name}', lambda lib: result(lib.eval_sync_groups, '["a"]', s))
                self.both(f'op {name}', lambda lib: result(lambda: len(lib.engine_op_from_client('{"op":"put","model":"Issue","id":"a","fields":{"tags":%s}}' % s))))
                self.both(f'lock {name}', lambda lib: result(lib.schema_json_from_lockfile, s))
                self.both(f'xml {name}', lambda lib: shown(ran, lib.document().xml_insert_nodes_json, 'f', [], 0, s))
                on(f'query {name}', lambda e: shown(e.query_json, s))
                on(f'apply {name}', lambda e: shown(e.apply_local, 'a', s))
                on(f'batch {name}', lambda e: shown(e.apply_server_batch, s))
            fewer = min(n, 1000)
            for kind, start, end in [('not', '{"type":"not","clause":', '}'), ('and', '{"type":"and","clauses":[', ']}')]:
                spec = '{"model":"Issue","filter":%s}' % (start*fewer + '{"type":"all"}' + end*fewer)
                on(f'filter {kind} {n}', lambda e: shown(e.count_query_json, spec))
                self.both(f'client filter {kind} {n}', lambda lib: result(lambda: len(lib.engine_query_spec_from_client(spec))))
            op = '{"op":"batch","model":"Issue","id":"%s","ops":[' % rid('n')*fewer + js(put('n', 'n', 1, 'eng')) + ']}'*fewer
            on(f'batches {n}', lambda e: shown(e.apply_local, 'b', op))
            nodes = '[{"kind":"element","tag":"p","children":'*n + '[]' + '}]'*n

            def insert(lib):
                d = lib.document()
                return f"{shown(ran, d.xml_insert_nodes_json, 'f', [], 0, nodes)} {d.get_xml_fragment_json('f')}"
            self.both(f'nodes {n}', insert)
        for n in [60, 63, 64, 65, 127, 128, 129, 1000, 100_000]:
            frame = b'SBW\1' + bytes([8, 1])*n + bytes([4, 1, 0, 0, 0])
            self.both(f'frame {n}', lambda lib: result(lambda: len(lib.decode_wire_json(frame))))

        def tall(lib):
            d = lib.document()
            for n in range(400):
                d.xml_insert_nodes_json('f', [0]*n, 0, '[{"kind":"element","tag":"p"}]')
            again = lib.document(d.encode_state_as_update())
            whole = d.get_xml_fragment_json('f')
            self.assertEqual(whole, again.get_xml_fragment_json('f'))
            again.xml_delete_children('f', [], 0, 1)
            return f"{whole} {again.get_xml_fragment_json('f')}"
        self.both('tall document', tall)


# What a client keeps of the server's rows, and the writes it has yet to send: the same random histories
# on both libraries, on files that change hands, break, or are left behind by a kill.

ALL = (1 << 64)-1


class Rng:
    def __init__(self, seed):
        self.s = seed*0x9e3779b97f4a7c15 & ALL | 1

    def below(self, n):
        s = self.s
        s ^= s << 13 & ALL
        s ^= s >> 7
        s ^= s << 17 & ALL
        self.s = s
        return ((s*0x2545f4914f6cdd1d & ALL) >> 32) % n

    def one_in(self, n):
        return self.below(n) == 0

    def pick(self, items):
        return items[self.below(len(items))]

    def some(self, items):
        """Some of `items`, in their order."""
        return [x for x in items if self.one_in(2)]


PARTITIONS = ['p1', 'p2', 'p3']
GROUPS = ['g1', 'g2', 'g3', 'é']
LISTS = ['l1', 'l2', 'l3', '', 'ü\x1fx']
FIELDS = [dict(name='listId', fieldType='string', indexed=True), dict(name='title', fieldType='string', fullText=True), dict(name='rank', fieldType='number'),
          dict(name='votes', fieldType='crdt', crdtCodec='pn-counter'), dict(name='body', fieldType='crdt', crdtCodec='yrs')]
CARDS = js(dict(models={name: dict(name=name, loadStrategy=load, fields=FIELDS, indexes=[dict(name='list_rank', fields=['listId', 'rank'])])
                        for name, load in [('Card', 'partial'), ('Note', 'partial'), ('Board', 'instant')]}))
COMMANDS = js([dict(name='later', op=dict(kind='serverOnly')), dict(name='up', op=dict(kind='increment', field='rank', byPayloadField='by'))])


class Makes:
    """`make` puts another row beside the one it is run on."""
    def apply(self, name, model, id, current, payload):
        p = load(payload)
        if p.get('fail') is not None:
            return js(dict(error=p['fail']))
        return js(dict(ops=[dict(op='patch', model=model, id=id, fields=dict(title='made')), dict(op='put', model='Note', id=p['other'], fields=dict(listId='l1', rank=1))]))


def replica(lib, directory):
    """An engine with a load that fills beside it, and a token of some time ago."""
    e = lib.open_with_commands(CARDS, str(directory), COMMANDS, ['make'], Makes())
    e.loading, e.token = None, 0
    return e


def close(*engines):
    for e in engines:
        if e.loading:
            e.loading.let_go()
        e.let_go()


@contextlib.contextmanager
def rooms(n=2):
    """Directories that go away again, in memory where the system has such a place."""
    with tempfile.TemporaryDirectory(dir='/dev/shm' if os.access('/dev/shm', os.W_OK) else None) as d:
        dirs = [Path(d, str(i)) for i in range(n)]
        for x in dirs:
            x.mkdir()
        yield dirs


def text(s):
    return dict(t='String', v=s)


def key(r):
    return dict(model=r.pick(['Card', 'Card', 'Card', 'Note', 'Board']), id=rid(f'r{r.below(12)}'))


def values(r):
    out = {}
    if not r.one_in(3):
        out['listId'] = text(r.pick(LISTS))
    if r.one_in(2):
        out['title'] = text(f'word{r.below(9)} "x"')
    if r.one_in(2):
        out['rank'] = dict(t='I64', v=r.below(5))
    return out


def row(r, about):
    """A row as a bootstrap or a list has it, `[key, row]`."""
    seq = 1+r.below(about+4)
    fields = {name: dict(seq=1+r.below(seq), value=dict(kind='Scalar', data=v)) for name, v in values(r).items()}
    if r.one_in(8):
        fields['body'] = dict(seq=seq, value=dict(kind='Crdt', data=dict(checkpoint=[], updates=[[seq, [0, 0]]])))
    out = dict(fields=fields, updated_seq=seq, sync_groups=r.some(GROUPS), deleted_at=seq if r.one_in(8) else None)
    if r.one_in(2):
        out['partition'] = r.pick(PARTITIONS)
    return [key(r), out]


def some_rows(r, most, about):
    return js([row(r, about) for _ in range(r.below(most+1))])


def some_slice(r):
    n = r.below(8)
    index, at = ('id', rid(f'r{r.below(12)}')) if n == 0 else ('list_rank', 'l1\x1f2') if n == 1 else ('gone', 'x') if n == 2 else ('listId', r.pick(LISTS))
    return Slice(r.pick(['Card', 'Card', 'Note', 'Board', 'Nope']), index, at)


def vector(r, about):
    """Positions of some partitions."""
    return js({p: r.below(about+4) for p in r.some(PARTITIONS)})


def some_op(r, depth):
    out, n = key(r), r.below(10 if depth < 2 else 7)
    if n <= 2:
        return out | dict(op='put', fields=values(r), sync_groups=r.some(GROUPS))
    if n <= 4:
        return out | dict(op='patch', fields=values(r))
    if n == 5:
        return out | dict(op='delete')
    if n == 6:
        return out | dict(op='crdtUpdate', field=r.pick(['body', 'body', 'title']), update=r.pick([[0, 0], [1, 2, 3], CUT]))
    if n == 7:
        return out | dict(op='batch', ops=[some_op(r, depth+1) for _ in range(r.below(4))], sync_groups=r.some(GROUPS) if r.one_in(3) else None)
    name = r.pick(['later', 'up', 'make', 'make', 'none'])
    payload = dict(by=2, other='short' if r.one_in(8) else rid(f'm{r.below(4)}'), fail='no' if r.one_in(9) else None)
    return out | dict(op='command', name=name, payload=dict(t='Json', v=js(payload)))


def write(r):
    """A local write; now and then one that is refused."""
    w, n = some_op(r, 0), r.below(8)
    if n <= 1:
        w['partition'] = r.pick(PARTITIONS)
    elif n == 2:
        w['route'] = dict(partition=r.pick([None, 'p1', 'p2']), dataPartition=r.pick([None, 'p1', 'p3']))
    elif n == 3:
        w['localSeq'] = r.below(20)
    elif n == 4 and r.one_in(3):
        w['id'] = r.pick(['short', '', 'ÉÉ'+'-long-é'*10])
    elif n == 5 and r.one_in(3):
        w.setdefault('fields', {})['votes'] = dict(t='I64', v=1)
    return js(w)


def batch(r, head):
    by_partition, seq, events = r.one_in(2), max(0, head-2), []
    for _ in range(r.below(4)):
        seq += r.below(3)
        ev = dict(seq=seq, clientEventId=f'w{r.below(40)}' if r.one_in(2) else None, op=some_op(r, 1))
        if by_partition and not r.one_in(12):
            ev['partitionId'] = r.pick(PARTITIONS)
        events.append(ev)
    out = dict(events=events, headSeq=seq+r.below(3), rejected=[dict(clientEventId=f'w{r.below(40)}', reason='no') for _ in range(r.below(3)//2)])
    if by_partition:
        out['partitionSeqs'] = {p: seq+r.below(2) for p in PARTITIONS if not r.one_in(12)}
    if r.one_in(3):
        out['evictedKeys'] = lost = [key(r) for _ in range(1+r.below(2))]
        for k in lost:
            if not r.one_in(4):
                k['partitionId'] = r.pick(PARTITIONS)
            if not r.one_in(15):
                k['seq'] = max(0, seq-1)+r.below(3)
    return js(out)


SEEN = [('note',), ('instant_models',), ('covers_groups', ['g1', 'é']), ('head_seq',), ('schema_version',), ('partition_seqs',), ('is_complete',), ('held_slices',),
        ('pending_mutations_json',), ('pending_count',), ('next_writes', 0), ('scan_model', 'Card'), ('scan_model', 'Note'), ('scan_model', 'Board'), ('scan_index', 'Card', 'listId', 'l1')]


def state(e):
    return ', '.join(f'{name} {shown(getattr(e, name), *args)}' for name, *args in SEEN)


def on_load(f):
    return lambda e: f'{shown(f, e.loading)}, then {state(e.loading)}' if e.loading else 'no load'


def step(r, i, head):
    """The next call, with its name. `head` is where the replica stands."""
    n, id = r.below(45), f'w{i}'
    if n <= 1:
        data, to, seqs, groups = some_rows(r, 10, head), r.below(head+6), vector(r, head), r.some(GROUPS)
        slices = [some_slice(r) for _ in range(r.below(4))]
        return 'replace', lambda e: shown(e.replace, data, to, seqs, groups, slices)
    if n <= 5:
        s, data, late = None if r.one_in(5) else some_slice(r), some_rows(r, 5, head), r.one_in(4)
        return 'hydrate_slice', lambda e: shown(e.hydrate_slice, s, data, e.token if late else e.read_token())
    if n <= 7:
        data, to = some_rows(r, 5, head), head+r.below(3) if r.one_in(3) else None
        return 'hydrate_rows', lambda e: shown(e.hydrate_rows, data, to)
    if n <= 9:
        groups = r.some(GROUPS)
        return 'confirm_groups', lambda e: shown(e.confirm_groups, groups)
    if n <= 15:
        b = batch(r, head)
        return 'apply_server_batch', lambda e: shown(e.apply_server_batch, b)
    if n <= 21:
        w = write(r)
        return 'apply_local', lambda e: shown(e.apply_local, id, w)
    if n == 22:
        w = write(r)

        def to_draft(e):
            shown(e.create_overlay, 'draft', i % 2 == 0)
            return shown(e.apply_local_to_overlay, 'draft', id, w)
        return 'apply_local_to_overlay', to_draft
    if n == 23:
        return 'promote_overlay', lambda e: shown(e.promote_overlay, 'draft')
    if n <= 25:
        return 'take_id_clashes', lambda e: shown(e.take_id_clashes)
    if n <= 27:
        return 'take_dropped_writes', lambda e: shown(e.take_dropped_writes)
    if n == 28:
        after = r.below(30)
        return 'next_writes', lambda e: shown(e.next_writes, after)
    if n == 29:
        return 'flush_l0', lambda e: shown(e.flush_l0)
    if n == 30:
        mark = r.below(head+1)
        return 'compact_all', lambda e: (shown(e.flush_l0), shown(e.compact_all, mark))[1]
    if n <= 32:
        keys = js([key(r) for _ in range(1+r.below(3))])
        return 'evict_rows', lambda e: shown(e.evict_rows, keys)
    if n == 33:
        version = 1+r.below(2)
        return 'set_schema_version', lambda e: shown(e.set_schema_version, version)
    if n == 34:
        def read_token(e):
            e.token = e.read_token()
            return e.token
        return 'read_token', lambda e: shown(read_token, e)
    if n == 35 and r.one_in(2):
        return 'clear', lambda e: shown(e.clear)
    if n <= 36:
        def begin_load(e):
            e.loading = e.begin_load()
        return 'begin_load', lambda e: shown(ran, begin_load, e)
    if n <= 38:
        data, to, seqs, groups = some_rows(r, 10, head), r.below(head+6), vector(r, head), r.some(GROUPS)
        return 'load_snapshot', on_load(lambda load: load.load_snapshot(data, to, seqs, groups))
    if n == 39:
        s, data = some_slice(r), some_rows(r, 5, head)
        return 'hydrate_slice of a load', on_load(lambda load: load.hydrate_slice(s, data, load.read_token()))
    if n == 40:
        b = batch(r, head)
        return 'apply_server_batch of a load', on_load(lambda load: load.apply_server_batch(b))
    if n <= 42:
        def finish_load(e):
            load, e.loading = e.loading, None
            return shown(e.finish_load, load) if load else 'no load'
        return 'finish_load', finish_load
    if n == 43:
        return 'set_note', lambda e: shown(e.set_note, f'note {i} é')
    return 'set_note of a load', on_load(lambda load: load.set_note(f'note {i} of a load'))


class ReplicaTest(Compare):
    def test_random_replicas_are_the_same(self):
        done = {}
        for seed in range(SEEDS):
            r = Rng(seed+1)
            with rooms() as dirs:
                pair = [replica(*x) for x in zip(libs, dirs)]
                for i in range(40):
                    if r.one_in(12):
                        close(*pair)
                        # Each opens what the other wrote.
                        if r.one_in(2):
                            dirs.reverse()
                        pair = [replica(*x) for x in zip(libs, dirs)]
                        self.on(pair)(f'seed {seed}, step {i}, opened again', state)
                    name, f = step(r, i, pair[0].head_seq())
                    said = self.on(pair)(f'seed {seed}, step {i}, {name}', f)
                    kind = 2 if said.startswith('error') else 1 if said in ('ok "[]"', 'ok None', 'no load') else 0
                    done.setdefault(name, [0, 0, 0])[kind] += 1
                    self.on(pair)(f'seed {seed}, step {i}, after {name}', state)
                    if self.wrong:
                        break
                close(*pair)
            if len(self.wrong) > 20:
                break
        # The histories are worth nothing if every call is refused or has nothing to say.
        print(f'calls that said something, nothing, and were refused: {done}', file=sys.stderr)
        if SEEDS >= 200:
            self.assertEqual({name: n for name, n in done.items() if n[0] <= 10}, {}, 'these said too little')
            for name in ['apply_local', 'apply_server_batch', 'hydrate_slice', 'finish_load']:
                self.assertGreater(done[name][2], 10, f'{name} was hardly ever refused')

    def test_an_opened_replica_is_trimmed(self):
        """An app keeps the 200 lists loaded last and the 1,000 other rows changed last when it starts."""
        def many(model, n, at):
            return js([[dict(model=model, id=rid(f'{model}{i:05}')), dict(
                fields=dict(listId=dict(seq=1, value=dict(kind='Scalar', data=text(at)))), updated_seq=1+i*7919 % n, sync_groups=['g1'], deleted_at=None)] for i in range(n)])
        with rooms() as dirs:
            for lib, d in zip(libs, dirs):
                e = replica(lib, d)
                self.assertFalse(e.is_complete())
                e.replace(many('Board', 30, 'b'), 9, '{"p1":4}', ['g1'])
                e.hydrate_rows(many('Card', 700, 'none'), None)
                e.hydrate_rows(many('Note', 600, 'none'), None)
                for i in range(230):
                    one = many('Card', 1, f'list{i}').replace(rid('Card00000'), rid(f'in{i}'))
                    e.hydrate_slice(Slice('Card', 'listId', f'list{i}'), one, e.read_token())
                self.assertEqual(len(e.held_slices()), 1530)
                # It names the list loaded first, which is the last now.
                e.hydrate_slice(Slice('Card', 'listId', 'list0'), '[]', e.read_token())
                close(e)
            for _ in range(2):
                dirs.reverse()
                seen = []
                for lib, d in zip(libs, dirs):
                    e = replica(lib, d)
                    held = e.held_slices()
                    lists = [s.key for s in held if s.index != 'id']
                    self.assertEqual((len(lists), len(held), lists[0], lists[199]), (200, 1200, 'list31', 'list0'))
                    self.assertTrue(e.is_complete())
                    # The cards of the lists that went were loose rows, and the oldest of those.
                    seen.append(state(e))
                    close(e)
                self.same('trimmed', *seen)

    def test_malformed_calls_of_a_replica_are_refused_with_the_same_text(self):
        shapes = ['null', '3', '{}', '[]', '[1]', '[[1,2]]', '{"p":-1}', '{"p":1.5}', '{"p":"x"}', '{"p":1,"p":2}', '{"p":null}']
        with rooms() as dirs:
            pair = [replica(*x) for x in zip(libs, dirs)]
            on = self.on(pair)
            for bad in BAD_JSON + shapes:
                on(f'rows {bad!r}', lambda e: shown(e.replace, bad, 1, '{', []))
                on(f'partitions {bad!r}', lambda e: shown(e.replace, '[]', 1, bad, []))
                on(f'slice {bad!r}', lambda e: shown(e.hydrate_slice, Slice('Card', 'listId', 'l1'), bad, 0))
                for name in ['route', 'partition', 'localSeq']:
                    w = f'{{"{name}":{bad},' + js(put('a', 'a', 1, 'a'))[1:].replace('Issue', 'Board').replace('tags', 'title')
                    on(f'{name} {bad!r}', lambda e: shown(e.apply_local, 'w', w))
                for name in ['partitionSeqs', 'evictedKeys', 'rejected', 'sourceFiltered']:
                    on(f'{name} {bad!r}', lambda e: shown(e.apply_server_batch, f'{{"events":[],"headSeq":3,"{name}":{bad}}}'))
            on('after', state)
            close(*pair)

    def test_odd_evictions_of_a_partition_do_not_end_the_app(self):
        for one in ['3', '"x"', '[]', 'true', 'null', '{}', js(dict(model='Card', id=rid('a')))]:
            page = f'{{"partitionId":"p1","events":[],"headSeq":3,"evictedKeys":[{one}]}}'
            self.both(one, lambda lib: result(lib.engine_batch_from_server, page, 1))

    def test_rows_that_are_not_there_are_missed_everywhere(self):
        """The engine says that there is no row before it makes the key, from the layers and the filters of files."""
        # The hash of a key takes another way from 120 bytes on.
        ids = [rid(f'r{i:02}') for i in range(40)] + ['é'*(n % 3) + 'y'*n for n in range(90, 150)] + ['']

        def look(what):
            for model in ['Card', 'Note', 'Nope', '']:
                for id in ids:
                    self.on(pair)(f'{what}: {model} {id}', lambda e: shown(e.get, model, id))

        def page(part):
            ops = [dict(op='delete', model='Card', id=id) if i % 5 == 4 else dict(op='put', model='Card', id=id, fields=dict(title=text('t')), sync_groups=[])
                   for i, id in enumerate(id for id in ids[part::4] if id)]
            head = part*100
            return js(dict(events=[event(head+i+1, op) for i, op in enumerate(ops)], headSeq=head+100))
        with rooms() as dirs:
            pair = [replica(*x) for x in zip(libs, dirs)]
            look('empty')
            for part in range(3):
                for e in pair:
                    e.apply_server_batch(page(part))
                look('in memory')
                if part < 2:
                    for e in pair:
                        e.flush_l0()
                look('in files')
            for e in pair:
                e.apply_local('w', js(dict(op='put', model='Note', id=ids[3], fields={}, sync_groups=[])))
            look('written here')
            close(*pair)
            pair = [replica(*x) for x in zip(libs, dirs)]
            look('reopened')
            close(*pair)

    def test_refusals_in_a_draft_speak_of_its_rows(self):
        """Why a write to a draft is refused depends on the row there, not on the row in the main view."""
        pair = [lib.open(CARDS) for lib in libs]
        on = self.on(pair)

        def put_in(id, partition):
            return js(dict(op='put', model='Card', id=rid(id), fields={}, sync_groups=[], route=dict(partition=partition, dataPartition=None)))

        def main(id, w):
            on(f'main {id} {w}', lambda e: shown(e.apply_local, f'm{id}{len(w)}', w))

        def draft(id, w):
            on(f'draft {id} {w}', lambda e: shown(e.apply_local_to_overlay, 'draft', f'd{id}{len(w)}', w))
        on('draft', lambda e: shown(e.create_overlay, 'draft', False))
        draft('a', put_in('a', 'p1'))
        main('b', put_in('b', 'p1'))
        for id in 'abc':
            for partition in ['p2', None]:
                draft(id, put_in(id, partition))
                main(id, put_in(id, partition))
        self.assertIn("already exists in partition 'p1'", shown(pair[1].apply_local_to_overlay, 'draft', 'again', put_in('a', 'p3')))

    def test_the_first_fault_of_a_write_is_told(self):
        """Of several faults in a write, also with commands before and after it."""
        def crdt(update):
            return dict(op='crdtUpdate', model='Board', id=rid('b'), field='body', update=update)

        def make(other):
            return dict(op='command', name='make', model='Card', id=rid('a'), payload=dict(t='Json', v=js(dict(by=2, other=other, fail=None))))

        def batch_of(*ops, **more):
            return dict(op='batch', model='Card', id=rid('a'), ops=ops, **more)
        parts = [crdt([1, 2, 3]), crdt(CUT), make('short'), make(rid('m1')), crdt([0, 0])]
        told, n = set(), 0
        with rooms() as dirs:
            pair = [replica(*x) for x in zip(libs, dirs)]
            for a, b, c in itertools.product(range(5), repeat=3):
                # With an old number, the commands of the writes before it run again.
                for number in [{}, dict(localSeq=1)]:
                    w, n = js(batch_of(parts[a], batch_of(parts[b], parts[c]), **number)), n+1
                    said = self.on(pair)(f'{a} {b} {c} {number}', lambda e: shown(e.apply_local, f'w{n}', w))
                    if said.startswith('error'):
                        told.add(said)
            close(*pair)
        self.assertEqual(len(told), 3, told)

    def test_a_draft_that_cannot_be_promoted_says_why(self):
        """A draft does not look into a write to a row that it shows in another partition. The main view
        does when the draft is promoted, if it lacks that row."""
        board = dict(model='Board', id=rid('b'))
        make = dict(op='command', name='make', model='Card', id=rid('a'), payload=dict(t='Json', v=js(dict(by=2, other=rid('m1'), fail=None))))
        for update, before in itertools.product([[1, 2, 3], CUT], [[], [make]]):
            bad = js(dict(board, op='batch', ops=[*before, dict(board, op='crdtUpdate', field='body', update=update)], partition='p2'))
            with rooms() as dirs:
                pair = [replica(*x) for x in zip(libs, dirs)]
                on = self.on(pair)
                on('put', lambda e: shown(e.apply_local, 'w1', js(dict(board, op='put', fields={}, sync_groups=[], partition='p1'))))
                on('fork', lambda e: shown(e.create_overlay, 'draft', True))
                on('command', lambda e: shown(e.apply_local_to_overlay, 'draft', 'w2', js(make)))
                self.assertRegex(on('edit', lambda e: shown(e.apply_local_to_overlay, 'draft', 'w3', bad)), '^ok')
                reject = js(dict(events=[], rejected=[dict(clientEventId='w1', reason='no')], headSeq=0))
                self.assertRegex(on('reject', lambda e: shown(e.apply_server_batch, reject)), '^ok')
                self.assertRegex(on('promote', lambda e: shown(e.promote_overlay, 'draft')), '^error')
                close(*pair)

    def test_positions_of_odd_partitions_are_the_same(self):
        """The engine keeps the answer of `partitionSeqs` ready where it is short and simple."""
        pair = [lib.open(CARDS) for lib in libs]

        def numbered(n, name):
            return {f'{name}{i}': i for i in range(n)}
        for seqs in [{}, {'': 0}, {'a"b': 1}, {'a\\b': 1, 'é\U0001f98a': 2}, {'a\nb': ALL, 'z': 10}, dict(p=ALL, q=9, r=100), numbered(16, 'p'), numbered(17, 'p'), numbered(300, 'p'),
                     numbered(16, 'a rather long name of a partition'), *({'x'*n: 7} for n in [249, 250, 251, 252, 253, 1000]), dict(p=1)]:
            def positions(e):
                made, now = shown(e.replace, '[]', 1, js(seqs), []), e.partition_seqs()
                self.assertEqual(load(now), seqs)
                return f'{made} {now}'
            self.on(pair)(js(seqs), positions)
        # A purge forgets the positions.
        self.assertRegex(self.on(pair)('after a purge', lambda e: f'{e.purge_unauthorized_rows([])} {e.partition_seqs()}'), r' \{\}$')

    def test_random_batches_of_a_server_are_the_same(self):
        """What the client's JSON may hold of partitions, lists and lost rows."""
        odd = [None, 3, 'p1', 'p2', {}, [], dict(p1=4, a=1)]
        lost = [dict(model='Card', id='x'), dict(model='Card', id='y', seq=3, a=[1]), dict(id='y', partitionId='p9'), dict(partitionId=None), None, {}]

        def plain(r, depth=0):
            out, n = dict(model='Card', id='x'), r.below(7 if depth < 2 else 5)
            out |= (dict(op=r.pick(['put', 'patch']), fields=dict(z=1, a=[2.0, 'é'])) if n <= 1 else
                    dict(op='delete') if n == 2 else
                    dict(op='crdtUpdate', field='body', update=dict(__u8=[1, 2])) if n == 3 else
                    dict(op='crdtCheckpoint', field='body', checkpoint=[1], coveredSeq=2) if n == 4 else
                    dict(op='batch', ops=[plain(r, depth+1) for _ in range(r.below(3))]) if n == 5 else
                    dict(op='command', name='n', payload=dict(b=1)))
            for name in ['route', 'partition', 'syncGroups', 'zz']:
                if r.one_in(3):
                    out[name] = r.pick([None, 'p1', ['g'], dict(partition='p', dataPartition=None)])
            return out

        def some_id(r):
            return r.pick(['a:1', 'b:2', None, 4])

        def some_event(r):
            ev = dict(seq=r.below(9), op=plain(r))
            for name, make in [('clientEventId', some_id), ('syncGroups', lambda r: r.some(GROUPS)), ('partitionId', lambda r: r.pick(odd)), ('coalescedClientEventIds', lambda r: ['c:1', 'a:1'])]:
                if r.one_in(3):
                    ev[name] = make(r)
            return ev
        for seed in range(SEEDS*5):
            r, b = Rng(seed+7), {}
            if not r.one_in(9):
                b['headSeq'] = r.below(9)
            if not r.one_in(4):
                b['events'] = [some_event(r) for _ in range(r.below(4))]
            if r.one_in(3):
                b['rejected'] = [dict(clientEventId=some_id(r), reason='no')]
            if r.one_in(3):
                b['ackedClientEventIds'] = [some_id(r), some_id(r)]
            if r.one_in(2):
                b['partitionId'] = r.pick(odd)
            if r.one_in(3):
                b['partitionSeqs'] = r.pick(odd)
            if r.one_in(2):
                b['evictedKeys'] = r.pick(odd) if r.one_in(5) else r.some(lost)
            head, op = r.below(9), plain(r)
            self.both(f'batch {seed} at {head}: {js(b)}', lambda lib: result(lib.engine_batch_from_server, js(b), head))
            self.both(f'op {seed}: {js(op)}', lambda lib: result(lib.engine_op_from_client, js(op)))

            def mutations(lib):
                try:
                    m = dict(localSeq=1, clientEventId='a', op=load(lib.engine_op_from_client(js(op))), rows=[])
                except FfiError:
                    return 'no op'
                if seed % 2 == 0:
                    m['partition'] = op.get('partition')
                return result(lib.client_mutations_from_engine, js([m]))
            self.both(f'mutations {seed}: {js(op)}', mutations)

    def both_open(self, what, directory, seed):
        """Both libraries open copies of `directory`, must see the same, and go on alike."""
        with rooms() as copies:
            pair, said = [], []
            for lib, d in zip(libs, copies):
                shutil.copytree(directory, d, dirs_exist_ok=True)
                try:
                    pair.append(replica(lib, d))
                    said.append('opened')
                except FfiError as e:
                    said.append(f'refused: {e}'.replace(str(d), 'DIR'))
            if os.environ.get('SYNCBASE_FFI_SHOW'):
                print(f'{what}: {said}', file=sys.stderr)
            self.same(what, *said)
            if len(pair) == 2:
                def go_on(what, f):
                    self.same(what, *(f(e).replace(str(d), 'DIR') for e, d in zip(pair, copies)))
                go_on(what, state)
                r = Rng(seed)
                for i in range(6):
                    name, f = step(r, i, pair[0].head_seq())
                    go_on(f'{what}, then {name}', f)
                go_on(f'{what}, later', state)
            close(*pair)
            return len(pair) == 2

    def test_damaged_replicas_are_met_alike(self):
        """A byte of a file changed, or its end gone."""
        opened = refused = 0
        for seed in range(SEEDS):
            r = Rng(seed+99)
            with rooms(1) as [d]:
                e = replica(libs[seed % 2], d)
                for i in range(12):
                    step(r, i, e.head_seq())[1](e)
                close(e)
                at = r.pick(sorted(f for part in ['objects', 'wal', 'wal/pending'] for f in (d/part).iterdir() if f.is_file()))
                data = at.read_bytes()
                if not data:
                    continue
                n = r.below(len(data))
                at.write_bytes(data[:n] if r.one_in(2) else data[:n]+bytes([data[n] ^ 1 << r.below(8)])+data[n+1:])
                if self.both_open(f'seed {seed}, damaged {at.name}', d, seed):
                    opened += 1
                else:
                    refused += 1
        print(f'damaged: {opened} opened, {refused} refused', file=sys.stderr)
        if SEEDS >= 200:
            self.assertGreater(min(opened, refused), 5)

    def child(self, **what):
        """This test again in a process of its own, with `what` in SYNCBASE_FFI_CHILD."""
        return subprocess.Popen([sys.executable, __file__, f'{type(self).__name__}.{self._testMethodName}'], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                                env=dict(os.environ, SYNCBASE_FFI_CHILD=js(what)))

    @staticmethod
    def as_child():
        return load(os.environ.get('SYNCBASE_FFI_CHILD', 'null'))

    @unittest.skipUnless(sys.platform == 'linux', 'for Linux')
    def test_killed_replicas_are_met_alike(self):
        """A process that writes is killed at any moment: what it was told is saved is there."""
        if what := self.as_child():
            r, e = Rng(what['seed']), replica(libs[what['lib']], what['dir'])
            for i in itertools.count():
                said = step(r, i, e.head_seq())[1](e)
                print('kept', js([e.head_seq(), e.is_complete(), e.partition_seqs(), said.startswith('ok')]), flush=True)
        seen = 0
        for seed in range((SEEDS+9)//10):
            with rooms() as [d, copy], self.child(seed=seed+5, lib=seed % 2, dir=str(d)) as p:
                last = None
                # Among its first few hundred calls.
                for line in p.stdout:
                    last, seen = line, seen+1
                    if seen % (7+13*seed) == 0:
                        break
                time.sleep(seed*137 % 900/1e6)
                ended = p.poll()
                p.kill()
                rest, why = p.communicate()
                self.assertIsNone(ended, f'seed {seed}: it ended by itself: {why}')
                last = [last, *rest.splitlines()][-1].strip()
                self.both_open(f'seed {seed}, {last} when killed', d, seed)
                # The call it was in may have ended too; the head moves back only with a new bootstrap.
                shutil.copytree(d, copy, dirs_exist_ok=True)
                try:
                    close(replica(libs[1], copy))
                except FfiError as e:
                    self.fail(f'seed {seed}: refused after {last}: {e}')
        if SEEDS >= 50:
            self.assertGreater(seen, 50)

    @unittest.skipUnless(sys.platform == 'linux', 'for Linux')
    def test_full_disks_are_met_alike(self):
        """No room on the disk after some bytes of a file: the calls say so alike, and what a later start
        finds is the same."""
        if self.as_child() is None:
            # The limit is of a whole process.
            p = self.child()
            out, why = p.communicate()
            self.assertEqual(p.returncode, 0, out+why)
            return
        import resource
        _, most = resource.getrlimit(resource.RLIMIT_FSIZE)
        signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
        failed = {}
        for seed in range(SEEDS):
            r = Rng(seed+33)
            with rooms() as dirs:
                pair = [replica(*x) for x in zip(libs, dirs)]
                for i in range(8):
                    _, f = step(r, i, pair[0].head_seq())
                    for e in pair:
                        f(e)
                # Manifests are of some hundred bytes.
                room = r.below(900)
                for i in range(8, 14):
                    name, f = step(r, i, pair[0].head_seq())
                    resource.setrlimit(resource.RLIMIT_FSIZE, (room, most))
                    try:
                        said = [f(e).replace(str(d), 'DIR') for e, d in zip(pair, dirs)]
                    finally:
                        resource.setrlimit(resource.RLIMIT_FSIZE, (most, most))
                    if 'File too large' in said[0]:
                        failed[name] = failed.get(name, 0)+1
                    self.same(f'seed {seed}, room for {room}, {name}', *said)
                    self.on(pair)(f'seed {seed}, room for {room}, after {name}', state)
                close(*pair)
                for which, d in zip(['prior', 'current'], dirs):
                    self.both_open(f'seed {seed}, room for {room}, files of {which}', d, seed)
        print(f'calls without room: {failed}', file=sys.stderr)
        if SEEDS >= 200:
            self.assertEqual({'replace', 'hydrate_slice', 'hydrate_rows', 'apply_server_batch'}-failed.keys(), set(), 'these never ran out of room')


if __name__ == '__main__':
    unittest.main()
