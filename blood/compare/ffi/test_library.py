"""The native library through its C interface. Run in blood/: python compare/ffi/test_library.py, with the
library in SYNCBASE_FFI_LIB."""
import ctypes
import json
from pathlib import Path
import re
import struct
import tempfile
import unittest

from library import EngineError, FfiError, InvalidJson, Slice, Stale, YrsError, current, dump, load, name_of, rid

ROOT = Path(__file__).resolve().parents[3]
lib = current()


def schema_json():
    return dump(dict(models=dict(Issue=dict(name='Issue', fields=[
        dict(name='title', fieldType='string', fullText=True),
        dict(name='priority', fieldType='number', indexed=True),
        dict(name='teamId', fieldType='string', indexed=True),
        dict(name='votes', fieldType='crdt', crdtCodec='pn-counter'),
        dict(name='body', fieldType='crdt', crdtCodec='yrs')],
        indexes=[dict(name='team_priority', fields=['teamId', 'priority'])]))))


def text(s):
    return dict(t='String', v=s)


def i64(n):
    return dict(t='I64', v=n)


def put(id, title, priority, team):
    return dict(op='put', model='Issue', id=rid(id), fields=dict(title=text(title), priority=i64(priority), teamId=text(team)))


def patch(id, **fields):
    return dict(op='patch', model='Issue', id=rid(id), fields=fields)


def event(seq, op):
    return dict(seq=seq, clientEventId=None, op=op)


def batch(head, events):
    return dump(dict(events=events, headSeq=head))


SCALARS = dict(Bool=bool, I64=int, F64=(int, float), String=str, Bytes=list, Json=str)


def row_state(row):
    """A row that has all that the engine's own type of a row wants."""
    count = lambda n: type(n) is int and n >= 0  # noqa: E731
    assert count(row['updated_seq']) and count(row.get('recreated_seq', 0)) and count(row.get('sync_groups_seq', 0)), row
    assert row['deleted_at'] is None or count(row['deleted_at']), row
    assert all(type(g) is str for g in row['sync_groups']), row
    for f in row['fields'].values():
        data = f['value']['data']
        assert count(f['seq']), row
        if f['value']['kind'] == 'Crdt':
            assert bytes(data['checkpoint']) is not None and count(data.get('checkpoint_covered_seq', 0)), row
            assert all(count(seq) and bytes(u) is not None for seq, u in data['updates']), row
        else:
            assert f['value']['kind'] == 'Scalar' and (data['t'] == 'Null' or isinstance(data['v'], SCALARS[data['t']])), row
    return row


def rows_of(answer):
    """Pairs of a key and a row."""
    rows = [(key, row_state(row)) for key, row in load(answer)]
    assert all(type(key['model']) is str and type(key['id']) is str for key, _ in rows), rows
    return rows


def ids(answer):
    return [name_of(key['id']) for key, _ in rows_of(answer)]


def scalar(row, name):
    value = row['fields'].get(name, {}).get('value', {})
    return value['data'] if value.get('kind') == 'Scalar' else None


def title(answer):
    found = scalar(row_state(load(answer)), 'title')
    assert found and found['t'] == 'String', found
    return found['v']


# SBW1 and the merge of counts, as the engine has them.

def varint(n):
    out = b''
    while n > 127:
        out, n = out + bytes([n & 127 | 128]), n >> 7
    return out + bytes([n])


def encode_wire(value):
    def write(v):
        if isinstance(v, dict):
            return b'\x09' + varint(len(v)) + b''.join(varint(len(k.encode())) + k.encode() + write(x) for k, x in v.items())
        if v == int(v) and abs(v) < 2**31:
            return b'\x04' + struct.pack('<i', int(v))
        return b'\x05' + struct.pack('<d', v)
    return b'SBW\x01' + write(value)


def decode_wire(data):
    assert data[:4] == b'SBW\x01'
    at = 4

    def take(n):
        nonlocal at
        at += n
        assert at <= len(data)
        return data[at-n:at]

    def count():
        n = shift = 0
        while True:
            b = take(1)[0]
            n |= (b & 127) << shift
            shift += 7
            if b < 128:
                return n

    def read():
        tag = take(1)[0]
        if tag in (0, 2, 3):
            return {0: None, 2: False, 3: True}[tag]
        if tag in (4, 5):
            return struct.unpack('<i', take(4))[0] if tag == 4 else struct.unpack('<d', take(8))[0]
        if tag in (6, 7):
            s = take(count())
            return s.decode() if tag == 6 else s
        if tag == 8:
            return [read() for _ in range(count())]
        assert tag == 9, tag
        return {take(count()).decode(): read() for _ in range(count())}
    return read()


def merged(states):
    """The states of counters or sets in one: the highest of each number."""
    out = {}
    for state in states:
        for part, numbers in state.items():
            mine = out.setdefault(part, {})
            for name, n in numbers.items():
                mine[name] = max(n, mine.get(name, n))
    return out


class Test(unittest.TestCase):
    maxDiff = 4000

    def directory(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        return d.name

    def same(self, a, b, why=None):
        """The same JSON: 1 is neither 1.0 nor true, and the order of names does not count."""
        self.assertEqual(json.dumps(a, sort_keys=True), json.dumps(b, sort_keys=True), why)


class Interface(Test):
    def test_the_checksums_are_those_of_the_packages(self):
        """The generated Swift and Kotlin refuse a library whose checksums are not those they were made with.
        Every function that Swift's header has a checksum for must have a check in Kotlin."""
        kotlin = (ROOT/'packages/kotlin/src/main/kotlin/uniffi/syncbase_ffi/syncbase_ffi.kt').read_text()
        header = (ROOT/'packages/swift/Sources/CSyncbaseFFI/syncbase_ffiFFI.h').read_text()
        left = set(re.findall(r'\buniffi_syncbase_ffi_checksum_\w+', header))
        # Whatever else changes, there is a way to open an engine.
        self.assertIn('uniffi_syncbase_ffi_checksum_constructor_syncbasenativeengine_open', left)
        for line in kotlin.splitlines():
            if not line.strip().startswith('if (lib.') or '() != ' not in line:
                continue
            name, want = line.strip()[len('if (lib.'):].split('() != ', 1)
            f = lib.c[name]
            f.argtypes, f.restype = [], ctypes.c_uint16
            self.assertEqual(f(), int(want.split('.')[0]), name)
            self.assertIn(name, left, 'Kotlin checks it, and the header of Swift lacks it')
            left.remove(name)
        self.assertEqual(left, set(), 'Kotlin does not check these')


class Storage(Test):
    def test_native_engine_persists_to_disk_across_reopen(self):
        path = self.directory()
        e = lib.open(schema_json(), path)
        self.assertEqual(e.head_seq(), 0)
        e.set_schema_version(3)
        e.apply_server_batch(batch(2, [event(1, put('i1', 'Login crash on iOS', 2, 'eng')), event(2, put('i2', 'Dark mode polish', 1, 'design'))]))
        # Flushed to an on-disk segment ...
        self.same(load(e.flush_l0())['level'], 0)
        # ... then one more confirmed event left only in the on-disk WAL.
        e.apply_server_batch(batch(3, [event(3, put('i3', 'Login timeout', 3, 'eng'))]))
        # And a pending local mutation.
        self.assertEqual(load(e.apply_local('c1', dump(put('i4', 'Local draft', 0, 'eng'))))['pending']['clientEventId'], 'c1')
        self.assertEqual(len(load(e.pending_mutations_json())), 1)
        self.assertIsNotNone(e.get('Issue', rid('i4')))
        e.let_go()
        self.assertTrue(list(Path(path, 'objects').iterdir()))
        self.assertTrue(Path(path, 'wal/manifest.json').exists())

        e = lib.open(schema_json(), path)
        self.assertEqual((e.head_seq(), e.schema_version()), (3, 3))
        self.assertEqual(ids(e.scan_model('Issue')), ['i1', 'i2', 'i3', 'i4'])
        e.apply_server_batch(dump(dict(events=[], rejected=[dict(clientEventId='c1', reason='no')], headSeq=3)))
        self.assertEqual(title(e.get('Issue', rid('i3'))), 'Login timeout')
        self.assertIsNone(e.get('Issue', rid('i4')))

        # Index queries over segment + WAL-replayed memtable.
        self.assertEqual(ids(e.scan_index('Issue', 'teamId', 'eng')), ['i1', 'i3'])
        self.assertEqual(ids(e.scan_index_range('Issue', 'priority', '2', None, True, True, None, True)), ['i3', 'i1'])
        self.assertEqual(ids(e.scan_index_range('Issue', 'team_priority', 'eng\x1f', 'eng\x1f\U0010ffff', True, True, 1, False)), ['i1'])
        self.assertEqual(ids(e.search_full_text('Issue', 'title', 'login')), ['i1', 'i3'])
        self.assertEqual(ids(e.search_full_text('Issue', 'title', 'LOGIN ios', 5)), ['i1'])

        # Hydrate, evict, purge, and compaction are durable too.
        row = row_state(load(e.get('Issue', rid('i2'))))
        row['sync_groups'] = ['team:secret']
        e.hydrate_rows(dump([[dict(model='Issue', id=rid('i5')), row]]), 4)
        self.assertEqual(e.head_seq(), 4)
        affected = load(e.evict_rows(dump([dict(model='Issue', id=rid('i2'))])))
        self.assertIs(affected[0]['deleted'], True)
        self.assertEqual(len(load(e.purge_unauthorized_rows(['team:public']))), 1)
        e.flush_l0()
        self.assertIsNotNone(e.compact_all(0))
        e.let_go()

        e = lib.open(schema_json(), path)
        self.assertEqual(ids(e.scan_model('Issue')), ['i1', 'i3'])
        self.assertEqual(e.head_seq(), 4)

    def test_in_memory_engine_and_errors(self):
        e = lib.open(schema_json())
        e.apply_local('c1', dump(put('a', 'Hello world', 1, 'eng')))
        self.assertEqual(title(e.get('Issue', rid('a'))), 'Hello world')
        self.assertIsNone(e.flush_l0(), 'only optimistic rows')
        # The server would reject it, so nothing shows it either.
        erase = dump(patch('a', votes=i64(1)))
        e.create_overlay('draft', False)
        for write in [lambda: e.apply_local('c3', erase), lambda: e.apply_local_to_overlay('draft', 'c4', erase)]:
            with self.assertRaises(FfiError) as refused:
                write()
            self.assertIn("'Issue.votes' is a CRDT field", str(refused.exception))
        self.assertEqual(len(load(e.pending_mutations_json())), 1)
        with self.assertRaises(InvalidJson):
            e.apply_local('c2', '{not json')
        with self.assertRaises(InvalidJson):
            lib.open('[]')

    def test_native_compaction_folds_pn_counter_and_yrs_fields(self):
        e = lib.open(schema_json())
        a, b = lib.document(), lib.document()
        ua = a.set_text('text', 'Hello')
        b.apply_update(ua)
        ub = b.insert_text('text', 5, ' world')

        def crdt(seq, field, update):
            return event(seq, dict(op='crdtUpdate', model='Issue', id=rid('i1'), field=field, update=list(update)))
        e.apply_server_batch(batch(3, [event(1, put('i1', 'x', 1, 'eng')), crdt(2, 'votes', encode_wire(dict(p=dict(a=2), n={}))), crdt(3, 'body', ua)]))
        e.flush_l0()
        e.apply_server_batch(batch(5, [crdt(4, 'votes', encode_wire(dict(p=dict(b=3), n={}))), crdt(5, 'body', ub)]))
        e.flush_l0()
        self.assertIsNotNone(e.compact_all(0))

        fields = row_state(load(e.get('Issue', rid('i1'))))['fields']
        self.assertEqual([fields[f]['value']['kind'] for f in ('votes', 'body')], ['Crdt', 'Crdt'])
        votes, body = (fields[f]['value']['data'] for f in ('votes', 'body'))
        self.assertEqual((votes['updates'], votes['checkpoint_covered_seq']), ([], 4))
        counts = decode_wire(bytes(votes['checkpoint']))
        self.assertEqual(sum(counts['p'].values())-sum(counts['n'].values()), 5)
        self.assertEqual((body['updates'], body['checkpoint_covered_seq']), ([], 5))
        self.assertEqual(lib.document(bytes(body['checkpoint'])).get_text('text'), 'Hello world')


class Functions(Test):
    def test_sbw1_wire_json_round_trips_in_key_order(self):
        source = '{"z":1,"a":[true,false,null,-2147483648,2147483648,1.5,"héllo"],"b":{"$bytes":[0,1,255]},"m":{"y":{},"x":[]}}'
        data = lib.encode_wire_json(source)
        self.assertEqual(data[:4], b'SBW\x01')
        back = lib.decode_wire_json(data)
        self.assertEqual(back, '{"z":1,"a":[true,false,null,-2147483648,2147483648.0,1.5,"héllo"],"b":{"$bytes":[0,1,255]},"m":{"y":{},"x":[]}}')
        # Re-encoding is byte-identical.
        self.assertEqual(lib.encode_wire_json(back), data)
        # Int vs float tags follow the TS encoder.
        self.same(decode_wire(lib.encode_wire_json('[1, 1.0, 2.5]')), [1, 1, 2.5])
        with self.assertRaises(FfiError):
            lib.decode_wire_json(bytes([1, 2, 3]))
        with self.assertRaises(FfiError):
            lib.encode_wire_json('{"$bytes":[256]}')

    def test_stateless_helpers_match_core(self):
        h = 0x811c9dc5
        for b in b'Issue\x1fteamId\x1feng':
            h = (h ^ b)*0x01000193 & 0xffffffff
        self.assertEqual(lib.subscription_hash('Issue', 'teamId', 'eng'), h & 0x3fffffff)

        states = [dict(adds=dict(x=1), removes={}), dict(adds=dict(y=2), removes={})]
        updates = [encode_wire(s) for s in states]
        self.assertEqual(lib.merge_builtin_crdt('lww-set', updates), encode_wire(merged(states)))
        with self.assertRaises(FfiError):
            lib.merge_builtin_crdt('nope', updates)

        self.assertEqual(lib.eval_sync_groups('["team:{teamId}"]', '{"teamId":"eng"}'), '["team:eng"]')
        ir = dict(name='upvote', op=dict(kind='increment', field='votes', byPayloadField='by'))
        self.assertEqual(lib.eval_declarative_command(dump(ir), '{"votes":2}', '{"by":3}'), '{"votes":5}')
        self.assertEqual(lib.eval_declarative_command(dump(ir['op']), None, '{"by":3}'), '{"votes":3}')


def query_team(i):
    """Team of issue `i`: a rare `qa` team (3 issues), then `eng` and `design`."""
    return 'qa' if i < 3 else 'design' if i % 3 else 'eng'


def query_put(i):
    op = put(f'q{i:03}', f'issue {i} login flow', i*7 % 20, query_team(i))
    return dict(op, sync_groups=[f'team:{query_team(i)}' if i % 5 else 'private'])


def query_engine(path):
    """Issues `q000` to `q079` in two flushed segments and the hot memtable, an optimistic edit, and an
    overlay `fork` of that with one more issue."""
    e = lib.open(schema_json(), path)
    for first, last in [(0, 30), (30, 60), (60, 80)]:
        e.apply_server_batch(batch(last, [event(i+1, query_put(i)) for i in range(first, last)]))
        if last < 80:
            assert e.flush_l0() is not None
    # Optimistic: move q004 (design) onto eng with top priority.
    e.apply_local('local-1', dump(patch('q004', teamId=text('eng'), priority=i64(-1))))
    e.create_overlay('fork', True)
    e.apply_local_to_overlay('fork', 'fork-local-1', dump(dict(put('fork-1', 'forked login draft', -5, 'eng'), sync_groups=['team:eng'])))
    return e


def spec_json(team, limit):
    return dump(dict(model='Issue', filter=dict(type='eq', field='teamId', value=text(team)), sort=[dict(field='priority', direction='asc')], limit=limit))


ENG = dump(dict(syncGroups=['team:eng'], subscriptions=[]))


def oracle(rows, team, groups=None):
    """Names of the rows on `team` that `groups` may see (all without them), by priority and id."""
    hits = []
    for key, row in rows:
        if scalar(row, 'teamId') == text(team) and (groups is None or not row['sync_groups'] or set(groups) & set(row['sync_groups'])):
            priority = scalar(row, 'priority')
            assert priority['t'] == 'I64', priority
            hits.append((priority['v'], name_of(key['id'])))
    return [name for _, name in sorted(hits)]


def hit_ids(answer):
    return [name_of(h['id']) for h in load(answer)['hits']]


def all_pages(run, spec):
    """Every page of `spec`, as `nextCursor` leads to them."""
    page, seen = spec, []
    for _ in range(100):
        answer = run(page)
        seen += hit_ids(answer)
        cursor = load(answer).get('nextCursor')
        if cursor is None:
            return seen
        page = dump(dict(load(spec), after=cursor))
    raise AssertionError('the pages do not end')


def fork_rows(e):
    """What the overlay `fork` has: the interface scans only the main view."""
    return [(dict(model='Issue', id=h['id']), row_state(h['row'])) for h in load(e.query_in_overlay_json('fork', '{"model":"Issue"}'))['hits']]


class Queries(Test):
    def test_query_json_matches_oracle_across_segments_memtable_and_overlays(self):
        e = query_engine(self.directory())
        rows, forked = rows_of(e.scan_model('Issue')), fork_rows(e)
        self.assertEqual((len(rows), len(forked)), (80, 81))

        for team in ['eng', 'design', 'qa']:
            for limit in [1, 4, 10]:
                spec = spec_json(team, limit)
                # Optimistic view, trusted.
                want, answer = oracle(rows, team), e.query_json(spec)
                self.assertEqual(hit_ids(answer), want[:limit])
                self.assertIs(load(answer)['hasNext'], len(want) > limit)
                self.assertEqual(all_pages(e.query_json, spec), want)
                # '' is the same as no filter.
                self.assertEqual(e.query_json(spec, ''), answer)
                # A filter hides `private` and other teams' groups.
                self.assertEqual(all_pages(lambda s: e.query_json(s, ENG), spec), oracle(rows, team, ['team:eng']))
                # Named fork overlay.
                self.assertEqual(all_pages(lambda s: e.query_in_overlay_json('fork', s), spec), oracle(forked, team))
                self.assertEqual(all_pages(lambda s: e.query_in_overlay_json('fork', s, ENG), spec), oracle(forked, team, ['team:eng']))
        # The optimistic edit and the fork row lead their pages.
        self.assertEqual(hit_ids(e.query_json(spec_json('eng', 2)))[0], 'q004')
        self.assertEqual(hit_ids(e.query_in_overlay_json('fork', spec_json('eng', 2)))[:2], ['fork-1', 'q004'])

        # Projection, offset and total.
        v = load(e.query_json(dump(dict(
            model='Issue', filter=dict(type='text', field='title', query='LOGIN flow'), sort=[dict(field='priority', direction='desc'), dict(field='_id')],
            limit=3, offset=2, includeTotal=True, select=['teamId']))))
        self.same(v['total'], 80)
        self.assertEqual(len(v['hits']), 3)
        self.assertEqual(list(v['hits'][0]['fields']), ['teamId'])

    def test_count_and_aggregate_json_match_oracle(self):
        e = query_engine(self.directory())
        rows, forked = rows_of(e.scan_model('Issue')), fork_rows(e)
        for team in ['eng', 'design', 'qa', 'nobody']:
            spec = spec_json(team, 1)
            self.assertEqual(e.count_query_json(spec), len(oracle(rows, team)))
            self.assertEqual(e.count_query_json(spec, ENG), len(oracle(rows, team, ['team:eng'])))
        eng = spec_json('eng', 1)
        self.assertEqual(e.count_query_in_overlay_json('fork', eng), e.count_query_json(eng)+1)
        self.assertEqual(e.count_query_in_overlay_json('fork', eng, ENG), len(oracle(rows, 'eng', ['team:eng']))+1)

        spec = dump(dict(model='Issue', aggregate=dict(
            groups=[dict(name='team', field='teamId', form='value')],
            measures=[dict(name='n', kind='countAll'), dict(name='maxPriority', kind='max', field='priority')], orderBy=[dict(field='team')])))

        def check(answer, rows, groups=None):
            v = load(answer)
            want = [[t, len(oracle(rows, t, groups))] for t in ['design', 'eng', 'qa'] if oracle(rows, t, groups)]
            self.same([[g['columns']['team']['v'], g['columns']['n']['v']] for g in v['groups']], want, v)
            self.same(v['totalGroups'], len(want))
            return v
        v = check(e.aggregate_json(spec), rows)
        self.same(v['groups'][1]['columns']['maxPriority']['v'], 19)
        check(e.aggregate_json(spec, ENG), rows, ['team:eng'])
        check(e.aggregate_in_overlay_json('fork', spec), forked)
        check(e.aggregate_in_overlay_json('fork', spec, ENG), forked, ['team:eng'])

    def test_explain_json_renders_text_and_costs_selection(self):
        e = query_engine(self.directory())
        # Dry: the plan, nothing read yet.
        v = load(e.explain_json(spec_json('qa', 2), None, False))
        self.assertIs(v['done'], False)
        self.assertTrue(v['text'].startswith('explain Issue (dry)'), v['text'])
        self.assertIn('OrderedWalk or Candidates by cost', v['text'])

        # The `team_priority` index (team, then the sort field) answers the filter and the order with one key
        # range of its ordered list (`__ordx:`), whatever the number of candidates: 3 `qa` ones here.
        v = load(e.explain_json(spec_json('qa', 2), None, True))
        self.assertIs(v['done'], True)
        self.assertTrue(v['selection'].startswith('OrderedWalk(__ordx:team_priority, k=3)'), v)

        # ~50 `design` candidates, k = 2: the same range walk.
        v = load(e.explain_json(spec_json('design', 1), None, True))
        self.assertTrue(v['selection'].startswith('OrderedWalk(__ordx:team_priority'), v)
        self.assertTrue(v['text'].startswith('explain Issue (analyzed)'), v['text'])
        # The text says what the rest of the report does.
        self.assertEqual(format_text(v), v['text'])

        v = load(e.explain_in_overlay_json('fork', spec_json('eng', 3), None, True))
        self.same(v['counts']['rowsReturned'], 3)
        self.assertIn('returned=3', v['text'])

    def test_query_methods_report_errors_and_survive_reopen(self):
        path = self.directory()
        e, eng = query_engine(path), spec_json('eng', 1)
        unknown = dump(dict(model='Nope', limit=1))
        for why, call, *args in [
                (EngineError, e.query_in_overlay_json, 'nope', eng),
                (EngineError, e.count_query_in_overlay_json, 'nope', eng),
                (InvalidJson, e.query_json, '{'),
                (InvalidJson, e.explain_json, eng, '[]', False),
                (EngineError, e.aggregate_json, unknown),
                (EngineError, e.count_query_json, unknown),
                # Query limits are engine errors (`query limit exceeded`).
                (EngineError, e.query_json, dump(dict(model='Issue', limit=0)))]:
            with self.subTest(call=call.__name__, args=args), self.assertRaises(why):
                call(*args)
        # The eng issues with the unsent writes, in query order.
        shown_eng = oracle(rows_of(e.scan_model('Issue')), 'eng')
        del call
        e.let_go()

        # Fork state is in memory only; segments, WAL replay and unsent writes remain.
        e = lib.open(schema_json(), path)
        self.assertEqual(all_pages(e.query_json, spec_json('eng', 4)), shown_eng)
        self.assertIn('q004', shown_eng)
        with self.assertRaises(EngineError):
            e.explain_in_overlay_json('fork', eng, None, False)


def format_text(v):
    """The text of a report that `explain` gives, as the engine writes it."""
    io, c = v['io'], v['counts']
    return '\n'.join([
        f"explain {v['model']} ({'analyzed' if v['done'] else 'dry'})",
        f"  filter:     {v['filter']}",
        f"  residuals:  {'; '.join(v['residuals']) or 'none'}",
        f"  universe:   {dump(v['needsUniverse'])}",
        f"  scoring:    {' '.join(v['scoreTerms']) or 'none'}",
        f"  selection:  {v['selection']}",
        f"  io:         rounds={io['rounds']} requests={io['requests']} objects={io['objects']} bytes={io['bytes']}"
        f" index[footers={io['indexFooters']}/{io['indexFooterBytes']}B blocks={io['indexBlocks']}/{io['indexBlockBytes']}B]"
        f" segments[footers={io['segmentFooters']}/{io['segmentFooterBytes']}B data={io['dataBlocks']}/{io['dataBlockBytes']}B]"
        f" cache_hits={io['footerCacheHits']} block_cache_hits={io['blockCacheHits']}",
        f"  docs:       sure={c['sureDocs']} maybe={c['maybeDocs']} resolved={c['docsResolved']} rows_fetched={c['rowsFetched']}"
        f" tail={c['tailRows']} matched={c['rowsMatched']} returned={c['rowsReturned']}"])


def overlay_ids(e, overlay, team):
    spec = spec_json(team, 100)
    return hit_ids(e.query_in_overlay_json(overlay, spec) if overlay else e.query_json(spec))


def pending_ids(e):
    return [p['clientEventId'] for p in load(e.pending_mutations_json())]


class Overlays(Test):
    def test_named_overlay_lifecycle_through_native_engine(self):
        e = lib.open(schema_json())
        e.apply_server_batch(batch(40, [event(i+1, query_put(i)) for i in range(40)]))
        self.assertIsNotNone(e.flush_l0())
        # Optimistic: move q004 (design) onto eng with top priority.
        e.apply_local('local-1', dump(patch('q004', teamId=text('eng'), priority=i64(-1))))
        base_eng = overlay_ids(e, None, 'eng')
        self.assertEqual(base_eng[0], 'q004')
        self.assertEqual(e.list_overlays(), [])

        # Create: a clean draft and a fork of the optimistic overlay.
        e.create_overlay('fork', True)
        e.create_overlay('draft', False)
        self.assertEqual(e.list_overlays(), ['draft', 'fork'])
        for name, from_optimistic in [('', False), ('fork', False), ('draft', True)]:
            with self.subTest(name=name), self.assertRaises(EngineError):
                e.create_overlay(name, from_optimistic)
        self.assertEqual(e.list_overlays(), ['draft', 'fork'])

        # The fork starts with the optimistic edit, the draft without it.
        self.assertEqual(overlay_ids(e, 'fork', 'eng'), base_eng)
        confirmed_eng = base_eng[1:]
        self.assertEqual(overlay_ids(e, 'draft', 'eng'), confirmed_eng)

        # Writes land in one overlay only.
        out = load(e.apply_local_to_overlay('draft', 'draft-1', dump(put('d1', 'draft login', -9, 'eng'))))
        self.assertEqual((out['pending']['clientEventId'], out['pending']['op']['id']), ('draft-1', rid('d1')))
        self.assertEqual(len(out['affected']), 1, out)
        self.assertEqual(out['affected'][0]['key']['id'], rid('d1'))
        self.assertIs(out['affected'][0]['deleted'], False)
        out = load(e.apply_local_to_overlay('fork', 'fork-1', dump(put('f1', 'fork login', -7, 'eng'))))
        self.assertEqual(out['pending']['clientEventId'], 'fork-1')
        self.assertEqual(overlay_ids(e, 'draft', 'eng'), ['d1', *confirmed_eng])
        self.assertEqual(overlay_ids(e, 'fork', 'eng'), ['f1', *base_eng])
        self.assertEqual(overlay_ids(e, None, 'eng'), base_eng)
        self.assertEqual(len(load(e.pending_mutations_json())), 1)

        # Count, aggregate and explain see each overlay's own rows.
        eng = spec_json('eng', 1)
        count = e.count_query_json(eng)
        self.assertEqual(count, len(base_eng))
        self.assertEqual(e.count_query_in_overlay_json('draft', eng), count)
        self.assertEqual(e.count_query_in_overlay_json('fork', eng), count+1)
        spec = dump(dict(model='Issue', filter=dict(type='eq', field='teamId', value=text('eng')), aggregate=dict(
            groups=[], measures=[dict(name='n', kind='countAll'), dict(name='minPriority', kind='min', field='priority')])))
        for name, want in [('draft', [count, -9]), ('fork', [count+1, -7])]:
            columns = load(e.aggregate_in_overlay_json(name, spec))['groups'][0]['columns']
            self.same([columns['n']['v'], columns['minPriority']['v']], want)
        self.same(load(e.explain_in_overlay_json('draft', spec_json('eng', 2), None, True))['counts']['rowsReturned'], 2)

        # Missing overlays and malformed ops are errors.
        with self.assertRaises(EngineError):
            e.apply_local_to_overlay('nope', 'x', dump(put('x', 'x', 1, 'eng')))
        with self.assertRaises(InvalidJson):
            e.apply_local_to_overlay('draft', 'x', '{')
        with self.assertRaises(EngineError):
            e.promote_overlay('nope')
        with self.assertRaises(EngineError):
            e.count_query_in_overlay_json('nope', eng)

        # Discard drops the fork (and its write) without touching anything else.
        self.assertIs(e.discard_overlay('fork'), True)
        self.assertIs(e.discard_overlay('fork'), False)
        self.assertEqual(e.list_overlays(), ['draft'])
        with self.assertRaises(EngineError):
            e.query_in_overlay_json('fork', eng)
        self.assertIsNone(e.get('Issue', rid('f1')))

        # Promote moves the draft's mutations into the default optimistic overlay.
        out = load(e.promote_overlay('draft'))
        self.assertEqual([p['clientEventId'] for p in out['pending']], ['draft-1'], out)
        self.assertEqual(out['affected'][0]['key']['id'], rid('d1'))
        self.assertEqual(e.list_overlays(), [])
        self.assertIs(e.discard_overlay('draft'), False)
        with self.assertRaises(EngineError):
            e.promote_overlay('draft')
        self.assertEqual(pending_ids(e), ['local-1', 'draft-1'])
        self.assertEqual(title(e.get('Issue', rid('d1'))), 'draft login')
        self.assertEqual(overlay_ids(e, None, 'eng'), ['d1', *base_eng])
        self.assertEqual(e.count_query_json(eng), count+1)


# The JSON of the server and of web clients through the engine.

def lockfile(example):
    return (ROOT/'examples'/example/'syncbase.lock.json').read_text()


def canvas_engine():
    return lib.open(lib.schema_json_from_lockfile(lockfile('canvas')))


def server_node(id, y, seq):
    """A `CanvasNode` as `/sync/bootstrap` sends it."""
    def f(v):
        return dict(seq=seq, kind='scalar', value=v)
    return dict(key=dict(model='CanvasNode', id=rid(id)), row=dict(
        fields=dict(boardId=f('main'), x=f(12.5), y=f(y), text=f('North star'), locked=f(False), votes=dict(seq=seq, kind='crdt', value=dict(
            checkpoint=dict(__u8=[]), checkpointCoveredSeq=0, updates=[dict(seq=seq, bytes=dict(__u8=[83, 66, 87, 1, 7]))]))),
        deletedAt=None, recreatedSeq=seq, syncGroupsSeq=seq, syncGroups=['board:main'], updatedSeq=seq))


def hydrate_server(e, rows, head):
    e.hydrate_rows(lib.engine_rows_from_server(dump(rows)), head)


def app_row(e, model, id):
    return next((r for r in load(lib.client_rows_from_engine(e.scan_model(model))) if r['id'] == rid(id)), None)


def local(e, event_id, op):
    e.apply_local(event_id, lib.engine_op_from_client(dump(op)))


def apply_server(e, sent):
    b = lib.engine_batch_from_server(dump(sent), e.head_seq())
    if b is not None:
        e.apply_server_batch(b)


class Shapes(Test):
    def test_server_rows_hydrate_and_read_back_as_plain_values(self):
        e = canvas_engine()
        hydrate_server(e, [server_node('c-goal', 620, 23)], 34)
        self.assertEqual(e.head_seq(), 34)
        node = app_row(e, 'CanvasNode', 'c-goal')
        self.assertEqual(node['model'], 'CanvasNode')
        self.same({k: node['fields'][k] for k in ('x', 'y', 'locked', 'text')}, dict(x=12.5, y=620, locked=False, text='North star'))
        self.same(node['crdt']['votes'], [{'$bytes': [83, 66, 87, 1, 7]}])
        # Arrays and objects are `Json` values; integral floats are `I64`.
        op = load(lib.engine_op_from_client(dump(patch('i', labels=['SQL'], n=3.0, f=0.5))))
        self.same(op['fields'], dict(labels=dict(t='Json', v='["SQL"]'), n=i64(3), f=dict(t='F64', v=0.5)))
        self.assertIsNone(op.get('sync_groups'))

    def test_server_batches_settle_acked_held_and_rejected_writes(self):
        e = canvas_engine()
        hydrate_server(e, [server_node('c1', 10, 5)], 10)
        row = dict(model='CanvasNode', id=rid('c1'))
        votes = [83, 66, 87, 1, 9, 2, 1, 110, 9, 0, 1, 112, 9, 0]

        def change(**fields):
            return dict(row, op='patch', fields=fields)
        local(e, 'me:1', change(text='mine'))
        local(e, 'me:2', change(y=99))
        local(e, 'me:3', change(x=1.5))
        local(e, 'me:4', change(locked=True))
        local(e, 'me:5', dict(row, op='crdtUpdate', field='votes', update={'$bytes': votes}))

        # What the server is sent: plain values, bytes as `$bytes` (a byte string once SBW1-encoded).
        sent = load(lib.client_mutations_from_engine(e.pending_mutations_json()))
        self.same(sent[1]['op'], change(y=99))
        self.same(sent[4]['op']['update'], {'$bytes': votes})
        frame = lib.encode_wire_json(dump(dict(type='mutate', mutations=sent)))
        self.same(load(lib.decode_wire_json(frame))['mutations'], sent)

        # me:1 and me:2 commit as themselves; me:3 already committed (the server's ack); me:4 rejected, so
        # its optimistic value goes.
        apply_server(e, dict(
            events=[dict(seq=11, clientEventId='me:1', op=dict(change(text='mine'), syncGroups=['board:main']), syncGroups=['board:main']),
                    dict(seq=12, clientEventId='me:2', op=change(y=99))],
            rejected=[dict(clientEventId='me:4', reason='forbidden')], ackedClientEventIds=['me:3'], headSeq=12, prevSeq=10))
        self.assertEqual(e.head_seq(), 12)
        self.assertEqual(pending_ids(e), ['me:5'])
        fields = app_row(e, 'CanvasNode', 'c1')['fields']
        self.assertEqual(fields['text'], 'mine')
        self.same(fields['y'], 99)
        self.same(fields['x'], 12.5, 'an acked write without its event leaves the confirmed value')
        self.same(fields['locked'], False, 'a rejected write rolls back')

        # An event the replica already holds still settles the write it carries, and is not applied again.
        apply_server(e, dict(events=[dict(seq=12, clientEventId='me:5', op=dict(row, op='crdtUpdate', field='votes', update=votes))], rejected=[], headSeq=12))
        self.assertEqual(pending_ids(e), [])
        self.same(app_row(e, 'CanvasNode', 'c1')['crdt']['votes'], [{'$bytes': [83, 66, 87, 1, 7]}])
        self.assertIsNone(lib.engine_batch_from_server(dump(dict(events=[], rejected=[], headSeq=0, durableSeq=12)), 12))

        # An eviction that is no object is refused: a trap would end the app.
        with self.assertRaises(InvalidJson):
            lib.engine_batch_from_server(dump(dict(partitionId='p', events=[], headSeq=1, evictedKeys=[3])), 0)
        # So is one that does not say when the row left.
        for odd in [None, row, dict(row, seq='13')]:
            b = lib.engine_batch_from_server(dump(dict(partitionId='p', events=[], headSeq=13, evictedKeys=[odd])), 0)
            self.assertIsNotNone(b)
            with self.subTest(odd=odd), self.assertRaises(InvalidJson):
                e.apply_server_batch(b)

        # A put without groups takes the event's groups (a replica without the row would make an ungrouped one).
        apply_server(e, dict(events=[dict(seq=13, clientEventId=None, syncGroups=['board:main'], op=dict(
            op='put', model='CanvasNode', id=rid('c2'), fields=dict(boardId='main', y=5)))], rejected=[], headSeq=13))
        self.assertEqual(row_state(load(e.get('CanvasNode', rid('c2'))))['sync_groups'], ['board:main'])

    def test_client_query_specs_run_on_the_engine(self):
        e = canvas_engine()
        hydrate_server(e, [server_node('low', 50, 1), server_node('top', 620, 2), server_node('mid', 300, 3)], 3)
        spec = dict(model='CanvasNode', filter=dict(type='and', clauses=[
            dict(type='eq', field='boardId', value='main'), dict(type='range', field='y', gte=100)]),
            sort=[dict(field='y', direction='desc')], limit=5, includeTotal=True)
        answer = e.query_json(lib.engine_query_spec_from_client(dump(spec)))
        out = load(lib.client_query_result_from_engine(answer, 'CanvasNode'))
        self.assertEqual([name_of(r['id']) for r in out['rows']], ['top', 'mid'])
        self.same(out['total'], 2)
        self.same(out['rows'][0]['fields']['y'], 620)

    def test_the_schema_of_a_lockfile_says_which_models_live_in_rooms(self):
        """Clients open a model's rooms by the `scope` of the lockfile."""
        scope = dict(kind='session', parent='Session', foreignKey='sessionId')

        def model(name, **more):
            return dict(name=name, loadStrategy='partial', fields=[dict(name='sessionId', kind='string', indexed=True)], **more)
        schema = lib.schema_json_from_lockfile(dump(dict(lockfileVersion=1, ir=dict(models=[model('Message', scope=scope), model('Session')]))))
        models = load(schema)['models']
        self.same(models['Message']['scope'], scope)
        self.assertNotIn('scope', models['Session'])
        lib.open(schema)


class AdjustQuarter:
    """`adjustQuarter` as an app would write it natively: `{"error"}` for a payload it refuses."""

    def apply(self, name, model, id, current, payload):
        assert name == 'adjustQuarter', name
        p = load(payload)
        if type(p['delta']) not in (int, float):
            return dump(dict(error='delta must be a number'))
        now = load(current)['fields'].get(p['quarter']) if current else None
        now = now if type(now) in (int, float) else 0
        return dump(dict(ops=[dict(op='patch', model=model, id=p.get('row', id), fields={p['quarter']: float(round(now+p['delta']))})]))


class Reentrant:
    """A handler that (wrongly) calls the engine gets an error instead of waiting for its lock forever."""
    engine = failed = None

    def apply(self, name, model, id, current, payload):
        try:
            self.engine.pending_mutations_json()
            self.failed = False
        except FfiError:
            self.failed = True
        return dump(dict(ops=[dict(op='patch', model=model, id=id, fields=dict(q1=1))]))


def sheet_engine(handler):
    lock = lockfile('spreadsheet')
    schema = load(lib.schema_json_from_lockfile(lock))
    schema['models']['BudgetRow']['fields'].append(dict(name='log', fieldType='crdt'))
    return lib.open_with_commands(dump(schema), None, dump(load(lock)['ir']['commands']), ['adjustQuarter'], handler)


def hydrate_line(e, q1, status):
    def f(v):
        return dict(seq=1, kind='scalar', value=v)
    hydrate_server(e, [dict(key=dict(model='BudgetRow', id=rid('r1')), row=dict(
        fields=dict(workbookId=f('fy2026'), q1=f(q1), status=f(status)),
        deletedAt=None, recreatedSeq=1, syncGroupsSeq=1, syncGroups=['sheet:fy2026'], updatedSeq=1))], 1)


def command(name, **payload):
    return dict(op='command', name=name, model='BudgetRow', id=rid('r1'), payload=payload)


class Commands(Test):
    def sheet(self, e, name, want):
        self.same(app_row(e, 'BudgetRow', 'r1')['fields'][name], want)

    def test_a_store_with_a_command_in_its_log_opens_with_the_apps_commands(self):
        """A log an earlier version wrote holds the command itself: it replays with the handlers given to
        `open_with_commands`, and opening without them says so."""
        path = self.directory()
        op = dict(op='command', name='adjustQuarter', model='BudgetRow', id=rid('r1'), payload=dict(t='Json', v='{"quarter":"q1","delta":50}'))
        Path(path, 'wal').mkdir()
        Path(path, 'wal/wal.jsonl').write_text(dump(dict(seq=1, clientEventId='me:1', op=op)) + '\n')
        schema = lib.schema_json_from_lockfile(lockfile('spreadsheet'))
        e = lib.open_with_commands(schema, path, None, ['adjustQuarter'], AdjustQuarter())
        self.assertEqual(e.head_seq(), 1)
        self.sheet(e, 'q1', 50)
        e.let_go()
        with self.assertRaises(FfiError) as why:
            lib.open_with_commands(schema, path, None, [])
        self.assertIn('unknown command: adjustQuarter', str(why.exception))

    def test_app_commands_predict_locally_and_re_expand_on_rebase(self):
        e = sheet_engine(AdjustQuarter())
        hydrate_line(e, 100.0, 'flagged')
        local(e, 'me:1', command('adjustQuarter', quarter='q1', delta=50))
        self.sheet(e, 'q1', 150)
        # What goes to the server is the command, for its JS to expand.
        self.assertEqual(load(lib.client_mutations_from_engine(e.pending_mutations_json()))[0]['op']['op'], 'command')

        def committed(seq, event_id, q1):
            apply_server(e, dict(events=[dict(seq=seq, clientEventId=event_id, op=dict(
                op='patch', model='BudgetRow', id=rid('r1'), fields=dict(q1=q1)))], headSeq=seq))
        # Someone else's nudge commits first (as the server's expanded patch): ours applies on top.
        committed(2, 'other:1', 1000)
        self.sheet(e, 'q1', 1050)
        self.assertEqual(pending_ids(e), ['me:1'])
        # The commit of ours carries the server's expansion and settles it.
        committed(3, 'me:1', 1050)
        self.assertEqual(pending_ids(e), [])
        self.sheet(e, 'q1', 1050)

    def test_commands_without_a_handler_queue_and_handler_errors_reject(self):
        e = sheet_engine(AdjustQuarter())
        hydrate_line(e, 100.0, 'flagged')
        # `setRowStatus` is serverOnly and unhandled: queued, no local effect, sent as is.
        local(e, 'me:1', command('setRowStatus', status='approved'))
        self.assertEqual(pending_ids(e), ['me:1'])
        self.sheet(e, 'status', 'flagged')

        # A handler's `{"error"}` rejects the write; a name no one knows fails too.
        for op, reason in [
                (command('adjustQuarter', quarter='q1', delta='lots'), ''),
                (command('noSuchCommand'), ''),
                (command('adjustQuarter', quarter='q1', delta=1, row='r2'), "invalid row ID 'r2'"),
                (command('adjustQuarter', quarter='log', delta=1), "'BudgetRow.log' is a CRDT field")]:
            made = lib.engine_op_from_client(dump(op))
            with self.subTest(op=op):
                with self.assertRaises(FfiError) as why:
                    e.apply_local('me:x', made)
                self.assertIn(reason, str(why.exception))
        self.assertEqual(pending_ids(e), ['me:1'])

        # Without a handler, the lockfile's serverOnly `adjustQuarter` queues too.
        plain = sheet_engine(None)
        hydrate_line(plain, 100.0, 'flagged')
        local(plain, 'me:1', command('adjustQuarter', quarter='q1', delta=50))
        self.sheet(plain, 'q1', 100)

    def test_next_writes_names_the_rows_to_follow_and_takes_500_writes_at_a_time(self):
        schema = load(lib.schema_json_from_lockfile(lockfile('spreadsheet')))
        schema['models']['BudgetRow']['loadStrategy'] = 'partial'
        schema['models']['Workbook']['loadStrategy'] = 'instant'
        e = lib.open_with_commands(dump(schema), None, None, ['adjustQuarter'], AdjustQuarter())
        hydrate_line(e, 100.0, 'flagged')

        def after(n):
            return load(e.next_writes(n))

        def change(model, id):
            return dict(op='patch', model=model, id=rid(id), fields={})
        self.same(after(0), dict(mutations=[], rows=[], through=0))
        local(e, 'me:0', dict(op='batch', model='BudgetRow', id=rid('r1'), ops=[
            command('adjustQuarter', quarter='q1', delta=1, row=rid('r2')), change('BudgetRow', 'r3'), change('Workbook', 'w1')]))
        first = after(0)
        self.assertEqual(len(first['mutations']), 1)
        self.assertEqual(first['mutations'][0]['op']['ops'][0]['op'], 'command')
        self.same(first['rows'], [dict(model='BudgetRow', id=rid(r)) for r in ['r1', 'r2', 'r3']])

        for i in range(1, 601):
            local(e, f'me:{i}', change('BudgetRow', 'r1'))
        self.assertEqual(e.pending_count(), 601)
        a = after(0)
        b = after(a['through'])
        every = [f'me:{i}' for i in range(601)]
        self.assertEqual([[m['clientEventId'] for m in page['mutations']] for page in (a, b)], [every[:500], every[500:]])
        self.same(b['rows'], [dict(model='BudgetRow', id=rid('r1'))])
        self.assertEqual(after(b['through'])['mutations'], [])

    def test_a_handler_calling_the_engine_errors_instead_of_deadlocking(self):
        h = Reentrant()
        e = h.engine = sheet_engine(h)
        hydrate_line(e, 100.0, 'flagged')
        local(e, 'me:1', command('adjustQuarter', quarter='q1', delta=1))
        self.assertIs(h.failed, True)
        e.pending_mutations_json()
        h.engine = None


LISTS = dump(dict(models=dict(Task=dict(name='Task', loadStrategy='partial', indexes=[], fields=[
    dict(name='title', fieldType='string', indexed=False, lazy=False), dict(name='team', fieldType='string', indexed=True, lazy=False)]))))
ROWS_KEPT = 1000


def task_rows(n, group):
    """The rows that puts at 1, 2, ... make."""
    return dump([[dict(model='Task', id=rid(f't{i}')), dict(
        fields=dict(title=dict(seq=i+1, value=dict(kind='Scalar', data=text('theirs')))), deleted_at=None, sync_groups=[group],
        updated_seq=i+1, recreated_seq=i+1, sync_groups_seq=i+1)] for i in range(n)])


class Replicas(Test):
    def test_unsent_edits_survive_a_killed_app(self):
        """An app is killed between any two of these steps, so nothing here ends by closing the engine."""
        path, kept = self.directory(), []

        def reopen():
            kept.append(lib.open(LISTS, path))
            return kept[-1]
        e = reopen()
        loading = e.begin_load()
        loading.load_snapshot(task_rows(ROWS_KEPT+5, 'a'), 9000, '{}', ['a'])
        e.finish_load(loading)
        # The oldest rows, which the cleanup at the next start takes, but for those with an edit.
        e.apply_local('c1', dump(dict(op='patch', model='Task', id=rid('t0'), fields=dict(title=text('mine')))))
        for _ in range(2):
            e = reopen()
            self.assertIs(e.is_complete(), True)
            self.assertEqual(e.pending_count(), 1)
            self.assertEqual(title(e.get('Task', rid('t0'))), 'mine')
            self.assertIsNone(e.get('Task', rid('t1')))
            self.assertIn('c1', e.next_writes(0))
        reopen().clear()
        e = reopen()
        self.assertEqual((e.pending_count(), e.is_complete()), (0, False))

    def test_a_list_fetched_before_a_row_left_is_refused(self):
        e = lib.open(LISTS)
        token = e.read_token()
        e.purge_unauthorized_rows(['a'])
        with self.assertRaises(Stale):
            e.hydrate_slice(Slice('Task', 'team', 'eng'), task_rows(1, 'b'), token)
        self.assertIsNone(e.get('Task', rid('t0')))
        loading = e.begin_load()
        loading.load_snapshot(task_rows(1, 'b'), 1, '{}', ['b'])
        e.clear()
        with self.assertRaises(Stale):
            e.finish_load(loading)
        self.assertIsNone(e.get('Task', rid('t0')))
        self.assertIs(e.is_complete(), False)


def element(tag, *children, **attrs):
    return dict(kind='element', tag=tag, attrs=attrs, children=children)


def words(*deltas):
    return dict(kind='text', deltas=[dict(insert=d) if isinstance(d, str) else dict(insert=d[0], attrs={d[1]: {}}) for d in deltas])


class Documents(Test):
    def test_yrs_replicas_edit_concurrently_and_converge(self):
        a = lib.document()
        base = a.set_text('body', 'Hello')
        b = lib.document(base)
        self.assertEqual(b.get_text('body'), 'Hello')

        # Concurrent edits on both replicas.
        updates = [base, a.insert_text('body', 5, ' world'), a.insert_text('title', 0, 'Greeting'),
                   b.insert_text('body', 0, 'Oh, '), b.delete_text('body', 4, 1)]
        self.assertEqual(b.get_text('body'), 'Oh, ello')

        # Exchange diffs via state vectors.
        for_b, for_a = a.encode_diff(b.encode_state_vector()), b.encode_diff(a.encode_state_vector())
        a.apply_update(for_a)
        b.apply_update(for_b)
        self.assertEqual([a.get_text('body'), b.get_text('body')], ['Oh, ello world']*2)
        self.assertEqual(b.get_text('title'), 'Greeting')
        self.assertEqual(a.encode_state_vector(), b.encode_state_vector())

        # Merging the raw update log yields the same document.
        c = lib.document(lib.merge_yrs_updates(updates))
        self.assertEqual((c.get_text('body'), c.get_text('title')), ('Oh, ello world', 'Greeting'))
        self.assertEqual(lib.document(a.encode_state_as_update()).get_text('body'), 'Oh, ello world')

        # UTF-16 indexes, clamping, and full replacement.
        d = lib.document()
        d.set_text('t', 'a😀b')
        d.insert_text('t', 3, '!')  # after the surrogate pair
        self.assertEqual(d.get_text('t'), 'a😀!b')
        d.delete_text('t', 1, 2)
        self.assertEqual(d.get_text('t'), 'a!b')
        d.insert_text('t', 999, '?')
        d.delete_text('t', 2, 999)
        self.assertEqual(d.get_text('t'), 'a!')
        d.set_text('t', 'replaced')
        self.assertEqual((d.get_text('t'), d.get_text('missing')), ('replaced', ''))

        with self.assertRaises(YrsError):
            lib.merge_yrs_updates([b'\xff\xff'])
        with self.assertRaises(FfiError):
            lib.document(b'\xff\xff\xff')

    def test_yrs_xml_fragment_rich_text_edits_marks_and_relative_positions(self):
        a, b = lib.document(), lib.document()
        self.assertNotEqual(a.client_id(), 0)
        # A Tiptap-style fragment with a heading (numeric level!), a paragraph with marks, and a bulletList.
        b.apply_update(a.xml_insert_nodes_json('body', [], 0, dump([
            element('heading', words('Why we exist'), level=2),
            element('paragraph', words('Ship ', ('fast', 'bold'), ' with ', ('syncbase', 'code'))),
            element('bulletList', element('listItem', element('paragraph', words('Clarity first'))))])))
        nodes = load(b.get_xml_fragment_json('body'))
        self.assertEqual(nodes[0]['tag'], 'heading')
        self.same(nodes[0]['attrs']['level'], 2)
        fast = nodes[1]['children'][0]['deltas'][1]
        self.assertEqual(fast['insert'], 'fast')
        self.same(fast['attrs']['bold'], {})
        self.assertEqual(b.get_xml_fragment_plain_text('body'), 'Why we exist\nShip fast with syncbase\nClarity first')

        # Track a relative cursor right before "fast" (UTF-16 index 5 in paragraph text [1, 0]).
        cursor = b.xml_relative_position_json('body', [1, 0], 5, 0)
        self.assertIsNotNone(cursor)

        # Concurrent edits: A inserts before the cursor, B formats "fast" as italic and inserts at end.
        ua = a.xml_text_insert('body', [1, 0], 0, '🚀 ', '{}')
        ub = [b.xml_text_format('body', [1, 0], 5, 4, '{"italic":{}}'), b.xml_text_insert('body', [1, 0], 23, '!', '{}')]
        for u in ub:
            a.apply_update(u)
        b.apply_update(ua)
        self.assertEqual(a.get_xml_fragment_json('body'), b.get_xml_fragment_json('body'))
        self.assertEqual(a.get_xml_fragment_plain_text('body'), 'Why we exist\n🚀 Ship fast with syncbase!\nClarity first')

        def resolved(d, place):
            self.assertIsNotNone(place)
            found = load(d.xml_resolve_relative_position_json('body', place))
            return {k: found[k] for k in ('path', 'index', 'isText')}
        # "🚀 " is 3 UTF-16 code units (surrogate pair + space), so the relative position moved 5 -> 8.
        self.same(resolved(a, cursor), dict(path=[1, 0], index=8, isText=True))
        # An end-of-line relative position (index == len) must also produce and resolve cleanly.
        self.same(resolved(b, a.xml_relative_position_json('body', [0, 0], 12, 0)), dict(path=[0, 0], index=12, isText=True))

        # Change heading level attribute and delete the bullet list.
        level = a.xml_set_element_attr('body', [0], 'level', '3')
        gone = a.xml_delete_children('body', [], 2, 1)
        b.apply_update(level)
        b.apply_update(gone)
        nodes = load(b.get_xml_fragment_json('body'))
        self.assertEqual(len(nodes), 2)
        self.same(nodes[0]['attrs']['level'], 3)


BODY = b'\x01\x04body'


def yjs(count, client, clock, blocks):
    """An update of client `client` from clock `clock` on: `blocks` are the bytes after that."""
    return bytes([1, count, client, clock]) + blocks + b'\0'


class Updates(Test):
    def text_after(self, *updates):
        """The text of `body` after these updates, in a document that got them and in one that loads its state."""
        doc = lib.document()
        for u in updates:
            doc.apply_update(u)
        again = lib.document(doc.encode_state_as_update())
        found = doc.get_text('body')
        self.assertEqual(again.get_text('body'), found)

        # Small numbers, so each client is two bytes. They come in any order.
        def clocks(d):
            v = d.encode_state_vector()[1:]
            return {v[i:i+2] for i in range(0, len(v), 2)}
        self.assertEqual(clocks(again), clocks(doc))
        self.assertEqual(lib.document(lib.merge_yrs_updates(updates)).get_text('body'), found)
        return found

    def test_yjs_deletions_wait_for_their_text(self):
        first, second = yjs(1, 1, 0, b'\x04' + BODY + b'\x03abc'), yjs(1, 1, 3, b'\x84\x01\x02\x03def')
        gone = bytes([0, 1, 1, 1, 1, 4])
        self.assertEqual(self.text_after(gone, first, second), 'af')
        self.assertEqual(self.text_after(first, gone, second), 'af')
        self.assertEqual(self.text_after(second, gone, first), 'af')

    def test_yjs_edits_inside_an_emoji_keep_all_other_text(self):
        base = yjs(1, 1, 0, b'\x04' + BODY + '\x06a😀b'.encode())
        inside = yjs(1, 2, 0, b'\xc4\x01\x01\x01\x02\x01X')
        self.assertEqual(self.text_after(base, inside), 'a\ufffdX\ufffdb')
        self.assertEqual(self.text_after(base, bytes([0, 1, 1, 1, 2, 1])), 'a\ufffdb')

        # An edit made here takes the whole character.
        for edit, args, want in [('insert_text', (2, 'x'), 'a😀xb'), ('delete_text', (1, 1), 'ab'), ('delete_text', (2, 1), 'a😀')]:
            d = lib.document(base)
            getattr(d, edit)('body', *args)
            self.assertEqual(d.get_text('body'), want)
        d = lib.document()
        d.xml_insert_nodes_json('f', [], 0, r'[{"kind":"text","deltas":[{"insert":"a\ud83d\ude00b"}]}]')
        d.xml_text_insert('f', [0], 2, 'x')
        d.xml_text_delete('f', [0], 1, 1)
        self.assertEqual(d.get_xml_fragment_json('f'), '[{"kind":"text","deltas":[{"insert":"axb"}]}]')

    def test_yjs_blocks_without_a_place_do_not_stop_the_others(self):
        hello, world = yjs(1, 5, 0, b'\x04' + BODY + b'\x05hello'), yjs(1, 5, 5, b'\x84\x05\x04\x06 world')
        for bad in [
                b'\x01\x01\x07\x00\x04\x00\x05\x01\x01!\x00',  # the parent is a letter
                b'\x02\x01\x08\x00\x84\x07\x00\x01!\x01\x07\x00\x84\x08\x00\x01!\x00',  # each waits for the other
                b'\x01\x01\x07\x00\x84\x05\x63\x01!\x00']:  # waits forever
            for order in [(bad, hello, world), (hello, bad, world), (world, hello, bad)]:
                with self.subTest(order=order):
                    self.assertEqual(self.text_after(*order), 'hello world')
            doc = lib.document()
            for _ in range(3):
                doc.apply_update(bad)
            self.assertLessEqual(len(doc.encode_state_as_update()), len(bad)+2, 'what waits piles up')

    def test_yjs_hooks_and_subdocuments_pass_through(self):
        # map.h = new Y.XmlHook("hook"), map.d = a subdocument, then text.
        update = yjs(3, 1, 0, b'\x27\x01\x03map\x01h\x05\x04hook\x29\x01\x03map\x01d\x04guid\x76\x00\x04' + BODY + b'\x02hi')
        self.assertEqual(self.text_after(update), 'hi')
        doc = lib.document(update)
        self.assertEqual(doc.encode_state_as_update(), update)
        self.assertEqual(doc.encode_diff(b'\0'), update)

        doc = lib.document(yjs(1, 1, 0, b'\x07\x01\x01f\x05\x04hook'))
        self.assertEqual(doc.get_xml_fragment_json('f'), '[]')
        with self.assertRaises(FfiError):
            doc.xml_set_element_attr('f', [0], 'a', '1')

    def test_yjs_nodes_after_a_value_that_is_no_node_are_read(self):
        # Elements with a "!" between them, of which the text is only a value.
        doc = lib.document(yjs(3, 1, 0, b'\x07\x01\x01f\x03\x01p\x84\x01\x00\x01!\x87\x01\x01\x03\x01q'))
        self.assertEqual(doc.get_xml_fragment_json('f'),
                         '[{"kind":"element","tag":"p","attrs":{},"children":[]},{"kind":"element","tag":"q","attrs":{},"children":[]}]')
        place = doc.xml_relative_position_json('f', [2], 0, -1)
        self.assertEqual(doc.xml_resolve_relative_position_json('f', place), '{"path":[2],"index":0,"isText":false}')

    def test_yjs_updates_that_would_crash_are_refused(self):
        large = b'\x01\x01\x80\x80\x80\x80\x10\x00\x04\x01\x01t\x01a\x00'
        deep = b'\x01\x01\x01\x00\x08\x01\x01a\x01' + b'\x75\x01'*100_000 + b'\x7e\x00'
        counts = b'\x01\x01\x01\x00\x08\x01\x01a\xff\xff\xff\xff\x0f\x7e\x00'
        doc = lib.document()
        doc.set_text('body', 'kept')
        before = doc.encode_state_as_update()
        for bad in [large, counts]:
            with self.assertRaises(FfiError):
                doc.apply_update(bad)
        self.assertEqual(doc.encode_state_as_update(), before)
        # 100,000 lists in one another do not run out of stack.
        doc.apply_update(deep)
        self.assertEqual(doc.get_text('body'), 'kept')
        with self.assertRaises(YrsError) as why:
            lib.merge_yrs_updates([large])
        self.assertEqual(why.exception.msg, 'a client id has more than 32 bits')
        # A value where a text has its characters.
        doc = lib.document(yjs(2, 1, 0, b'\x04' + BODY + b'\x01a\x88\x01\x00\x01\x7e'))
        doc.set_text('body', 'new')
        self.assertEqual(doc.get_text('body'), 'new')

    def test_a_new_yjs_node_at_the_start_goes_first(self):
        # A fragment that holds <old/> of client 1, below any id made here.
        doc = lib.document(yjs(1, 1, 0, b'\x07\x01\x01f\x03\x03old'))
        doc.xml_insert_nodes_json('f', [], 0, '{"kind":"element","tag":"new"}')
        self.assertEqual([n['tag'] for n in load(doc.get_xml_fragment_json('f'))[:2]], ['new', 'old'])


if __name__ == '__main__':
    unittest.main()
