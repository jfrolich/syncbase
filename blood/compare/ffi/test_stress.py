"""Threads, handlers that misbehave, and objects let go of while in use: python compare/ffi/test_stress.py,
with the library in SYNCBASE_FFI_LIB. SYNCBASE_FFI_ROUNDS multiplies the work (1 for the usual run)."""
import os
import queue
import tempfile
import threading
import time
import unittest

from library import FfiError, InvalidJson, Panic, Poisoned, Slice, Task, at_once, current, dump, load, name_of, result, rid, shown

THREADS = 8
lib = current()


def rounds(n):
    return n*int(os.environ.get('SYNCBASE_FFI_ROUNDS', 1))


def schema(**more):
    return dump({'models': {'Issue': {'name': 'Issue', **more, 'fields': [
        {'name': 'title', 'fieldType': 'string', 'fullText': True}, {'name': 'teamId', 'fieldType': 'string', 'indexed': True}]}}})


def text(v):
    return dict(t='String', v=v)


def put(id, title, team):
    return dict(op='put', model='Issue', id=rid(id), sync_groups=['g'], fields=dict(title=text(title), teamId=text(team)))


def run(what):
    return dump(dict(op='command', name='run', model='Issue', id=rid('x'), payload=dict(t='Json', v=dump(what))))


def with_handler(handler):
    return lib.open_with_commands(schema(), None, dump([dict(name='run', op=dict(kind='serverOnly'))]), ['run'], handler)


def titles(e):
    return {name_of(key['id']): row['fields']['title']['value']['data']['v'] for key, row in load(e.scan_model('Issue'))}


def untitled(e):
    """How many rows of the lists there are, which have no title."""
    return sum(row['fields'].get('title') is None for _, row in load(e.scan_model('Issue')))


class Waits:
    """Tells when a call is inside the handler and waits for leave to go on."""

    def __init__(self, inside, go, freed):
        self.inside, self.go, self.freed = inside, go, freed

    def apply(self, *_):
        self.inside.put(1)
        self.go.get(timeout=30)
        return dump(dict(ops=[dict(op='put', model='Issue', id=rid('y'), fields=dict(title='late', teamId='a'))]))

    def __del__(self):
        self.freed.append(1)


class Throws:
    def __init__(self, freed):
        self.freed = freed

    def apply(self, name, model, id, current, payload):
        if 'throw' in payload:
            raise RuntimeError('the app broke')
        return '{"ops":[]}'

    def __del__(self):
        self.freed.append(1)


REFUSED = 'error EngineError "a command handler called the engine; handlers must only read their arguments"'


class CallsBack:
    """Calls everything it can reach."""

    def __init__(self, other, doc):
        self.engine, self.other, self.doc, self.seen = None, other, doc, []

    def apply(self, *_):
        for e in (self.engine, self.other):
            self.seen.append(f'{result(e.get, "Issue", rid("x"))} {e.head_seq()} {e.schema_version()}')
            self.seen.append(result(e.apply_local, 'z:1', dump(put('z', 'z', 'z'))))
            more = [(e.pending_count,), (e.is_complete,), (e.next_writes, 9), (e.partition_seqs,), (e.take_id_clashes,), (e.take_dropped_writes,), (e.confirm_groups, [])]
            for call in more:
                assert result(*call) == REFUSED, (call[0].__name__, result(*call))
        self.doc.insert_text('t', 0, 'in')
        self.seen.append(self.doc.get_text('t'))
        self.seen.append(lib.document().get_text('t'))
        self.seen.append(result(lib.eval_sync_groups, '["a:{b}"]', '{"b":"c"}'))
        self.seen.append(result(lib.open(schema()).list_overlays))
        return '{"ops":[]}'


class Stress(unittest.TestCase):
    def directory(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        return d.name

    def test_threads_share_an_engine(self):
        for at in (None, self.directory()):
            with self.subTest(files=at is not None):
                self.share_an_engine(at)

    def share_an_engine(self, at):
        e = lib.open(schema(), at)
        e.create_overlay('draft', False)
        seq, lock, n = 0, threading.Lock(), rounds(30)

        def work(t):
            nonlocal seq
            mine = dump(dict(model='Issue', filter=dict(type='eq', field='teamId', value=text(f'team{t}'))))
            for i in range(n):
                id = f't{t}-{i:04}'
                with lock:
                    seq += 1
                    e.apply_server_batch(dump(dict(events=[dict(seq=seq, clientEventId=None, op=put(id, f'title {id}', f'team{t}'))], headSeq=seq)))
                e.apply_local(f'c{t}:{i}', dump(put(f'local-{id}', id, 'mine')))
                e.apply_local_to_overlay('draft', f'd{t}:{i}', dump(put(f'draft-{id}', id, 'draft')))
                self.assertIn(f'title {id}', e.get('Issue', rid(id)))
                self.assertEqual(e.count_query_json(mine), i+1)
                match i % 10:
                    case 3:
                        e.flush_l0()
                    case 6 if t == 0:
                        e.compact_all(0)
                    case 7:
                        self.assertIn(rid(id), e.query_json(mine))
                    case 8:
                        lib.open(schema()).head_seq()
                    case 9:
                        with self.assertRaises(InvalidJson):
                            e.query_json('{')
        at_once(THREADS, work)
        every = titles(e)
        self.assertEqual(len(every), 2*THREADS*n)
        for id, title in every.items():
            self.assertTrue(title == f'title {id}' or f'local-{title}' == id, f'{id}: {title}')
        self.assertEqual(e.head_seq(), THREADS*n)
        e.promote_overlay('draft')
        self.assertEqual(len(titles(e)), 3*THREADS*n)
        e.let_go()
        if at:
            again = lib.open(schema(), at)
            self.assertEqual(again.head_seq(), THREADS*n)
            # The writes that no server answered are saved too.
            self.assertEqual(len(titles(again)), 3*THREADS*n)

    def test_threads_share_a_replica(self):
        """Bootstraps, lists and pages from some threads while others ask what there is. Each answer is of one
        moment: a page moves the head and the position of its partition at once."""
        partial, at = schema(loadStrategy='partial'), self.directory()
        e = lib.open(partial, at)
        e.replace('[]', 0, '{}', ['g'])
        seq, lock, n = 0, threading.Lock(), rounds(20)

        def row(t, i):
            team = dict(seq=1, value=dict(kind='Scalar', data=text(f'team{t}')))
            return dump([[dict(model='Issue', id=rid(f't{t}-{i}')), dict(updated_seq=1, sync_groups=['g'], deleted_at=None, fields=dict(teamId=team))]])

        def work(t):
            nonlocal seq
            last, mine = 0, Slice('Issue', 'teamId', f'team{t}')
            for i in range(n):
                self.assertIn('deleted', e.hydrate_slice(mine, row(t, i), e.read_token()))
                if t % 2 == 0:
                    with lock:
                        seq += 1
                        event = dict(seq=seq, clientEventId=f'c{t}:{i}', partitionId='p', op=put(f'page{t}', 'x', 'none'))
                        e.apply_server_batch(dump(dict(events=[event], headSeq=seq, partitionSeqs=dict(p=seq))))
                else:
                    e.apply_local(f'w{t}:{i}', dump(put(f'local{t}', 'x', 'mine')))
                    page = load(e.next_writes(0))
                    self.assertLessEqual(len(page['mutations']), e.pending_count())
                now = load(e.partition_seqs()).get('p', 0)
                self.assertGreaterEqual(now, last, 'a position went back')
                last = now
                self.assertIs(e.is_complete(), True)
                self.assertEqual(e.confirm_groups(['g']), '{"affected":[],"lacks":false}')
                self.assertEqual((e.take_id_clashes(), e.take_dropped_writes()), ('[]', '[]'))
                self.assertIn(mine, e.held_slices())
        at_once(THREADS, work)
        self.assertEqual(e.pending_count(), THREADS//2*n)
        e.let_go()
        again = lib.open(partial, at)
        self.assertEqual(again.partition_seqs(), f'{{"p":{THREADS//2*n}}}')
        self.assertEqual(untitled(again), THREADS*n)

    def test_threads_share_a_document(self):
        d, n, updates = lib.document(), rounds(60), []

        def work(t):
            for i in range(n):
                updates.append(d.insert_text('t', i*7, f'<{t}:{i}>'))
                match i % 6:
                    case 1:
                        d.encode_state_vector()
                    case 2:
                        self.assertTrue(lib.document(d.encode_state_as_update()).get_text('t'))
                    case 3:
                        with self.assertRaises(FfiError):
                            d.apply_update(b'\xff'*3)
                    case 4:
                        updates.append(d.xml_insert_nodes_json('x', [], 0, '[{"kind":"element","tag":"p"}]'))
        at_once(THREADS, work)
        whole = d.get_text('t')
        self.assertEqual(len(whole), THREADS*sum(len(f'<0:{i}>') for i in range(n)))
        # The updates in any order make the same document.
        replica = lib.document()
        for u in reversed(updates):
            replica.apply_update(u)
        self.assertEqual(replica.get_text('t'), whole)
        self.assertEqual(replica.get_xml_fragment_json('x'), d.get_xml_fragment_json('x'))

    def test_threads_come_and_go(self):
        e, ids, lock = lib.open(schema()), set(), threading.Lock()
        for round in range(rounds(25)):
            def work(t):
                e.apply_local(f'{t}:{round}', dump(put(f'{t}', f'{round}', 'a')))
                docs = [lib.document() for _ in range(8)]
                for d in docs:
                    d.insert_text('t', 0, 'x')
                    id = d.client_id()
                    self.assertLess(id, 2**32)
                    with lock:
                        self.assertNotIn(id, ids, 'a client id came twice')
                        ids.add(id)
            at_once(THREADS, work)
        self.assertEqual(len(titles(e)), THREADS)
        # 1,600 random ids of 32 bits are not all in one half or quarter.
        self.assertEqual({id >> 29 for id in ids}, set(range(8)))

    def test_an_engine_let_go_of_in_use_lives_until_the_call_ends(self):
        inside, go, freed = queue.Queue(), queue.Queue(), []
        e = with_handler(Waits(inside, go, freed))
        # As in the hosts, each call has a reference of its own.
        writes = Task(shown, e.apply_local, 'a:1', run({}))
        inside.get(timeout=30)
        before = e.calls
        reads = Task(shown, e.get, 'Issue', rid('y'))
        # A host never frees an object that a call has yet to refer to, however slow its thread is.
        while e.calls == before:
            time.sleep(0)
        time.sleep(.02)
        self.assertTrue(reads.is_alive(), 'a call went past the lock')
        e.let_go()
        self.assertEqual(len(freed), 0)
        go.put(1)
        wrote, read = writes.result(), reads.result()
        self.assertRegex(wrote, f'^ok .*{rid("y")}')
        self.assertRegex(read, '^ok .*late')
        self.assertEqual(len(freed), 1)

    def test_objects_are_let_go_of_under_calls(self):
        def work(e, d, t):
            for i in range(5):
                e.apply_local(f'{t}:{i}', dump(put(f'{t}{i}', 'x', 'a')))
                d.insert_text('t', 0, 'x')
        for _ in range(rounds(40)):
            e, d = lib.open(schema()), lib.document()
            tasks = [Task(work, e, d, t) for t in range(4)]
            del e, d
            for t in tasks:
                t.result()

    def test_a_handler_that_throws_breaks_its_engine_only(self):
        freed, shared, n = [], lib.open(schema()), rounds(10)

        def work(t):
            for i in range(n):
                e = with_handler(Throws(freed))
                e.apply_local('a:1', run(dict(do='fine')))
                with self.assertRaisesRegex(Panic, 'the app broke'):
                    e.apply_local('a:2', run(dict(do='throw')))
                self.assertEqual((e.head_seq(), e.schema_version()), (0, 1))
                for f, *args in [(e.get, 'Issue', rid('x')), (e.pending_count,), (e.is_complete,), (e.held_slices,), (e.next_writes, 9),
                                 (e.partition_seqs,), (e.take_id_clashes,), (e.take_dropped_writes,), (e.confirm_groups, [])]:
                    with self.assertRaises(Poisoned, msg=f.__name__):
                        f(*args)
                shared.apply_local(f'{t}:{i}', dump(put(f'{t}-{i}', 'x', 'a')))
        at_once(THREADS, work)
        self.assertEqual(len(titles(shared)), THREADS*n)
        self.assertEqual(len(freed), THREADS*n)

    def test_a_handler_may_call_back_but_not_an_engine(self):
        other = lib.open(schema())
        other.apply_server_batch(dump(dict(events=[dict(seq=1, clientEventId=None, op=put('x', 'x', 'x'))], headSeq=1)))
        h = CallsBack(other, lib.document())
        e = h.engine = with_handler(h)
        e.apply_local('a:1', run({}))
        h.engine = None
        self.assertEqual(h.seen, [f'{REFUSED} 0 1', REFUSED]*2 + ['in', '', 'ok '+dump('["a:c"]'), REFUSED])
        self.assertEqual((e.head_seq(), other.head_seq()), (0, 1))

    def test_a_call_that_breaks_off_is_reported(self):
        """A trap in the library itself. The process goes on, and so does every other object."""
        shared, n = lib.open(schema()), rounds(20)

        def work(t):
            for i in range(n):
                e, d = lib.open(schema()), lib.document()
                e.apply_local('a:1', dump(put('x', 'x', 'x')))
                d.xml_insert_nodes_json('f', [], 0, '[{"kind":"text","deltas":[]}]')
                with self.assertRaisesRegex(Panic, '.'):
                    e.query_with_broken_filter(dump(dict(model='Issue')))
                with self.assertRaises(Poisoned):
                    e.get('Issue', rid('x'))
                with self.assertRaisesRegex(Panic, '.'):
                    d.insert_with_broken_marks()
                with self.assertRaisesRegex(Panic, 'lost when an earlier call broke off'):
                    d.encode_diff(b'\0')
                shared.apply_local(f'{t}:{i}', dump(put(f'{t}-{i}', 'x', 'a')))
        at_once(THREADS, work)
        self.assertEqual(len(titles(shared)), THREADS*n)

    def test_many_rows_come_back(self):
        """Pages, a flush, a compaction and another start, then rows by their ids and all in one answer."""
        at, n = self.directory(), 20_000
        e = lib.open(schema(), at)
        for start in range(0, n, 1000):
            events = [dict(seq=i+1, clientEventId=None, op=put(f'i{i:06}', f'Fix the login flow number {i}', f'team{i%100}')) for i in range(start, start+1000)]
            e.apply_server_batch(dump(dict(events=events, headSeq=start+1000)))
            if start == n//2:
                e.flush_l0()
        e.flush_l0()
        e.compact_all(0)
        e.let_go()
        e = lib.open(schema(), at)
        for i in range(5000):
            self.assertIsNotNone(e.get('Issue', rid(f'i{i*7919%n:06}')))
        self.assertGreater(len(e.scan_model('Issue')), 1_000_000)
        self.assertEqual(titles(e), {f'i{i:06}': f'Fix the login flow number {i}' for i in range(n)})


if __name__ == '__main__':
    unittest.main()
