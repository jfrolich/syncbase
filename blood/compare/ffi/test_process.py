"""What a whole process sees, so apart from the other tests: its memory, and all of Blood's places.
python compare/ffi/test_process.py, with the library in SYNCBASE_FFI_LIB."""
import os
from pathlib import Path
import struct
import sys
import unittest

from library import FfiError, Panic, Slice, current, dump, result, shown
from test_stress import put, run, schema, with_handler

lib = current()


class Echoes:
    def apply(self, name, model, id, current, payload):
        return dump(dict(error=payload))


def resident():
    """The memory of this process in MB."""
    return int(Path('/proc/self/statm').read_text().split()[1])*os.sysconf('SC_PAGE_SIZE') >> 20


@unittest.skipUnless(sys.platform == 'linux', 'reads /proc')
class Process(unittest.TestCase):
    def test_a_forked_process_has_client_ids_of_its_own(self):
        """A child process has a copy of all that its parent's threads kept for later."""
        def ids():
            return b''.join(struct.pack('<Q', lib.document().client_id()) for _ in range(100))
        every = ids()
        for _ in range(3):
            source, to = os.pipe()
            child = os.fork()
            if child == 0:
                code = 1
                try:
                    os.close(source)
                    with open(to, 'wb') as f:
                        f.write(ids())
                    code = 0
                finally:
                    os._exit(code)
            os.close(to)
            with open(source, 'rb') as f:
                every += f.read()
            self.assertEqual(os.waitpid(child, 0), (child, 0))
            every += ids()
        self.assertEqual(len(every), 700*8)
        self.assertEqual(len(set(struct.iter_unpack('<Q', every))), 700, 'a client id came twice')

    def test_buffers_are_freed(self):
        """Each way through the interface with a megabyte, whose buffer is freed once by whoever got it."""
        big = 'x'*(1 << 20)
        many = f'["{big}"]'
        e, d = with_handler(Echoes()), lib.document()
        d.set_text('t', big)
        whole = lib.open(schema())
        whole.replace('[]', 1, f'{{"{big}":1}}', [big])
        mine = Slice('Issue', 'id', big)

        def fails(f, *args):
            # No `assertRaises`, which would keep what was raised.
            try:
                f(*args)
            except FfiError:
                return True
            return False
        steps = {
            'an argument and an error': lambda: fails(e.query_json, many),
            # It has a way of its own through the C part.
            'the arguments of `get`': lambda: e.get('Issue', big) is None,
            'an answer': lambda: len(d.get_text('t')) == len(big),
            'a state vector': lambda: len(d.encode_diff(bytes(1 << 20))) > len(big),
            'a bad state vector': lambda: fails(d.encode_diff, b'\xff'*(1 << 20)),
            'a list and bytes': lambda: result(lib.merge_yrs_updates, [b'\xff'*(1 << 20)]),
            'an optional argument': lambda: fails(e.query_json, '{}', many),
            "a function's answer": lambda: len(lib.eval_sync_groups(many, '{}')) == len(many),
            'groups that are held': lambda: whole.confirm_groups([big]).endswith('false}'),
            'groups of no replica': lambda: e.confirm_groups([big]).endswith('true}'),
            'positions': lambda: len(whole.partition_seqs()) == len(big)+6,
            'a record': lambda: whole.hydrate_slice(mine, '[]', whole.read_token()) == '[]',
            'a list of records': lambda: fails(whole.replace, many, 1, '{}', [], [mine]),
            'a handler': lambda: len(shown(e.apply_local, 'a:1', run(big))) > len(big),
        }
        for what, step in steps.items():
            with self.subTest(what):
                for _ in range(5):
                    self.assertTrue(step())
                before = resident()
                for _ in range(300):
                    self.assertTrue(step())
                self.assertLess(resident()-before, 150, 'MB more after 300 calls')

    def test_more_objects_than_blood_has_places(self):
        """Blood keeps every object in a table of 65,536 places. What does not fit is refused, and room
        comes back."""
        docs = []
        with self.assertRaises(Panic):
            for _ in range(70_000):
                d = lib.document()
                # A document takes its place with its first call.
                d.insert_text('t', 0, 'y')
                docs.append(d)
        self.assertGreater(len(docs), 60_000)
        del docs[-10:], d
        e = lib.open(schema())
        e.apply_local('a:1', dump(put('x', 'x', 'x')))
        for d in docs:
            d.insert_text('t', 0, 'x')


if __name__ == '__main__':
    unittest.main()
