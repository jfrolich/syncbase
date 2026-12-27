"""Row ids are UUIDs. The comparisons name their rows, as the tests of crates/syncbase-server do:
the id of a row is its name in hex, so ids sort as names do."""
import re

ID = re.compile(r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}')


def rid(name):
    h = name.encode().hex().ljust(32, '0')
    assert len(h) == 32, name
    return '-'.join([h[:8], h[8:12], h[12:16], h[16:20], h[20:]])


def name_of(key):
    return bytes.fromhex(key.replace('-', '')).rstrip(b'\0').decode()


def with_rids(v):
    """What a client sends, with the ids of the rows that its ops name."""
    if isinstance(v, list):
        return [with_rids(x) for x in v]
    if not isinstance(v, dict):
        return v
    return {k: rid(x) if k == 'id' and 'op' in v and isinstance(x, str) else with_rids(x) for k, x in v.items()}


def with_names(v):
    """What a server answers, with the names of its rows. A cursor stays as it is, to be sent back."""
    if isinstance(v, list):
        return [with_names(x) for x in v]
    if isinstance(v, dict):
        return {k: x if k == 'nextCursor' else with_names(x) for k, x in v.items()}
    return name_of(v) if isinstance(v, str) and ID.fullmatch(v) else v


def same_data(*directories):
    """Servers whose bytes are compared must have the same data ID, which is random."""
    for d in directories:
        (d/'ws-default').mkdir(parents=True, exist_ok=True)
        (d/'ws-default'/'data-id').write_text('0123456789abcdef'*2)


def covered(groups, asked=None):
    """The groups that an answer covers: those of the groups asked for that the caller has."""
    return list(groups) if asked is None else [g for g in asked if g in groups]


def path(route):
    """A route that asks for a row by its name."""
    return re.sub(r'(index=_?id&value=)([^&]+)', lambda m: m[1]+rid(m[2]), route)
