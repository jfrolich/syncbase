//! Yjs v1 updates as bytes: whether an update may be stored, the merge of many
//! into one, and what of an update `yrs` can take now. `yrs` does the rest.
//! Nothing here allocates by a count that the input claims, or recurses.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum YjsError {
    Truncated,
    Invalid,
    /// Yjs makes ids of 32 bits, and `yrs` up to 0.25 cut longer ones off.
    ClientId,
}

impl fmt::Display for YjsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            YjsError::Truncated => "while reading, an unexpected end of buffer was reached",
            YjsError::Invalid => "while reading, an unexpected value was found",
            YjsError::ClientId => "a client id has more than 32 bits",
        })
    }
}

impl std::error::Error for YjsError {}

type Result<T> = std::result::Result<T, YjsError>;

const GC: u8 = 0;
const DELETED: u8 = 1;
const JSON: u8 = 2;
const BINARY: u8 = 3;
const STRING: u8 = 4;
const EMBED: u8 = 5;
const FORMAT: u8 = 6;
const TYPE: u8 = 7;
const ANY: u8 = 8;
const DOC: u8 = 9;
const SKIP: u8 = 10;
const MOVE: u8 = 11;

const XML_ELEMENT: u8 = 3;
const XML_HOOK: u8 = 5;

/// `yrs` does not read the name of a `Y.XmlHook`, so it gets an element whose
/// tag starts with this (y-crdt issue 697).
pub const HOOK_TAG: &str = "\0hook:";
/// `yrs` frees a deleted subdocument and then uses it, so it gets the content
/// as a binary value that starts with this (y-crdt issue 806).
pub const DOC_MARK: &[u8] = b"\0doc:";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Id {
    pub client: u32,
    pub clock: u32,
}

#[derive(Clone, Copy)]
struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let rest = &self.data[self.pos..];
        let out = rest.get(..n).ok_or(YjsError::Truncated)?;
        self.pos += n;
        Ok(out)
    }

    #[inline]
    fn byte(&mut self) -> Result<u8> {
        let b = *self.data.get(self.pos).ok_or(YjsError::Truncated)?;
        self.pos += 1;
        Ok(b)
    }

    #[inline]
    fn num(&mut self) -> Result<u32> {
        let mut x = 0u32;
        for i in 0..5 {
            let b = self.byte()?;
            if i == 4 && b > 15 {
                return Err(YjsError::Invalid);
            }
            x |= u32::from(b & 127) << (7 * i);
            if b < 128 {
                return Ok(x);
            }
        }
        Err(YjsError::Invalid)
    }

    #[inline]
    fn client(&mut self) -> Result<u32> {
        let mut x = 0u64;
        for i in 0..10 {
            let b = self.byte()?;
            if i < 5 {
                x |= u64::from(b & 127) << (7 * i);
            } else if b & 127 != 0 {
                x = u64::MAX;
            }
            if b < 128 {
                return u32::try_from(x).map_err(|_| YjsError::ClientId);
            }
        }
        Err(YjsError::Invalid)
    }

    fn id(&mut self) -> Result<Id> {
        Ok(Id { client: self.client()?, clock: self.num()? })
    }

    fn buf(&mut self) -> Result<&'a [u8]> {
        let n = self.num()?;
        self.take(n as usize)
    }

    fn string(&mut self) -> Result<&'a str> {
        std::str::from_utf8(self.buf()?).map_err(|_| YjsError::Invalid)
    }

    /// Skip a lib0 `any` value, and return how deep it is nested.
    fn any(&mut self) -> Result<usize> {
        let mut open: Vec<(u32, bool)> = Vec::new();
        let mut depth = 0;
        loop {
            match self.byte()? {
                120 | 121 | 126 | 127 => {}
                125 => {
                    for i in 0.. {
                        let b = self.byte()?;
                        if i == 9 && b > 1 {
                            return Err(YjsError::Invalid);
                        }
                        if b < 128 {
                            break;
                        }
                    }
                }
                124 => {
                    self.take(4)?;
                }
                122 | 123 => {
                    self.take(8)?;
                }
                119 => {
                    self.string()?;
                }
                116 => {
                    self.buf()?;
                }
                kind @ (117 | 118) => {
                    open.push((self.count(1)?, kind == 118));
                    depth = depth.max(open.len());
                }
                _ => return Err(YjsError::Invalid),
            }
            while open.last().is_some_and(|&(left, _)| left == 0) {
                open.pop();
            }
            let Some((left, keys)) = open.last_mut() else {
                return Ok(depth);
            };
            *left -= 1;
            if *keys {
                self.string()?;
            }
        }
    }

    fn json(&mut self) -> Result<()> {
        serde_json::from_str::<serde::de::IgnoredAny>(self.string()?).map_err(|_| YjsError::Invalid)?;
        Ok(())
    }

    /// A count of things that take `size` bytes or more each.
    fn count(&mut self, size: usize) -> Result<u32> {
        let n = self.num()?;
        if n as usize > (self.data.len() - self.pos) / size {
            return Err(YjsError::Invalid);
        }
        Ok(n)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Parent<'a> {
    /// That of a neighbour.
    Unnamed,
    Root(&'a str),
    Type(Id),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Block<'a> {
    pub id: Id,
    len: u32,
    kind: u8,
    origin: Option<Id>,
    right: Option<Id>,
    parent: Parent<'a>,
    /// Set also where the key is not written, because a neighbour has it.
    keyed: bool,
    key: Option<&'a str>,
    /// As in the update, with the length where there is one.
    content: &'a [u8],
    /// Of the content, how many units a peer has already.
    from: u32,
}

impl<'a> Block<'a> {
    pub fn end(&self) -> u32 {
        self.id.clock + self.len
    }

    /// The ids this block needs in the document before it.
    fn needs(&self) -> impl Iterator<Item = Id> {
        let parent = match self.parent {
            Parent::Type(id) => Some(id),
            _ => None,
        };
        self.origin.into_iter().chain(self.right).chain(parent)
    }

    fn is_type(&self) -> bool {
        self.kind == TYPE
    }

    /// Whether `yrs` must get this block, or give it back, in another form.
    fn special(&self) -> bool {
        self.kind == JSON || self.kind == DOC || (self.kind == TYPE && self.content[0] == XML_HOOK)
    }

    /// Whether text has characters of two UTF-16 units.
    fn wide(&self) -> bool {
        self.kind == STRING && self.content.iter().any(|&b| b >= 0xf0)
    }

    /// The block from `clock` on, which is inside it.
    fn after(&self, clock: u32) -> Block<'a> {
        let n = clock - self.id.clock;
        let mut b = *self;
        b.from += n;
        b.len -= n;
        b.id.clock = clock;
        if b.kind != GC {
            b.origin = Some(Id { client: b.id.client, clock: clock - 1 });
            b.parent = Parent::Unnamed;
            b.key = None;
        }
        b
    }

    /// The same clocks without a place, as Yjs keeps what has none.
    fn collected(&self) -> Block<'a> {
        Block { kind: GC, origin: None, right: None, parent: Parent::Unnamed, keyed: false, key: None, ..*self }
    }

    fn read(r: &mut Reader<'a>, id: Id, depth: &mut usize) -> Result<Block<'a>> {
        let info = r.byte()?;
        let kind = info & 31;
        let mut b = Block { id, len: 1, kind, origin: None, right: None, parent: Parent::Unnamed, keyed: info & 32 != 0, key: None, content: &[], from: 0 };
        if info == GC || info == SKIP {
            b.len = r.num()?;
        } else {
            if info & 128 != 0 {
                b.origin = Some(r.id()?);
            }
            if info & 64 != 0 {
                b.right = Some(r.id()?);
            }
            if info & 192 == 0 {
                b.parent = match r.num()? {
                    0 => Parent::Type(r.id()?),
                    1 => Parent::Root(r.string()?),
                    _ => return Err(YjsError::Invalid),
                };
                if b.keyed {
                    b.key = Some(r.string()?);
                }
            }
            // What a block needs always has a lower clock, or another client.
            if b.needs().any(|n| n.clock == u32::MAX || (n.client == id.client && n.clock >= id.clock)) {
                return Err(YjsError::Invalid);
            }
            let start = r.pos;
            match kind {
                DELETED => b.len = r.num()?,
                JSON => {
                    b.len = r.count(1)?;
                    for _ in 0..b.len {
                        r.string()?;
                    }
                }
                BINARY => {
                    r.buf()?;
                }
                STRING => b.len = utf16(r.string()?.as_bytes()),
                EMBED => r.json()?,
                FORMAT => {
                    r.string()?;
                    r.json()?;
                }
                TYPE => match r.byte()? {
                    0 | 1 | 2 | 4 | 6 | 9 | 15 => {}
                    XML_ELEMENT | XML_HOOK => {
                        r.string()?;
                    }
                    _ => return Err(YjsError::Invalid),
                },
                ANY => {
                    b.len = r.count(1)?;
                    for _ in 0..b.len {
                        *depth = r.any()?.max(*depth);
                    }
                }
                DOC => {
                    r.string()?;
                    r.any()?;
                }
                // Only `yrs` makes these. They pass as they are.
                MOVE => {
                    let flags = r.num()?;
                    r.id()?;
                    if flags & 1 == 0 {
                        r.id()?;
                    }
                }
                _ => return Err(YjsError::Invalid),
            }
            b.content = &r.data[start..r.pos];
        }
        // The last clock is never used, so that an end fits as well.
        if b.len > u32::MAX - id.clock {
            return Err(YjsError::Invalid);
        }
        Ok(b)
    }

    fn write(&self, out: &mut Vec<u8>, form: Form) {
        let bit = |on: bool, bit: u8| if on { bit } else { 0 };
        let kind = if form == Form::Yrs && self.kind == DOC { BINARY } else { self.kind };
        let kind = if form == Form::Yjs && self.is_mark() { DOC } else { kind };
        out.push(kind | bit(self.origin.is_some(), 128) | bit(self.right.is_some(), 64) | bit(self.keyed, 32));
        for id in self.origin.iter().chain(&self.right) {
            put_id(out, *id);
        }
        match self.parent {
            Parent::Unnamed => {}
            Parent::Root(name) => {
                put(out, 1);
                put_buf(out, name.as_bytes());
            }
            Parent::Type(id) => {
                put(out, 0);
                put_id(out, id);
            }
        }
        if let Some(key) = self.key {
            put_buf(out, key.as_bytes());
        }
        let mut r = Reader { data: self.content, pos: 0 };
        match self.kind {
            GC | DELETED | SKIP => put(out, self.len),
            JSON | ANY => {
                // `yrs` reads one more string than the count says (y-crdt issue 806).
                put(out, self.len - u32::from(self.kind == JSON && form == Form::Yrs));
                let _ = r.num();
                for _ in 0..self.from {
                    let _ = if self.kind == ANY { r.any().map(|_| ()) } else { r.string().map(|_| ()) };
                }
                out.extend_from_slice(&self.content[r.pos..]);
            }
            STRING if self.from > 0 => {
                let text = r.string().unwrap_or_default();
                let (at, torn) = byte_at(text, self.from);
                // Yjs replaces both halves of a character that is cut in two.
                let mark = if torn { "\u{fffd}" } else { "" };
                put(out, (mark.len() + text.len() - at) as u32);
                out.extend_from_slice(mark.as_bytes());
                out.extend_from_slice(&text.as_bytes()[at..]);
            }
            DOC if form == Form::Yrs => {
                put(out, (DOC_MARK.len() + self.content.len()) as u32);
                out.extend_from_slice(DOC_MARK);
                out.extend_from_slice(self.content);
            }
            BINARY if kind == DOC => out.extend_from_slice(&r.buf().unwrap_or_default()[DOC_MARK.len()..]),
            TYPE if form == Form::Yrs && self.content[0] == XML_HOOK => {
                r.pos = 1;
                let name = r.buf().unwrap_or_default();
                out.push(XML_ELEMENT);
                put(out, (HOOK_TAG.len() + name.len()) as u32);
                out.extend_from_slice(HOOK_TAG.as_bytes());
                out.extend_from_slice(name);
            }
            TYPE if form == Form::Yjs && self.content[0] == XML_ELEMENT => {
                r.pos = 1;
                match r.string().unwrap_or_default().strip_prefix(HOOK_TAG) {
                    Some(name) => {
                        out.push(XML_HOOK);
                        put_buf(out, name.as_bytes());
                    }
                    None => out.extend_from_slice(self.content),
                }
            }
            _ => out.extend_from_slice(self.content),
        }
    }

    /// Whether this is a subdocument in the form for `yrs`.
    fn is_mark(&self) -> bool {
        let data = Reader { data: self.content, pos: 0 }.buf().unwrap_or_default();
        // Only what can be read back, as a peer can write such bytes itself.
        let is_doc = |data| {
            let mut r = Reader { data, pos: 0 };
            r.string().is_ok() && r.any().is_ok() && r.pos == data.len()
        };
        self.kind == BINARY && data.strip_prefix(DOC_MARK).is_some_and(is_doc)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Form {
    /// Blocks as they were read.
    Same,
    /// What `yrs` reads wrong in the form it can read.
    Yrs,
    /// That undone.
    Yjs,
}

fn put(out: &mut Vec<u8>, mut n: u32) {
    while n >= 128 {
        out.push(n as u8 | 128);
        n >>= 7;
    }
    out.push(n as u8);
}

fn put_id(out: &mut Vec<u8>, id: Id) {
    put(out, id.client);
    put(out, id.clock);
}

fn put_buf(out: &mut Vec<u8>, data: &[u8]) {
    put(out, data.len() as u32);
    out.extend_from_slice(data);
}

/// UTF-16 units of UTF-8 text.
fn utf16(s: &[u8]) -> u32 {
    // In chunks, so that the sums fit in bytes and the compiler can use SIMD.
    s.chunks(64)
        .map(|c| {
            let mut n = 0u8;
            for &b in c {
                n += u8::from(b & 0xc0 != 0x80) + u8::from(b >= 0xf0);
            }
            u32::from(n)
        })
        .sum()
}

/// The byte where UTF-16 unit `at` starts, or the end of the character that
/// it cuts in two and `true`.
pub fn byte_at(text: &str, at: u32) -> (usize, bool) {
    let bytes = text.as_bytes();
    let (mut pos, mut n) = (0, 0);
    for c in bytes.chunks(64) {
        let units = utf16(c);
        if n + units >= at {
            break;
        }
        n += units;
        pos += c.len();
    }
    // A chunk can end inside a character, whose units count where it starts.
    while pos < bytes.len() && !text.is_char_boundary(pos) {
        pos += 1;
    }
    for ch in text[pos..].chars() {
        if n >= at {
            break;
        }
        n += ch.len_utf16() as u32;
        pos += ch.len_utf8();
    }
    (pos, n > at)
}

/// The blocks of one client in an update, in the order of their clocks.
pub struct Section<'a> {
    pub client: u32,
    pub blocks: Vec<Block<'a>>,
}

pub struct YjsUpdate<'a> {
    pub sections: Vec<Section<'a>>,
    /// The bytes of the delete set.
    deletes: &'a [u8],
    /// Whether `yrs` must get a block, or gives it back, in another form.
    pub special: bool,
    /// Whether it has gaps, empty blocks, or two lists of deletions of one client.
    holes: bool,
    /// Whether a text has characters of two UTF-16 units.
    pub wide: bool,
    /// Whether it has values, which belong in arrays and maps but can be in a text.
    pub values: bool,
    /// How deep a value is nested. `yrs` reads values recursively.
    pub depth: usize,
}

impl<'a> YjsUpdate<'a> {
    pub fn read(data: &'a [u8]) -> Result<Self> {
        let mut r = Reader { data, pos: 0 };
        let clients = r.count(3)?;
        let mut u = YjsUpdate { sections: Vec::with_capacity(clients as usize), deletes: &[0], special: false, holes: false, wide: false, values: false, depth: 0 };
        for _ in 0..clients {
            let count = r.num()?;
            let mut id = r.id()?;
            if count as usize > (data.len() - r.pos) / 2 {
                return Err(YjsError::Invalid);
            }
            let mut blocks = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let b = Block::read(&mut r, id, &mut u.depth)?;
                id.clock = b.end();
                // `yrs` up to 0.27 wrote empty blocks when it cut a character.
                if b.kind != SKIP && b.len != 0 {
                    u.special |= b.special();
                    u.wide |= b.wide();
                    u.values |= matches!(b.kind, JSON | BINARY | ANY | DOC);
                    blocks.push(b);
                } else {
                    u.holes = true;
                }
            }
            u.sections.push(Section { client: id.client, blocks });
        }
        let start = r.pos;
        let mut clients = Vec::new();
        for _ in 0..r.count(2)? {
            clients.push(r.client()?);
            for _ in 0..r.count(2)? {
                let clock = r.num()?;
                clock.checked_add(r.num()?).ok_or(YjsError::Invalid)?;
            }
        }
        u.deletes = &data[start..r.pos];
        u.holes |= repeats(clients);
        Ok(u)
    }

    /// The same update in another form.
    pub fn write(&self, form: Form) -> Vec<u8> {
        let blocks = self.sections.iter().flat_map(|s| s.blocks.iter().copied()).collect();
        write_blocks(blocks, ranges(self.deletes).collect(), form)
    }

    /// Whether two sections have the blocks of one client, or one is empty.
    /// Yjs never writes such an update, and `yrs` frees blocks that are in use
    /// when it reads one (y-crdt issue 806).
    fn irregular(&self) -> bool {
        self.sections.iter().any(|s| s.blocks.is_empty()) || repeats(self.sections.iter().map(|s| s.client).collect())
    }
}

fn repeats(mut clients: Vec<u32>) -> bool {
    clients.sort_unstable();
    clients.windows(2).any(|w| w[0] == w[1])
}

/// Deleted clocks of one client, up to `end`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Range {
    client: u32,
    clock: u32,
    end: u32,
}

/// The ranges of a delete set that was read before, without empty ones.
fn ranges(data: &[u8]) -> impl Iterator<Item = Range> + '_ {
    let mut r = Reader { data, pos: 0 };
    let mut clients = r.num().unwrap_or(0);
    let (mut client, mut left) = (0, 0);
    std::iter::from_fn(move || loop {
        while left == 0 {
            clients = clients.checked_sub(1)?;
            client = r.client().ok()?;
            left = r.num().ok()?;
        }
        left -= 1;
        let clock = r.num().ok()?;
        let len = r.num().ok()?;
        if len > 0 {
            return Some(Range { client, clock, end: clock + len });
        }
    })
}

/// An update with these blocks. Of blocks with the same clocks, the first counts.
fn write_blocks(mut blocks: Vec<Block<'_>>, mut deletes: Vec<Range>, form: Form) -> Vec<u8> {
    blocks.sort_by(|a, b| b.id.client.cmp(&a.id.client).then(a.id.clock.cmp(&b.id.clock)));
    let mut out = Vec::with_capacity(blocks.len() * 16 + deletes.len() * 8 + 2);
    let sections = blocks.chunk_by(|a, b| a.id.client == b.id.client);
    put(&mut out, sections.clone().count() as u32);
    let mut list = Vec::new();
    for section in sections {
        let start = section[0].id;
        let mut clock = start.clock;
        list.clear();
        for b in section {
            if b.end() <= clock {
                continue;
            }
            if b.id.clock > clock {
                list.push(Block { len: b.id.clock - clock, kind: SKIP, id: Id { clock, ..start }, ..b.collected() });
            }
            list.push(if b.id.clock < clock { b.after(clock) } else { *b });
            clock = b.end();
        }
        put(&mut out, list.len() as u32);
        put_id(&mut out, start);
        for b in &list {
            b.write(&mut out, form);
        }
    }
    deletes.sort_unstable();
    deletes.dedup_by(|b, a| {
        let joins = a.client == b.client && b.clock <= a.end;
        if joins {
            a.end = a.end.max(b.end);
        }
        joins
    });
    let sections = deletes.chunk_by(|a, b| a.client == b.client);
    put(&mut out, sections.clone().count() as u32);
    for section in sections {
        put(&mut out, section[0].client);
        put(&mut out, section.len() as u32);
        for r in section {
            put(&mut out, r.clock);
            put(&mut out, r.end - r.clock);
        }
    }
    out
}

/// One update with all that these have. Blocks that miss others stay in it, so
/// that nothing is lost whatever the order.
pub fn merge_updates<T: AsRef<[u8]>>(updates: &[T]) -> Result<Vec<u8>> {
    let (mut blocks, mut deletes) = (Vec::new(), Vec::new());
    for data in updates {
        let u = YjsUpdate::read(data.as_ref())?;
        blocks.extend(u.sections.into_iter().flat_map(|s| s.blocks));
        deletes.extend(ranges(u.deletes));
    }
    Ok(write_blocks(blocks, deletes, Form::Same))
}

/// The state of a document, with what waits for other updates.
pub fn add_waiting(state: &[u8], waiting: &[u8], clock: impl Fn(u32) -> u32) -> Result<Vec<u8>> {
    let (state, waiting) = (YjsUpdate::read(state)?, YjsUpdate::read(waiting)?);
    let deletes = ranges(state.deletes).chain(ranges(waiting.deletes)).collect();
    let mut blocks: Vec<Block<'_>> = state.sections.into_iter().flat_map(|s| s.blocks).collect();
    for b in waiting.sections.into_iter().flat_map(|s| s.blocks) {
        // What has a place in the document stays, if damaged input uses a clock twice.
        let known = clock(b.id.client);
        if b.end() > known {
            blocks.push(if b.id.clock < known { b.after(known) } else { b });
        }
    }
    Ok(write_blocks(blocks, deletes, Form::Yjs))
}

/// What a document can do with an update.
#[derive(Debug, PartialEq, Eq)]
pub struct Plan {
    /// What `yrs` gets, or `None` if it can take the update as it is.
    pub now: Option<Vec<u8>>,
    /// What must wait for other updates, or empty.
    pub later: Vec<u8>,
}

/// The blocks of one client. Those before `at` can go in. Of these, the first
/// `new` are the ones that are not in the document yet.
struct Group<'a> {
    client: u32,
    blocks: Vec<Block<'a>>,
    at: usize,
    new: usize,
    clock: u32,
    /// Groups that go on once `clock` is over this one.
    waiters: BinaryHeap<Reverse<(u32, usize)>>,
}

/// Split an update, and what waited before, into what has all it needs in a
/// document with these clocks, and the rest. `yrs` would keep the rest itself,
/// but loses content when it comes back to it (y-crdt issues 747, 759, 798).
///
/// `is_type` is asked for blocks in the document. As in Yjs, what is in
/// something that is no type is collected; `yrs` refuses such an update.
pub fn plan(update: &YjsUpdate<'_>, waiting: &YjsUpdate<'_>, clock: impl Fn(u32) -> u32, is_type: impl Fn(Id) -> bool) -> Plan {
    let mut same = !update.special && waiting.sections.is_empty() && waiting.deletes == [0];
    let group = |client, blocks| Group { client, blocks, at: 0, new: 0, clock: clock(client), waiters: BinaryHeap::new() };
    let mut groups: Vec<Group<'_>> = if same && !update.holes && !update.irregular() {
        update.sections.iter().map(|s| group(s.client, s.blocks.clone())).collect()
    } else {
        same = false;
        // As in Yjs, new blocks come before those that waited.
        let mut blocks: Vec<Block<'_>> = update.sections.iter().chain(&waiting.sections).flat_map(|s| s.blocks.iter().copied()).collect();
        blocks.sort_by_key(|b| (b.id.client, b.id.clock));
        blocks.chunk_by(|a, b| a.id.client == b.id.client).map(|s| group(s[0].id.client, s.to_vec())).collect()
    };
    groups.sort_by_key(|g| Reverse(g.client));
    let mut todo: Vec<usize> = (0..groups.len()).collect();
    while let Some(i) = todo.pop() {
        loop {
            let known = groups[i].clock;
            let at = groups[i].at;
            // Damaged input can use a clock twice: take the first block that has
            // all it needs, so that a block that never will stops no other.
            let next = groups[i].blocks[at..].iter().take_while(|b| b.id.clock <= known).take(16);
            let missing = |b: &Block<'_>| {
                b.needs().filter(|n| b.end() > known && b.id.clock == known && n.client != b.id.client).find(|need| {
                    let found = groups.binary_search_by_key(&Reverse(need.client), |g| Reverse(g.client));
                    found.map_or_else(|_| clock(need.client), |j| groups[j].clock) <= need.clock
                })
            };
            let mut waits = Vec::new();
            let found = next.map(missing).position(|need| {
                waits.extend(need);
                need.is_none()
            });
            let Some(k) = found else {
                for need in waits {
                    if let Ok(j) = groups.binary_search_by_key(&Reverse(need.client), |g| Reverse(g.client)) {
                        groups[j].waiters.push(Reverse((need.clock, i)));
                    }
                }
                break;
            };
            if k > 0 {
                groups[i].blocks[at..=at + k].rotate_right(1);
                same = false;
            }
            let mut b = groups[i].blocks[at];
            if b.end() <= known {
                groups[i].at += 1;
                same = false;
                continue;
            }
            if b.id.clock < known {
                // It follows its own first part, which is in the document.
                b = b.after(known);
                same = false;
            } else if let Parent::Type(id) = b.parent {
                let new = groups.binary_search_by_key(&Reverse(id.client), |g| Reverse(g.client)).ok().and_then(|j| {
                    let blocks = &groups[j].blocks[..groups[j].new];
                    let k = blocks.partition_point(|b| b.id.clock <= id.clock);
                    blocks[..k].last().filter(|b| id.clock < b.end())
                });
                if !new.map_or_else(|| is_type(id), Block::is_type) {
                    b = b.collected();
                    same = false;
                }
            }
            let g = &mut groups[i];
            g.blocks[g.new] = b;
            g.new += 1;
            g.at += 1;
            g.clock = b.end();
            while g.waiters.peek().is_some_and(|w| w.0 .0 < g.clock) {
                todo.extend(g.waiters.pop().map(|w| w.0 .1));
            }
        }
    }
    let (mut now, mut later) = (Vec::new(), Vec::new());
    for r in ranges(waiting.deletes).chain(ranges(update.deletes)) {
        let known = groups.binary_search_by_key(&Reverse(r.client), |g| Reverse(g.client)).map_or_else(|_| clock(r.client), |j| groups[j].clock);
        if r.clock < known {
            now.push(Range { end: r.end.min(known), ..r });
        }
        if r.end > known {
            later.push(Range { clock: r.clock.max(known), ..r });
        }
    }
    let waits = later.len() + groups.iter().map(|g| g.blocks.len() - g.at).sum::<usize>();
    if same && waits == 0 {
        return Plan { now: None, later: Vec::new() };
    }
    let part = |f: fn(&Group<'_>) -> std::ops::Range<usize>| groups.iter().flat_map(|g| g.blocks[f(g)].iter().copied()).collect();
    Plan {
        now: Some(write_blocks(part(|g| 0..g.new), now, Form::Yrs)),
        later: if waits == 0 { Vec::new() } else { write_blocks(part(|g| g.at..g.blocks.len()), later, Form::Same) },
    }
}

/// The clocks in a state vector. Bytes after it are ignored, as in Yjs.
pub fn read_state_vector(data: &[u8]) -> Result<Vec<Id>> {
    let mut r = Reader { data, pos: 0 };
    (0..r.count(2)?).map(|_| r.id()).collect()
}

/// Whether an update has a client id over 32 bits. Bytes that are no update
/// have none.
pub fn has_large_client_id(update: &[u8]) -> bool {
    matches!(YjsUpdate::read(update), Err(YjsError::ClientId))
}
