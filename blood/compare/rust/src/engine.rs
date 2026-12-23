use crate::{slice, write, BinReader, BinWriter};
use syncbase_core::{
    live::{decode_update, encode_update},
    Result, StepBudget,
};

fn run(op: u32, data: &[u8]) -> Result<Vec<u8>> {
    if op == 1 {
        let (header, rows) = decode_update(data)?;
        return encode_update(&header, rows.iter().map(|(k, v)| (k, v)));
    }
    let mut r = BinReader::new(data);
    let mut w = BinWriter::new();
    let n = r.read_u8()?;
    let calls = std::cell::Cell::new(0u8);
    let expired = || {
        calls.set(calls.get() + 1);
        calls.get() >= n
    };
    let mut b = if r.read_bool()? {
        StepBudget::timed(&expired)
    } else {
        StepBudget::units(n.into())
    };
    for _ in 0..r.read_u8()? {
        w.write_bool(match r.read_u8()? {
            0 => b.check(),
            1 => b.alone(),
            2 => b.exhausted(),
            x => b.spend((x - 3).into()),
        });
    }
    w.write_u8(calls.get());
    Ok(w.into_bytes())
}

#[no_mangle]
pub unsafe extern "C" fn sb_engine(
    op: u32,
    p: *const u8,
    n: usize,
    out: *mut u8,
    cap: usize,
) -> i64 {
    match run(op, slice(p, n)) {
        Ok(bytes) => write(&bytes, out, cap),
        Err(_) => -1,
    }
}
