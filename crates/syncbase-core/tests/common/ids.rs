//! Row IDs for tests: a UUID made from a short name, in the order of the names.

/// The row ID that stands for `name`.
pub fn rid(name: &str) -> String {
    let mut hex: String = name.bytes().map(|b| format!("{b:02x}")).collect();
    assert!(hex.len() <= 32, "{name}");
    hex.extend(std::iter::repeat_n('0', 32 - hex.len()));
    format!("{}-{}-{}-{}-{}", &hex[..8], &hex[8..12], &hex[12..16], &hex[16..20], &hex[20..])
}

/// The name a `rid` was made from.
#[allow(dead_code)]
pub fn name_of(id: &str) -> String {
    let hex = id.replace('-', "");
    let bytes = (0..16).map(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap());
    String::from_utf8(bytes.filter(|b| *b != 0).collect()).unwrap()
}
