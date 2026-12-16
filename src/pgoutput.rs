//! Strict pgoutput v1 subset for the full-identity orders publication.
use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Value};
use std::collections::HashMap;

struct Reader<'a>(&'a [u8]);
impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (a, b) = self.0.split_at_checked(n).context("truncated pgoutput")?;
        self.0 = b;
        Ok(a)
    }
    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn int<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into()?)
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.int()?))
    }
    fn count(&mut self) -> Result<usize> {
        Ok(u16::from_be_bytes(self.int()?) as usize)
    }
    fn string(&mut self) -> Result<String> {
        let len = self
            .0
            .iter()
            .position(|&b| b == 0)
            .context("missing terminator")?;
        let s = std::str::from_utf8(self.take(len)?)?.to_owned();
        self.byte()?;
        Ok(s)
    }
    fn tuple(&mut self, cols: &[String], old: Option<&Value>) -> Result<Value> {
        ensure!(self.count()? == cols.len(), "column count mismatch");
        let mut v = json!({});
        for c in cols {
            v[c] = match self.byte()? {
                b'n' => Value::Null,
                b't' => {
                    let len = self.u32()?;
                    Value::String(std::str::from_utf8(self.take(len as usize)?)?.to_owned())
                }
                b'u' => old
                    .and_then(|r| r.get(c))
                    .context("missing unchanged TOAST value")?
                    .clone(),
                tag => bail!("unsupported tuple tag {tag}"),
            };
        }
        Ok(v)
    }
}
#[derive(Default)]
pub struct Decoder {
    relations: HashMap<u32, Vec<String>>,
    active: Option<(u32, Vec<Value>)>,
}
pub struct Commit {
    pub xid: u32,
    pub events: Vec<Value>,
    pub lsn: u64,
    pub end: u64,
}
impl Decoder {
    pub fn decode(&mut self, data: &[u8]) -> Result<Option<Commit>> {
        let mut r = Reader(data);
        let mut commit = None;
        match r.byte()? {
            b'B' => {
                ensure!(self.active.is_none(), "nested BEGIN");
                r.take(16)?;
                self.active = Some((r.u32()?, vec![]));
            }
            b'R' => {
                let id = r.u32()?;
                ensure!(
                    r.string()? == "public" && r.string()? == "orders" && r.byte()? == b'f',
                    "expected public.orders with FULL identity"
                );
                let mut names = vec![];
                for _ in 0..r.count()? {
                    r.byte()?;
                    names.push(r.string()?);
                    r.take(8)?;
                }
                self.relations.insert(id, names);
            }
            op @ (b'I' | b'U' | b'D') => {
                let cols = self.relations.get(&r.u32()?).context("unknown relation")?;
                let before = if op != b'I' {
                    ensure!(r.byte()? == b'O', "expected old tuple");
                    r.tuple(cols, None)?
                } else {
                    Value::Null
                };
                let after = if op != b'D' {
                    ensure!(r.byte()? == b'N', "expected new tuple");
                    r.tuple(cols, Some(&before))?
                } else {
                    Value::Null
                };
                let name = match op {
                    b'I' => "INSERT",
                    b'U' => "UPDATE",
                    _ => "DELETE",
                };
                self.active
                    .as_mut()
                    .context("row outside transaction")?
                    .1
                    .push(json!({"op":name,"table":"public.orders","before":before,"after":after}));
            }
            b'C' => {
                let (xid, events) = self.active.take().context("COMMIT without BEGIN")?;
                ensure!(r.byte()? == 0, "unknown flags");
                let lsn = u64::from_be_bytes(r.int()?);
                let end = u64::from_be_bytes(r.int()?);
                r.take(8)?;
                commit = Some(Commit {
                    xid,
                    events,
                    lsn,
                    end,
                });
            }
            tag => bail!("unsupported pgoutput tag {tag}"),
        }
        ensure!(r.0.is_empty(), "extra bytes");
        Ok(commit)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn malformed_input() {
        for input in [&b""[..], b"R", b"B", b"C", b"I", b"Z"] {
            assert!(Decoder::default().decode(input).is_err());
        }
    }
    #[test]
    fn toast_and_null() {
        let old = json!({"a":"값","b":"x"});
        assert_eq!(
            Reader(b"\0\x02un")
                .tuple(&["a".into(), "b".into()], Some(&old))
                .unwrap(),
            json!({"a":"값","b":null})
        );
    }
}
