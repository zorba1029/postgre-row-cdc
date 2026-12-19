//! The workload as a function of a seed: what each session sends, in order.
//!
//! Nothing here looks at the database, so the SQL of a session is the same in every run with
//! the same settings (notes/v0.4-spec.md 3.6). That works because no statement depends on
//! what an earlier one did: rows are addressed by keys the session chose itself, and a
//! statement that finds no row changes nothing. What differs between runs is how the
//! sessions interleave, which statements wait for a lock, and which transactions the server
//! ends because of a deadlock.
//!
//! Every transaction that touches `public.orders` first inserts a marker row whose `origin`
//! names the transaction; every row another statement writes carries the transaction and the
//! number of the statement. Whether a transaction is in the sink can then be read from the
//! events alone, without the server's logical decoding as the judge.

/// SplitMix64. The sequence depends on the seed only.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number in `0..n`.
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }

    /// A number in `low..=high`.
    fn between(&mut self, low: u64, high: u64) -> u64 {
        low + self.below(high - low + 1)
    }

    fn one_in(&mut self, n: u64) -> bool {
        n > 0 && self.below(n) == 0
    }

    /// Letters and digits. Random, so that the server cannot compress a long value below
    /// the size at which it is stored out of line.
    fn text(&mut self, length: u64) -> String {
        const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
        (0..length)
            .map(|_| ALPHABET[self.below(ALPHABET.len() as u64) as usize] as char)
            .collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Settings {
    pub seed: u64,
    /// Separates the keys and markers of one load from those of another in the same table.
    pub run: u64,
    pub sessions: u64,
    /// Transactions per session.
    pub transactions: u64,
    /// Rows of the rare large transaction; 0: none.
    pub big_rows: u64,
    /// Whether some transactions are prepared first. The server needs
    /// `max_prepared_transactions` above 0 for it.
    pub two_phase: bool,
}

/// Keys: run, then session, then a counter. Session `HOT` is the rows all sessions share.
const RUN_KEYS: i64 = 1_000_000_000_000_000;
const SESSION_KEYS: i64 = 1_000_000_000_000;
const HOT: u64 = 999;
const HOT_ROWS: u64 = 4;
pub const MAX_SESSIONS: u64 = HOT;
pub const MAX_RUN: u64 = 9000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Body {
    Sql(String),
    /// `COPY ... FROM STDIN` and the rows it sends.
    Copy {
        sql: String,
        data: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Statement {
    /// Number within the transaction, from 1; 0 for a statement that writes no row of its
    /// own (SAVEPOINT, a pause).
    pub n: u32,
    pub kind: &'static str,
    pub body: Body,
    /// Inside a savepoint that is rolled back: nothing it wrote may reach the sink.
    pub undone: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum End {
    Commit,
    Rollback,
    /// `PREPARE TRANSACTION`, then `COMMIT PREPARED`.
    PrepareCommit,
    /// `PREPARE TRANSACTION`, then `ROLLBACK PREPARED`.
    PrepareRollback,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Transaction {
    pub session: u64,
    pub seq: u64,
    /// `origin` of the marker row; `None` for a transaction that touches no published table.
    pub marker: Option<String>,
    /// Between `BEGIN` and the end.
    pub statements: Vec<Statement>,
    pub end: End,
}

impl Transaction {
    /// The name of the prepared transaction.
    pub fn gid(&self, run: u64) -> String {
        format!("load-r{run}-s{}-t{}", self.session, self.seq)
    }

    /// Everything the session sends for this transaction, as text.
    pub fn script(&self, run: u64) -> String {
        let mut out = String::from("BEGIN;\n");
        for statement in &self.statements {
            match &statement.body {
                Body::Sql(sql) => {
                    out.push_str(sql);
                    out.push_str(";\n");
                }
                Body::Copy { sql, data } => {
                    out.push_str(sql);
                    out.push_str(";\n");
                    out.push_str(data);
                    out.push_str("\\.\n");
                }
            }
        }
        let gid = self.gid(run);
        out.push_str(&match self.end {
            End::Commit => "COMMIT;\n".to_string(),
            End::Rollback => "ROLLBACK;\n".to_string(),
            End::PrepareCommit => {
                format!("PREPARE TRANSACTION '{gid}';\nCOMMIT PREPARED '{gid}';\n")
            }
            End::PrepareRollback => {
                format!("PREPARE TRANSACTION '{gid}';\nROLLBACK PREPARED '{gid}';\n")
            }
        });
        out
    }
}

const COLUMNS: &str = "id,customer,total_cents,status,note,origin";
const STATUSES: [&str; 4] = ["created", "paid", "shipped", "returned"];

/// One session's side of the workload.
pub struct Session {
    settings: Settings,
    session: u64,
    rng: Rng,
    seq: u64,
    /// Counter of the keys this session has used.
    keys: i64,
    /// Keys this session wrote, whether or not the rows exist now.
    mine: Vec<i64>,
}

/// The statements of one transaction while they are put together.
struct Draft {
    tag: String,
    statements: Vec<Statement>,
    n: u32,
    undone: bool,
}

impl Draft {
    /// The `origin` of the rows the next statement writes.
    fn origin(&self) -> String {
        format!("{}.n{}", self.tag, self.n + 1)
    }

    fn push(&mut self, kind: &'static str, body: Body) {
        self.n += 1;
        self.statements.push(Statement {
            n: self.n,
            kind,
            body,
            undone: self.undone,
        });
    }

    fn sql(&mut self, kind: &'static str, sql: String) {
        self.push(kind, Body::Sql(sql));
    }

    fn control(&mut self, kind: &'static str, sql: String) {
        self.statements.push(Statement {
            n: 0,
            kind,
            body: Body::Sql(sql),
            undone: false,
        });
    }
}

impl Session {
    pub fn new(settings: Settings, session: u64) -> Self {
        Self {
            settings,
            session,
            rng: Rng::new(
                settings.seed
                    ^ (session + 1).wrapping_mul(0xD6E8_FEB8_6659_FD93)
                    ^ settings.run.wrapping_mul(0xA076_1D64_78BD_642F),
            ),
            seq: 0,
            keys: 0,
            mine: vec![],
        }
    }

    fn base(&self, session: u64) -> i64 {
        self.settings.run as i64 * RUN_KEYS + session as i64 * SESSION_KEYS
    }

    /// A key nobody has used.
    fn fresh(&mut self) -> i64 {
        self.keys += 1;
        let id = self.base(self.session) + self.keys;
        self.mine.push(id);
        id
    }

    fn hot(&mut self) -> i64 {
        self.base(HOT) + self.rng.below(HOT_ROWS) as i64
    }

    /// A key this session wrote before, or a new one if it has none.
    fn known(&mut self) -> i64 {
        if self.mine.is_empty() {
            return self.fresh();
        }
        let at = self.rng.below(self.mine.len() as u64) as usize;
        self.mine[at]
    }

    fn note(&mut self) -> String {
        match self.rng.below(12) {
            0 => {
                let length = self.rng.between(3_000, 9_000);
                format!("'{}'", self.rng.text(length))
            }
            1..=3 => {
                let length = self.rng.between(1, 40);
                format!("'{}'", self.rng.text(length))
            }
            _ => "NULL".into(),
        }
    }

    fn row(&mut self, id: i64, origin: &str) -> String {
        let cents = self.rng.below(100_000);
        let status = STATUSES[self.rng.below(4) as usize];
        let note = self.note();
        format!(
            "({id},'c{}',{cents},'{status}',{note},'{origin}')",
            self.session
        )
    }

    fn insert(&mut self, draft: &mut Draft) {
        let origin = draft.origin();
        let rows = self.rng.between(1, 3);
        let values: Vec<String> = (0..rows)
            .map(|_| {
                let id = self.fresh();
                self.row(id, &origin)
            })
            .collect();
        draft.sql(
            "insert",
            format!(
                "INSERT INTO public.orders({COLUMNS}) VALUES {}",
                values.join(",")
            ),
        );
    }

    fn update(&mut self, draft: &mut Draft, kind: &'static str, id: i64) {
        let origin = draft.origin();
        let cents = self.rng.below(100_000);
        let status = STATUSES[self.rng.below(4) as usize];
        // `note` is not touched: a long value stays where it is and the server sends
        // "unchanged" for it.
        draft.sql(
            kind,
            format!(
                "UPDATE public.orders SET total_cents={cents},status='{status}',origin='{origin}' WHERE id={id}"
            ),
        );
    }

    /// One step of a transaction; some steps are more than one statement.
    fn step(&mut self, draft: &mut Draft, nested: bool) {
        let roll = if nested {
            self.rng.below(58)
        } else {
            self.rng.below(100)
        };
        match roll {
            0..=19 => self.insert(draft),
            20..=29 => {
                let (id, origin) = (self.hot(), draft.origin());
                let row = self.row(id, &origin);
                draft.sql(
                    "upsert_hot",
                    format!(
                        "INSERT INTO public.orders({COLUMNS}) VALUES {row} ON CONFLICT (id) DO UPDATE \
                         SET total_cents=EXCLUDED.total_cents,origin=EXCLUDED.origin"
                    ),
                );
            }
            30..=44 => {
                let id = self.known();
                self.update(draft, "update", id);
            }
            45..=49 => {
                let id = self.hot();
                self.update(draft, "update_hot", id);
            }
            50..=52 => {
                // Two shared rows in an order of the session's own, with time for another
                // session to take the second one: the server has to end one of the two
                // transactions when each holds what the other wants.
                let first = self.hot();
                let second = self.base(HOT)
                    + (first - self.base(HOT) + 1 + self.rng.below(HOT_ROWS - 1) as i64)
                        % HOT_ROWS as i64;
                self.update(draft, "update_hot", first);
                draft.control("pause", "SELECT pg_sleep(0.050)".into());
                self.update(draft, "update_hot_second", second);
            }
            53..=57 => {
                let (id, origin) = (self.known(), draft.origin());
                let length = self.rng.between(3_000, 9_000);
                let note = self.rng.text(length);
                draft.sql(
                    "update_note",
                    format!(
                        "UPDATE public.orders SET note='{note}',origin='{origin}' WHERE id={id}"
                    ),
                );
            }
            58..=64 => {
                let id = self.known();
                draft.sql("delete", format!("DELETE FROM public.orders WHERE id={id}"));
            }
            65..=68 => {
                let id = self.hot();
                draft.sql(
                    "delete_hot",
                    format!("DELETE FROM public.orders WHERE id={id}"),
                );
            }
            69..=73 => {
                // Gone and back under the same key within one transaction.
                let id = self.known();
                draft.sql(
                    "delete_before_insert",
                    format!("DELETE FROM public.orders WHERE id={id}"),
                );
                let origin = draft.origin();
                let row = self.row(id, &origin);
                draft.sql(
                    "insert_again",
                    format!("INSERT INTO public.orders({COLUMNS}) VALUES {row}"),
                );
            }
            74..=77 => {
                let (old, origin) = (self.known(), draft.origin());
                let new = self.fresh();
                draft.sql(
                    "change_key",
                    format!("UPDATE public.orders SET id={new},origin='{origin}' WHERE id={old}"),
                );
            }
            78..=81 => {
                let id = self.known();
                for _ in 0..self.rng.between(2, 4) {
                    self.update(draft, "update_again", id);
                }
            }
            82..=86 => {
                let origin = draft.origin();
                let mut data = String::new();
                for _ in 0..self.rng.between(2, 20) {
                    let (id, cents) = (self.fresh(), self.rng.below(100_000));
                    let note = self.rng.text(8);
                    data.push_str(&format!(
                        "{id}\tc{}\t{cents}\tcreated\t{note}\t{origin}\n",
                        self.session
                    ));
                }
                draft.push(
                    "copy",
                    Body::Copy {
                        sql: format!("COPY public.orders({COLUMNS}) FROM STDIN"),
                        data,
                    },
                );
            }
            87..=92 => {
                let name = format!("sp{}", draft.statements.len());
                draft.control("savepoint", format!("SAVEPOINT {name}"));
                let undo = self.rng.one_in(2);
                let outer = draft.undone;
                draft.undone = outer || undo;
                for _ in 0..self.rng.between(1, 2) {
                    self.step(draft, true);
                }
                draft.undone = outer;
                if undo {
                    draft.control("rollback_to", format!("ROLLBACK TO SAVEPOINT {name}"));
                } else {
                    draft.control("release", format!("RELEASE SAVEPOINT {name}"));
                }
            }
            93..=95 => {
                // Stays open while other sessions commit: the order of commits then
                // differs from the order in which the transactions began.
                let ms = self.rng.between(50, 400);
                draft.control("pause", format!("SELECT pg_sleep({}.{ms:03})", ms / 1000));
            }
            96 if self.settings.big_rows > 0 => {
                let origin = draft.origin();
                let rows = self
                    .rng
                    .between(self.settings.big_rows / 2, self.settings.big_rows);
                let base = self.base(self.session) + self.keys;
                self.keys += rows as i64;
                draft.sql(
                    "insert_many",
                    format!(
                        "INSERT INTO public.orders(id,customer,total_cents,origin) \
                         SELECT {base}+g,'big',g,'{origin}' FROM generate_series(1,{rows}) g"
                    ),
                );
            }
            97 => {
                // More subtransactions than a backend keeps in its own memory (64).
                for at in 0..70 {
                    let name = format!("many{at}");
                    draft.control("savepoint", format!("SAVEPOINT {name}"));
                    self.insert(draft);
                    draft.control("release", format!("RELEASE SAVEPOINT {name}"));
                }
            }
            _ => self.insert(draft),
        }
    }

    /// The session's next transaction.
    pub fn next(&mut self) -> Transaction {
        self.seq += 1;
        let tag = format!("r{}.s{}.t{}", self.settings.run, self.session, self.seq);
        let mut draft = Draft {
            tag: tag.clone(),
            statements: vec![],
            n: 0,
            undone: false,
        };
        if self.rng.one_in(20) {
            // Only a table that is not published: the pipeline must store nothing for it.
            for _ in 0..self.rng.between(1, 3) {
                let (x, pad) = (self.rng.below(1000), self.rng.text(20));
                draft.sql(
                    "unpublished",
                    format!("INSERT INTO public.load_other(x,pad) VALUES ({x},'{pad}')"),
                );
            }
            return Transaction {
                session: self.session,
                seq: self.seq,
                marker: None,
                statements: draft.statements,
                end: End::Commit,
            };
        }
        let id = self.fresh();
        draft.sql(
            "marker",
            format!(
                "INSERT INTO public.orders(id,customer,total_cents,origin) VALUES ({id},'marker',0,'{tag}')"
            ),
        );
        for _ in 0..self.rng.below(6) {
            self.step(&mut draft, false);
        }
        let end = match self.rng.below(100) {
            0..=11 => End::Rollback,
            12..=14 if self.settings.two_phase => End::PrepareCommit,
            15..=17 if self.settings.two_phase => End::PrepareRollback,
            _ => End::Commit,
        };
        Transaction {
            session: self.session,
            seq: self.seq,
            marker: Some(tag),
            statements: draft.statements,
            end,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn settings(seed: u64) -> Settings {
        Settings {
            seed,
            run: 1,
            sessions: 4,
            transactions: 400,
            big_rows: 2000,
            two_phase: true,
        }
    }

    fn scripts(settings: Settings, session: u64) -> Vec<String> {
        let mut plan = Session::new(settings, session);
        (0..settings.transactions)
            .map(|_| plan.next().script(settings.run))
            .collect()
    }

    #[test]
    fn the_sql_of_a_session_depends_on_the_settings_only() {
        for session in 0..4 {
            assert_eq!(scripts(settings(7), session), scripts(settings(7), session));
        }
        assert_ne!(scripts(settings(7), 0), scripts(settings(8), 0));
        assert_ne!(scripts(settings(7), 0), scripts(settings(7), 1));
        let mut other_run = settings(7);
        other_run.run = 2;
        assert_ne!(scripts(settings(7), 0), scripts(other_run, 0));
    }

    #[test]
    fn every_published_transaction_starts_with_its_marker() {
        let mut plan = Session::new(settings(3), 2);
        let mut markers = HashSet::new();
        for _ in 0..400 {
            let transaction = plan.next();
            let first = &transaction.statements[0];
            match &transaction.marker {
                Some(marker) => {
                    assert_eq!((first.kind, first.n), ("marker", 1));
                    let Body::Sql(sql) = &first.body else {
                        panic!("marker is not SQL")
                    };
                    assert!(sql.ends_with(&format!("'{marker}')")), "{sql}");
                    assert!(markers.insert(marker.clone()), "marker used twice");
                }
                None => assert!(transaction
                    .statements
                    .iter()
                    .all(|s| s.kind == "unpublished")),
            }
        }
    }

    #[test]
    fn statements_are_numbered_and_name_themselves_in_origin() {
        let mut plan = Session::new(settings(5), 1);
        for _ in 0..400 {
            let transaction = plan.next();
            let Some(marker) = &transaction.marker else {
                continue;
            };
            let numbers: Vec<u32> = transaction
                .statements
                .iter()
                .map(|s| s.n)
                .filter(|n| *n > 0)
                .collect();
            assert_eq!(numbers, (1..=numbers.len() as u32).collect::<Vec<_>>());
            for statement in transaction.statements.iter().filter(|s| s.n > 1) {
                let text = match &statement.body {
                    Body::Sql(sql) => sql,
                    Body::Copy { data, .. } => data,
                };
                let writes = !statement.kind.starts_with("delete");
                assert_eq!(
                    text.contains(&format!("{marker}.n{}", statement.n)),
                    writes,
                    "{} {text:.120}",
                    statement.kind
                );
            }
        }
    }

    #[test]
    fn the_plan_has_every_shape_of_transaction() {
        let mut kinds = HashSet::new();
        let (mut ends, mut undone) = (HashSet::new(), 0);
        let mut keys = HashSet::new();
        for session in 0..4 {
            let mut plan = Session::new(settings(11), session);
            for _ in 0..1500 {
                let transaction = plan.next();
                ends.insert(format!("{:?}", transaction.end));
                for statement in &transaction.statements {
                    kinds.insert(statement.kind);
                    undone += usize::from(statement.undone);
                }
            }
            // No key of one session is a key of another.
            for id in &plan.mine {
                assert!(keys.insert(*id) || plan.mine.iter().filter(|m| *m == id).count() == 1);
            }
        }
        for kind in [
            "marker",
            "insert",
            "upsert_hot",
            "update",
            "update_hot",
            "update_hot_second",
            "update_note",
            "delete",
            "delete_hot",
            "delete_before_insert",
            "insert_again",
            "change_key",
            "update_again",
            "copy",
            "savepoint",
            "rollback_to",
            "release",
            "pause",
            "insert_many",
            "unpublished",
        ] {
            assert!(kinds.contains(kind), "{kind} never happens");
        }
        assert_eq!(ends.len(), 4, "{ends:?}");
        assert!(
            undone > 100,
            "{undone} statements inside a rolled back savepoint"
        );
    }

    #[test]
    fn long_values_are_too_random_to_compress() {
        let text = Rng::new(1).text(5000);
        let distinct: HashSet<char> = text.chars().collect();
        assert!(distinct.len() > 55);
    }
}
