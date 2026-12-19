//! The workload as a function of a seed: what each session sends, in order.
//!
//! Nothing here looks at the database, so the SQL of a session is the same in every run with
//! the same settings (notes/v0.4-spec.md 3.6). That works because no statement depends on
//! what an earlier one did: rows are addressed by keys the session chose itself, and a
//! statement that finds no row changes nothing. What differs between runs is how the
//! sessions interleave, which statements wait for a lock, and which transactions the server
//! ends because of a deadlock.
//!
//! Every transaction that touches a published table first inserts a marker row into
//! `public.orders` whose `origin` names the transaction; every row another statement writes,
//! in whichever table, carries the transaction and the number of the statement. Whether a
//! transaction is in the sink can then be read from the events alone, without the server's
//! logical decoding as the judge.
//!
//! The tables (notes/v0.5-spec.md 3.11, appendix B): `orders` (replica identity FULL),
//! `order_items` (a primary key of two columns), `accounts` (a unique index as identity),
//! `type_lab` (a column of every kind of type), and two tables of the session's own, which
//! are the only ones a session truncates: `load_r<run>_s<session>` with a primary key and
//! `load_r<run>_s<session>_log` without any key.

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
    /// One transaction in this many changes the schema of the session's table; 0: none.
    pub ddl_one_in: u64,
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
    /// Sent again until it is committed, whatever happens to the connection.
    pub again: Option<Again>,
}

/// A transaction the rest of the plan relies on: every later statement on the session's
/// table is written for the columns this one leaves (notes/v0.5-spec.md 3.11).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Again {
    /// One DDL statement on `table`, of a form that gives the same schema when it is
    /// carried out twice.
    Ddl { table: String },
    /// The first row written with the new schema; it makes the server send the schema.
    /// `committed` finds a row if the transaction was committed.
    Write { committed: String },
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
    /// The same for the other tables: `(order_id, line)` of `order_items`, `code` of
    /// `accounts`, `id` of `type_lab` and of the session's own table.
    items: Vec<(i64, u64)>,
    codes: Vec<String>,
    typed: Vec<i64>,
    own: Vec<i64>,
    /// Counter of the lines and codes this session has used.
    names: u64,
    /// The session's own table as the DDL so far has left it: the columns that were added
    /// and are still there, the number of columns ever added (a name is used once), whether
    /// `v` is `int8` by now, and whether the identity is the whole row.
    extra: Vec<String>,
    added: u32,
    wide: bool,
    full: bool,
    /// The last transaction was DDL: the next one writes a row with the new schema.
    after_ddl: bool,
}

/// The tables of one session of one run; nobody else writes to them.
pub fn own_tables(run: u64, session: u64) -> (String, String) {
    let table = format!("public.load_r{run}_s{session}");
    let log = format!("{table}_log");
    (table, log)
}

/// What `producer load` creates for a session before the load starts.
pub fn own_tables_sql(run: u64, session: u64) -> String {
    let (table, log) = own_tables(run, session);
    format!(
        "CREATE TABLE IF NOT EXISTS {table}(id bigint PRIMARY KEY, origin text, v int4, pad text);\n\
         CREATE TABLE IF NOT EXISTS {log}(origin text, v int4, pad text);\n"
    )
}

/// Values of `type_lab`, as SQL: the ends of each type's range and what a conversion to
/// another representation could lose.
const TYPE_VALUES: [(&str, &[&str]); 24] = [
    ("b", &["true", "false"]),
    ("i2", &["-32768", "32767", "0"]),
    ("i4", &["-2147483648", "2147483647", "7"]),
    ("i8", &["-9223372036854775808", "9223372036854775807", "0"]),
    (
        "f4",
        &[
            "0.1",
            "'NaN'",
            "'-Infinity'",
            "16777216",
            "'-0'",
            "1.17549e-38",
            "3.4028235e38",
        ],
    ),
    (
        "f8",
        &[
            "'-0'",
            "1e308",
            "5e-324",
            "'NaN'",
            "'Infinity'",
            "1.7976931348623157e308",
            "0.30000000000000004",
        ],
    ),
    (
        "n",
        &[
            "'NaN'",
            "1.50",
            "0",
            "-12345678901234567890.123456789",
            "1e-20",
        ],
    ),
    ("n2", &["1234567890.12", "-0.01", "0"]),
    (
        "t",
        &[
            "''",
            "'null'",
            "'it''s'",
            "'tab\there, line\nbreak, back\\slash'",
            "'한글 ✓'",
        ],
    ),
    ("vc", &["'abc'", "''", "'0123456789'"]),
    ("c", &["'ab'", "'   '", "'xyz'"]),
    (
        "u",
        &[
            "'00000000-0000-0000-0000-000000000000'",
            "'ffffffff-ffff-ffff-ffff-ffffffffffff'",
        ],
    ),
    (
        "d",
        &[
            "'2026-12-19'",
            "'infinity'",
            "'-infinity'",
            "'0044-03-15 BC'",
            "'9999-12-31'",
        ],
    ),
    ("tm", &["'00:00:00'", "'23:59:59.999999'", "'24:00:00'"]),
    (
        "ts",
        &[
            "'2026-12-19 15:00:00.123456'",
            "'infinity'",
            "'0001-01-01 00:00:00 BC'",
        ],
    ),
    (
        "tz",
        &[
            "'2026-12-19 15:00:00+09'",
            "'-infinity'",
            "'1970-01-01 00:00:00+00'",
        ],
    ),
    (
        "iv",
        &[
            "'1 year 2 mons 3 days 04:05:06.789'",
            "'-1 day'",
            "'0'",
            "'178000000 years'",
        ],
    ),
    ("by", &["'\\x'", "'\\x00ff'", "'\\xdeadbeef'"]),
    (
        "j",
        &[
            "'{\"a\": 1,  \"a\": 2}'",
            "'null'",
            "'\"text\"'",
            "'[1, 2.50, null]'",
        ],
    ),
    (
        "jb",
        &["'null'", "'{\"k\": null}'", "'1'", "'\"null\"'", "'[]'"],
    ),
    ("arr", &["'{}'", "'{1,NULL,3}'", "'{{1,2},{3,4}}'"]),
    ("m", &["'sad'", "'ok'", "'happy'"]),
    ("amount", &["0", "5", "9223372036854775807"]),
    ("ip", &["'10.0.0.1'", "'::1'", "'192.168.0.0/16'"]),
];

#[cfg(test)]
const NEW_KINDS: [&str; 19] = [
    "insert_item",
    "update_item",
    "update_item_memo",
    "move_item",
    "delete_item",
    "delete_items",
    "insert_account",
    "upsert_account",
    "update_account",
    "rename_account",
    "delete_account",
    "insert_types",
    "update_types",
    "delete_types",
    "insert_own",
    "update_own",
    "delete_own",
    "log_own",
    "truncate_own",
];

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
            items: vec![],
            codes: vec![],
            typed: vec![],
            own: vec![],
            names: 0,
            extra: vec![],
            added: 0,
            wide: false,
            full: false,
            after_ddl: false,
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

    /// A key nobody has used, for another table than `orders`.
    fn key(&mut self) -> i64 {
        self.keys += 1;
        self.base(self.session) + self.keys
    }

    fn name(&mut self) -> u64 {
        self.names += 1;
        self.names
    }

    /// A code of `accounts` nobody has used.
    fn code(&mut self) -> String {
        let name = self.name();
        format!("r{}s{}k{name}", self.settings.run, self.session)
    }

    /// One of `list`, or `None` if it is empty.
    fn pick<T: Clone>(&mut self, list: fn(&Self) -> &Vec<T>) -> Option<T> {
        let length = list(self).len() as u64;
        if length == 0 {
            return None;
        }
        let at = self.rng.below(length) as usize;
        Some(list(self)[at].clone())
    }

    /// A value long enough to be stored out of line, a short one, or none.
    fn long_or_short(&mut self) -> String {
        self.note()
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
        match self.rng.below(100) {
            0..=52 => self.orders_step(draft, nested),
            // As often as before the other tables took their share of the statements:
            // the load is meant to make the server end transactions.
            53..=54 => self.two_hot(draft),
            55..=69 => self.items_step(draft),
            70..=79 => self.accounts_step(draft),
            80..=87 => self.types_step(draft),
            _ => self.own_step(draft),
        }
    }

    /// `order_items`: the key is two columns, and the server sends the old key only when
    /// an UPDATE changes it. `memo` may be stored out of line.
    fn items_step(&mut self, draft: &mut Draft) {
        let origin = draft.origin();
        let known = self.pick(|s| &s.items);
        match (self.rng.below(100), known) {
            (0..=34, _) | (_, None) => {
                let order = self.key();
                let values: Vec<String> = (1..=self.rng.between(1, 3))
                    .map(|line| {
                        self.items.push((order, line));
                        let (sku, memo) = (self.rng.text(6), self.long_or_short());
                        format!("({order},{line},'{origin}','{sku}',{memo})")
                    })
                    .collect();
                draft.sql(
                    "insert_item",
                    format!(
                        "INSERT INTO public.order_items(order_id,line,origin,sku,memo) VALUES {}",
                        values.join(",")
                    ),
                );
            }
            (35..=59, Some((order, line))) => {
                // `memo` is not touched: if it is long the server sends "unchanged" for it,
                // and no old row from which it could be filled in.
                let sku = self.rng.text(6);
                draft.sql(
                    "update_item",
                    format!(
                        "UPDATE public.order_items SET sku='{sku}',origin='{origin}' \
                         WHERE order_id={order} AND line={line}"
                    ),
                );
            }
            (60..=69, Some((order, line))) => {
                let length = self.rng.between(3_000, 9_000);
                let memo = self.rng.text(length);
                draft.sql(
                    "update_item_memo",
                    format!(
                        "UPDATE public.order_items SET memo='{memo}',origin='{origin}' \
                         WHERE order_id={order} AND line={line}"
                    ),
                );
            }
            (70..=84, Some((order, line))) => {
                // The key changes, one column or both; a long `memo` goes along unsent.
                let to = if self.rng.one_in(2) {
                    order
                } else {
                    self.key()
                };
                let new = (to, 1000 + self.name());
                self.items.push(new);
                draft.sql(
                    "move_item",
                    format!(
                        "UPDATE public.order_items SET order_id={},line={},origin='{origin}' \
                         WHERE order_id={order} AND line={line}",
                        new.0, new.1
                    ),
                );
            }
            (85..=94, Some((order, line))) => draft.sql(
                "delete_item",
                format!("DELETE FROM public.order_items WHERE order_id={order} AND line={line}"),
            ),
            (_, Some((order, _))) => draft.sql(
                "delete_items",
                format!("DELETE FROM public.order_items WHERE order_id={order}"),
            ),
        }
    }

    /// `accounts`: no primary key; the unique index on `code` is the replica identity.
    fn accounts_step(&mut self, draft: &mut Draft) {
        let origin = draft.origin();
        let known = self.pick(|s| &s.codes);
        let balance = self.rng.below(1_000_000);
        match (self.rng.below(100), known) {
            (0..=29, _) | (_, None) => {
                let code = self.code();
                self.codes.push(code.clone());
                draft.sql(
                    "insert_account",
                    format!(
                        "INSERT INTO public.accounts(code,origin,balance) VALUES ('{code}','{origin}',{balance})"
                    ),
                );
            }
            (30..=44, Some(code)) => draft.sql(
                "upsert_account",
                format!(
                    "INSERT INTO public.accounts(code,origin,balance) VALUES ('{code}','{origin}',{balance}) \
                     ON CONFLICT (code) DO UPDATE SET balance=EXCLUDED.balance,origin=EXCLUDED.origin"
                ),
            ),
            (45..=69, Some(code)) => draft.sql(
                "update_account",
                format!(
                    "UPDATE public.accounts SET balance={balance},origin='{origin}' WHERE code='{code}'"
                ),
            ),
            (70..=84, Some(code)) => {
                let new = self.code();
                self.codes.push(new.clone());
                draft.sql(
                    "rename_account",
                    format!(
                        "UPDATE public.accounts SET code='{new}',origin='{origin}' WHERE code='{code}'"
                    ),
                );
            }
            (_, Some(code)) => draft.sql(
                "delete_account",
                format!("DELETE FROM public.accounts WHERE code='{code}'"),
            ),
        }
    }

    /// One value of a column of `type_lab`, or NULL.
    fn type_value(&mut self, values: &[&str]) -> String {
        if self.rng.one_in(6) {
            return "NULL".into();
        }
        values[self.rng.below(values.len() as u64) as usize].to_string()
    }

    /// `type_lab`: values that have to come back from the stored events as they went in.
    fn types_step(&mut self, draft: &mut Draft) {
        let origin = draft.origin();
        let known = self.pick(|s| &s.typed);
        match (self.rng.below(100), known) {
            (0..=49, _) | (_, None) => {
                let id = self.key();
                self.typed.push(id);
                let names: Vec<&str> = TYPE_VALUES.iter().map(|(name, _)| *name).collect();
                let values: Vec<String> = TYPE_VALUES
                    .iter()
                    .map(|(_, values)| self.type_value(values))
                    .collect();
                draft.sql(
                    "insert_types",
                    format!(
                        "INSERT INTO public.type_lab(id,origin,{}) VALUES ({id},'{origin}',{})",
                        names.join(","),
                        values.join(",")
                    ),
                );
            }
            (50..=84, Some(id)) => {
                let mut sets = vec![format!("origin='{origin}'")];
                for _ in 0..self.rng.between(1, 4) {
                    let (name, values) =
                        TYPE_VALUES[self.rng.below(TYPE_VALUES.len() as u64) as usize];
                    let set = format!("{name}={}", self.type_value(values));
                    // A column twice in one SET is an error.
                    if !sets.iter().any(|s| s.starts_with(&format!("{name}="))) {
                        sets.push(set);
                    }
                }
                draft.sql(
                    "update_types",
                    format!(
                        "UPDATE public.type_lab SET {} WHERE id={id}",
                        sets.join(",")
                    ),
                );
            }
            (_, Some(id)) => draft.sql(
                "delete_types",
                format!("DELETE FROM public.type_lab WHERE id={id}"),
            ),
        }
    }

    /// A value for `v` of the session's table: past `int4` once the column is `int8`.
    fn own_v(&mut self) -> u64 {
        let v = self.rng.below(1000);
        if self.wide {
            v + 5_000_000_000
        } else {
            v
        }
    }

    /// An INSERT of `rows` rows into the session's table as its columns are now.
    fn own_insert(&mut self, table: &str, origin: &str, v: u64, rows: u64) -> String {
        let columns: String = self.extra.iter().map(|c| format!(",{c}")).collect();
        let values: Vec<String> = (0..rows)
            .map(|_| {
                let (id, pad) = (self.key(), self.rng.text(12));
                self.own.push(id);
                let extra: String = (0..self.extra.len())
                    .map(|_| match self.rng.one_in(4) {
                        true => ",NULL".to_string(),
                        false => format!(",{}", self.rng.below(1000)),
                    })
                    .collect();
                format!("({id},'{origin}',{v},'{pad}'{extra})")
            })
            .collect();
        format!(
            "INSERT INTO {table}(id,origin,v,pad{columns}) VALUES {}",
            values.join(",")
        )
    }

    /// One DDL statement on the session's table, alone in its transaction. Only kinds after
    /// which the events still give the table's rows (notes/v0.5-spec.md 3.7), in a form
    /// that can be sent twice. A column name is never used again: a column that is dropped
    /// and added under the same name looks like one column to whoever reads the events.
    fn ddl(&mut self) -> Transaction {
        let (table, _) = own_tables(self.settings.run, self.session);
        let (kind, sql) = match self.rng.below(100) {
            0..=39 => {
                self.added += 1;
                let column = format!("c{}", self.added);
                let sql = format!("ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {column} int4");
                self.extra.push(column);
                ("ddl_add_column", sql)
            }
            40..=64 if !self.extra.is_empty() => {
                let at = self.rng.below(self.extra.len() as u64) as usize;
                let column = self.extra.remove(at);
                (
                    "ddl_drop_column",
                    format!("ALTER TABLE {table} DROP COLUMN IF EXISTS {column}"),
                )
            }
            65..=79 if !self.wide => {
                self.wide = true;
                (
                    "ddl_widen",
                    format!("ALTER TABLE {table} ALTER COLUMN v TYPE int8"),
                )
            }
            _ => {
                self.full = !self.full;
                let identity = if self.full { "FULL" } else { "DEFAULT" };
                (
                    "ddl_identity",
                    format!("ALTER TABLE {table} REPLICA IDENTITY {identity}"),
                )
            }
        };
        Transaction {
            session: self.session,
            seq: self.seq,
            marker: None,
            statements: vec![Statement {
                n: 0,
                kind,
                body: Body::Sql(sql),
                undone: false,
            }],
            end: End::Commit,
            again: Some(Again::Ddl { table }),
        }
    }

    /// The session's own tables: the only ones it truncates, because TRUNCATE takes a lock
    /// that every other statement on the table waits for.
    fn own_step(&mut self, draft: &mut Draft) {
        let origin = draft.origin();
        let (table, log) = own_tables(self.settings.run, self.session);
        let known = self.pick(|s| &s.own);
        let v = self.own_v();
        match (self.rng.below(100), known) {
            (0..=34, _) | (_, None) => {
                let rows = self.rng.between(1, 3);
                let sql = self.own_insert(&table, &origin, v, rows);
                draft.sql("insert_own", sql);
            }
            (35..=54, Some(id)) => {
                // Sometimes a column that DDL added, if there is one.
                let added = match self.extra.is_empty() || self.rng.one_in(2) {
                    true => String::new(),
                    false => {
                        let at = self.rng.below(self.extra.len() as u64) as usize;
                        format!(",{}={}", self.extra[at], self.rng.below(1000))
                    }
                };
                draft.sql(
                    "update_own",
                    format!("UPDATE {table} SET v={v},origin='{origin}'{added} WHERE id={id}"),
                );
            }
            (55..=64, Some(id)) => {
                draft.sql("delete_own", format!("DELETE FROM {table} WHERE id={id}"))
            }
            (65..=89, Some(_)) => {
                // Without a key the table takes INSERT only: the server refuses to publish
                // an UPDATE or DELETE of a row it cannot identify.
                // The log's `v` stays `int4`: DDL changes the keyed table only.
                let v = v % 1000;
                let values: Vec<String> = (0..self.rng.between(1, 3))
                    .map(|_| format!("('{origin}',{v},'{}')", self.rng.text(12)))
                    .collect();
                draft.sql(
                    "log_own",
                    format!(
                        "INSERT INTO {log}(origin,v,pad) VALUES {}",
                        values.join(",")
                    ),
                );
            }
            (_, Some(_)) => {
                let tables = match self.rng.below(3) {
                    0 => table,
                    1 => log,
                    _ => format!("{table}, {log}"),
                };
                let options = [
                    "",
                    " RESTART IDENTITY",
                    " CASCADE",
                    " RESTART IDENTITY CASCADE",
                ][self.rng.below(4) as usize];
                draft.sql("truncate_own", format!("TRUNCATE {tables}{options}"));
            }
        }
    }

    /// A step on `orders`, the table every session shares rows of.
    /// Two shared rows in an order of the session's own, with time for another session to
    /// take the second one: the server has to end one of the two transactions when each
    /// holds what the other wants.
    fn two_hot(&mut self, draft: &mut Draft) {
        let first = self.hot();
        let second = self.base(HOT)
            + (first - self.base(HOT) + 1 + self.rng.below(HOT_ROWS - 1) as i64) % HOT_ROWS as i64;
        self.update(draft, "update_hot", first);
        draft.control("pause", "SELECT pg_sleep(0.050)".into());
        self.update(draft, "update_hot_second", second);
    }

    fn orders_step(&mut self, draft: &mut Draft, nested: bool) {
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
            50..=52 => self.two_hot(draft),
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
        if self.after_ddl {
            // The server sends a table's schema with the next change of the table. This
            // change comes before another DDL can, so every schema the table had is seen.
            self.after_ddl = false;
            let id = self.fresh();
            draft.sql(
                "marker",
                format!(
                    "INSERT INTO public.orders(id,customer,total_cents,origin) VALUES ({id},'marker',0,'{tag}')"
                ),
            );
            let (table, _) = own_tables(self.settings.run, self.session);
            let (origin, v) = (draft.origin(), self.own_v());
            let sql = self.own_insert(&table, &origin, v, 1);
            draft.sql("insert_own", sql);
            return Transaction {
                session: self.session,
                seq: self.seq,
                marker: Some(tag),
                statements: draft.statements,
                end: End::Commit,
                again: Some(Again::Write {
                    committed: format!("SELECT 1 FROM public.orders WHERE id={id}"),
                }),
            };
        }
        // Not as the last transaction: the row that shows the schema must follow.
        if self.settings.ddl_one_in > 0
            && self.seq < self.settings.transactions
            && self.rng.one_in(self.settings.ddl_one_in)
        {
            self.after_ddl = true;
            return self.ddl();
        }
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
                again: None,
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
            again: None,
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
            ddl_one_in: 30,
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
                    .all(|s| s.kind == "unpublished" || s.kind.starts_with("ddl_"))),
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
                let writes =
                    !statement.kind.starts_with("delete") && statement.kind != "truncate_own";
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
        ]
        .into_iter()
        .chain(NEW_KINDS)
        .chain([
            "ddl_add_column",
            "ddl_drop_column",
            "ddl_widen",
            "ddl_identity",
        ]) {
            assert!(kinds.contains(kind), "{kind} never happens");
        }
        assert_eq!(ends.len(), 4, "{ends:?}");
        assert!(
            undone > 100,
            "{undone} statements inside a rolled back savepoint"
        );
    }

    /// DDL is alone in its transaction, is followed by a write to the same table that is
    /// sent until it commits, and every later statement fits the columns it left.
    #[test]
    fn ddl_is_followed_by_a_row_with_the_new_schema() {
        let mut long = settings(13);
        long.transactions = 3000;
        let mut plan = Session::new(long, 0);
        let (table, _) = own_tables(1, 0);
        let mut columns: Vec<String> = vec![];
        let (mut seen, mut names) = (0, HashSet::new());
        let mut expect_write = false;
        for _ in 0..3000 {
            let transaction = plan.next();
            let sql: Vec<&String> = transaction
                .statements
                .iter()
                .filter_map(|s| match &s.body {
                    Body::Sql(sql) => Some(sql),
                    Body::Copy { .. } => None,
                })
                .collect();
            if expect_write {
                expect_write = false;
                assert!(matches!(transaction.again, Some(Again::Write { .. })));
                assert_eq!(transaction.end, End::Commit);
                assert!(
                    sql[1].starts_with(&format!("INSERT INTO {table}(")),
                    "{}",
                    sql[1]
                );
            } else if let Some(Again::Ddl { table: of }) = &transaction.again {
                assert_eq!((of, sql.len(), transaction.end), (&table, 1, End::Commit));
                seen += 1;
                expect_write = true;
                if let Some(column) =
                    sql[0].strip_prefix(&format!("ALTER TABLE {table} ADD COLUMN IF NOT EXISTS "))
                {
                    let column = column.trim_end_matches(" int4").to_string();
                    assert!(names.insert(column.clone()), "{column} is added twice");
                    columns.push(column);
                } else if let Some(column) =
                    sql[0].strip_prefix(&format!("ALTER TABLE {table} DROP COLUMN IF EXISTS "))
                {
                    let at = columns.iter().position(|c| c == column);
                    columns.remove(at.expect("a column that is not there is dropped"));
                }
            } else {
                assert_eq!(transaction.again, None);
            }
            // The columns an INSERT names are the columns the table has.
            let list = format!("INSERT INTO {table}(id,origin,v,pad");
            for sql in sql.iter().filter(|s| s.starts_with(&list)) {
                let named: Vec<&str> = sql[list.len()..sql.find(')').unwrap()]
                    .split(',')
                    .filter(|c| !c.is_empty())
                    .collect();
                assert_eq!(named, columns, "{sql}");
            }
        }
        assert!(seen > 50, "{seen} DDL statements");
        // The last transaction is not DDL: nothing would show its schema.
        for seed in 0..200 {
            let mut short = settings(seed);
            short.transactions = 20;
            let mut plan = Session::new(short, 0);
            let last = (0..20).map(|_| plan.next()).last().unwrap();
            assert!(
                !matches!(last.again, Some(Again::Ddl { .. })),
                "seed {seed}"
            );
        }
        let mut none = settings(13);
        none.ddl_one_in = 0;
        let mut plan = Session::new(none, 0);
        assert!((0..500).all(|_| plan.next().again.is_none()));
    }

    #[test]
    fn long_values_are_too_random_to_compress() {
        let text = Rng::new(1).text(5000);
        let distinct: HashSet<char> = text.chars().collect();
        assert!(distinct.len() > 55);
    }
}
