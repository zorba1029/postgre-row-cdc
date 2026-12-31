//! Where the settings come from (notes/v0.8-spec.md 3.1): the environment, then the file
//! named by `--config` or `CDC_CONFIG`, then the default. Every setting has one name in the
//! file and one in the environment; this module is the list of them.
//!
//! The file is read once, before anything else, and a key it holds that is not in the list
//! is an error: a misspelt name must not run with the default.
use anyhow::{anyhow, bail, ensure, Context, Result};
use std::{collections::BTreeMap, env, fs, str::FromStr, sync::OnceLock};

/// One setting: its place in the file (`table.key`), its name in the environment, and what
/// `cdc config` shows when neither gives it.
pub struct Key {
    pub path: &'static str,
    pub env: &'static str,
    pub default: &'static str,
}

const fn key(path: &'static str, env: &'static str, default: &'static str) -> Key {
    Key { path, env, default }
}

/// Settings of the Kafka client, passed on as they are: `[sink.kafka.client]` in the file,
/// `name=value,...` in the environment.
const CLIENT_TABLE: &str = "sink.kafka.client";
const CLIENT_ENV: &str = "CDC_KAFKA_CLIENT";

/// The columns that key the events of a table (`"schema.table" = ["column", ...]` in the
/// file, `schema.table=column+column,...` in the environment).
const KEYS_TABLE: &str = "sink.kafka.keys";
const KEYS_ENV: &str = "CDC_KAFKA_KEYS";

pub const KEYS: &[Key] = &[
    key("source.url", "CDC_SOURCE_URL", "(the lab)"),
    key("source.password_file", "CDC_SOURCE_PASSWORD_FILE", ""),
    key("source.admin_url", "CDC_SOURCE_ADMIN_URL", "(the lab)"),
    key("source.slot", "CDC_SLOT", cdc_core::DEFAULT_SLOT),
    key(
        "source.publication",
        "CDC_PUBLICATION",
        cdc_core::DEFAULT_PUBLICATION,
    ),
    key("sink.url", "CDC_SINK_URL", "(the lab)"),
    key("sink.password_file", "CDC_SINK_PASSWORD_FILE", ""),
    key("sink.kafka.partitions", "CDC_KAFKA_PARTITIONS", "1"),
    key("sink.kafka.replication", "CDC_KAFKA_REPLICATION", "1"),
    key(
        "sink.kafka.txn_timeout_ms",
        "CDC_KAFKA_TXN_TIMEOUT_MS",
        "900000",
    ),
    key("sink.kafka.queue_kbytes", "CDC_KAFKA_QUEUE_KBYTES", "32768"),
    key("sink.kafka.int8_as_text", "CDC_KAFKA_INT8_AS_TEXT", "0"),
    key("sink.kafka.format", "CDC_KAFKA_FORMAT", "native"),
    key("sink.kafka.tombstones", "CDC_KAFKA_TOMBSTONES", "by format"),
    key("sink.postgres.insert_rows", "CDC_SINK_INSERT_ROWS", "2000"),
    key("pipeline.batch_rows", "CDC_BATCH_ROWS", "1000"),
    key("pipeline.batch_age_ms", "CDC_BATCH_AGE_MS", "50"),
    key("pipeline.sink_call_secs", "CDC_SINK_CALL_SECS", "30"),
    key("pipeline.connect_secs", "CDC_CONNECT_SECS", "10"),
    key("pipeline.backoff_min_secs", "CDC_BACKOFF_MIN_SECS", "1"),
    key("pipeline.backoff_max_secs", "CDC_BACKOFF_MAX_SECS", "30"),
    key("pipeline.idle_secs", "CDC_IDLE_SECS", "10"),
    key("pipeline.idle_check_secs", "CDC_IDLE_CHECK_SECS", "10"),
    key("pipeline.stats_secs", "CDC_STATS_SECS", "60"),
    key("pipeline.stage_times", "CDC_STAGE_TIMES", "0"),
    key("snapshot.mode", "CDC_SNAPSHOT", "initial"),
    key("snapshot.chunk_blocks", "CDC_SNAPSHOT_CHUNK_BLOCKS", "512"),
    key("snapshot.workers", "CDC_SNAPSHOT_WORKERS", "4"),
    key("snapshot.start_secs", "CDC_SNAPSHOT_START_SECS", "300"),
    key("admin.listen", "CDC_ADMIN_LISTEN", ""),
    key("admin.allow_remote", "CDC_ADMIN_ALLOW_REMOTE", "0"),
    key("log.format", "CDC_LOG_FORMAT", "text"),
];

/// Read from the environment only: for the tests of the snapshot, and what `setup source`
/// gives the roles it creates.
const ENV_ONLY: &[&str] = &[
    "CDC_SNAPSHOT_TEST_PAUSE_MS",
    "CDC_SNAPSHOT_TEST_LOCK_PAUSE_MS",
    "CDC_REPLICATOR_PASSWORD",
    "CDC_VERIFIER_PASSWORD",
];

/// What the file gave: its name and its values by the name each has in the environment.
#[derive(Debug, Default, PartialEq)]
struct File {
    name: String,
    values: BTreeMap<&'static str, String>,
}

static FILE: OnceLock<File> = OnceLock::new();

/// The text of a value of the file. Tables and arrays are not values.
fn text(path: &str, value: &toml::Value) -> Result<String> {
    Ok(match value {
        toml::Value::String(text) => text.clone(),
        toml::Value::Integer(number) => number.to_string(),
        toml::Value::Boolean(flag) => u8::from(*flag).to_string(),
        toml::Value::Float(number) => number.to_string(),
        _ => bail!("{path}: a text, a number or true/false is expected"),
    })
}

fn flatten(prefix: &str, table: &toml::Table, into: &mut Vec<(String, toml::Value)>) {
    for (name, value) in table {
        let path = match prefix {
            "" => name.clone(),
            _ => format!("{prefix}.{name}"),
        };
        match value {
            // The client's settings have dots in their names; they are one level.
            toml::Value::Table(inner) if path != CLIENT_TABLE && path != KEYS_TABLE => {
                flatten(&path, inner, into)
            }
            _ => into.push((path, value.clone())),
        }
    }
}

fn parse(name: &str, content: &str) -> Result<File> {
    let table: toml::Table = content
        .parse()
        // Not the error as it is: it shows the line, and the line can hold a password.
        .map_err(|e: toml::de::Error| {
            let before = e.span().and_then(|at| content.get(..at.start));
            let line = before.map_or(0, |text| text.matches('\n').count() + 1);
            anyhow!("{name} cannot be read: line {line}: {}", e.message())
        })?;
    let mut found = vec![];
    flatten("", &table, &mut found);
    let mut values = BTreeMap::new();
    for (path, value) in found {
        if path == CLIENT_TABLE {
            let toml::Value::Table(client) = &value else {
                bail!("{name}: [{CLIENT_TABLE}] is a table of name = value");
            };
            let mut settings = vec![];
            for (setting, value) in client {
                let value = text(&format!("{CLIENT_TABLE}.{setting}"), value)?;
                ensure!(
                    !setting.contains([',', '=']) && !value.contains(','),
                    "{name}: {CLIENT_TABLE}.{setting}: a name without , and =, a value without ,"
                );
                settings.push(format!("{setting}={value}"));
            }
            values.insert(CLIENT_ENV, settings.join(","));
            continue;
        }
        if path == KEYS_TABLE {
            let toml::Value::Table(tables) = &value else {
                bail!("{name}: [{KEYS_TABLE}] is a table of \"schema.table\" = [\"column\"]");
            };
            let mut keys = vec![];
            for (table, columns) in tables {
                let columns = columns.as_array().and_then(|columns| {
                    let names = columns.iter().map(|column| column.as_str());
                    names.collect::<Option<Vec<&str>>>()
                });
                let columns = columns.with_context(|| {
                    format!("{name}: {KEYS_TABLE}.{table}: a list of columns is expected")
                })?;
                let plain = |text: &str| !text.contains([',', '=', '+']);
                ensure!(
                    plain(table) && columns.iter().all(|column| plain(column)),
                    "{name}: {KEYS_TABLE}.{table}: names without , = and +"
                );
                keys.push(format!("{table}={}", columns.join("+")));
            }
            values.insert(KEYS_ENV, keys.join(","));
            continue;
        }
        let Some(key) = KEYS.iter().find(|key| key.path == path) else {
            let known: Vec<&str> = KEYS.iter().map(|key| key.path).collect();
            bail!(
                "{name}: {path} is not a setting. The settings: {}, [{CLIENT_TABLE}], [{KEYS_TABLE}]",
                known.join(", ")
            );
        };
        values.insert(key.env, text(&path, &value)?);
    }
    Ok(File {
        name: name.to_owned(),
        values,
    })
}

/// Reads the file `--config` or `CDC_CONFIG` names, if any. Once, before a setting is asked for.
pub fn load(named: Option<&str>) -> Result<()> {
    let name = match named {
        Some(name) => Some(name.to_owned()),
        None => env::var("CDC_CONFIG").ok().filter(|name| !name.is_empty()),
    };
    let file = match name {
        Some(name) => {
            let content = fs::read_to_string(&name)
                .with_context(|| format!("the configuration file {name} cannot be read"))?;
            parse(&name, &content)?
        }
        None => File::default(),
    };
    FILE.set(file)
        .map_err(|_| anyhow!("the configuration was read before"))
}

/// Where a value comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    Env,
    File,
}

fn lookup(name: &str) -> Option<(String, Origin)> {
    debug_assert!(
        [CLIENT_ENV, KEYS_ENV].contains(&name)
            || ENV_ONLY.contains(&name)
            || KEYS.iter().any(|key| key.env == name),
        "{name} is not in the list of settings"
    );
    if let Ok(value) = env::var(name) {
        return Some((value, Origin::Env));
    }
    let file = FILE.get()?;
    file.values
        .get(name)
        .map(|value| (value.clone(), Origin::File))
}

/// The text of a setting, by its name in the environment. `None`: the default holds.
pub fn get(name: &str) -> Option<String> {
    lookup(name).map(|(value, _)| value)
}

/// How a setting is called where it was given, for an error message.
fn called(name: &str, origin: Origin) -> String {
    let path = KEYS.iter().find(|key| key.env == name).map(|key| key.path);
    match (origin, path, FILE.get()) {
        (Origin::File, Some(path), Some(file)) => format!("{path} of {}", file.name),
        _ => name.to_owned(),
    }
}

/// A setting as a value of its type.
pub fn var<T: FromStr>(name: &str) -> Result<Option<T>> {
    match lookup(name) {
        Some((text, origin)) => match text.parse() {
            Ok(value) => Ok(Some(value)),
            Err(_) => Err(anyhow!("{}={text} cannot be read", called(name, origin))),
        },
        None => Ok(None),
    }
}

/// A connection URL without its password, in whichever of the driver's forms it is given.
/// A URL that is not well formed loses more than the password rather than less.
pub fn masked(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        // `host=... password=...`: the value can be quoted, so nothing after it is shown.
        return match url.to_ascii_lowercase().find("password") {
            Some(at) => format!("{}password=***", &url[..at]),
            None if url.contains('=') => url.to_owned(),
            // Not a connection string: whatever was put here by mistake.
            None => "***".to_owned(),
        };
    };
    // From the `:` after the user to the last `@`: the driver takes a password with `/`.
    let rest = match rest.find([':', '@']) {
        Some(at) if rest[at..].starts_with(':') => match rest.rfind('@') {
            Some(end) => format!("{}:***{}", &rest[..at], &rest[end..]),
            None => rest.to_owned(),
        },
        _ => rest.to_owned(),
    };
    let Some((head, parameters)) = rest.split_once('?') else {
        return format!("{scheme}://{rest}");
    };
    let parameters = parameters.split('&').map(|one| match one.split_once('=') {
        Some((name, _)) if name.eq_ignore_ascii_case("password") => "password=***",
        _ => one,
    });
    let parameters: Vec<&str> = parameters.collect();
    format!("{scheme}://{head}?{}", parameters.join("&"))
}

/// `cdc config`: every setting with its value and where the value comes from, one a line,
/// separated by tabs. Passwords are not shown.
pub fn print() {
    if let Some(file) = FILE.get().filter(|file| !file.name.is_empty()) {
        println!("# file\t{}", file.name);
    }
    let show = |path: &str, name: &str, default: &str| {
        let (value, origin) = match lookup(name) {
            Some((value, Origin::Env)) => (value, format!("env {name}")),
            Some((value, _)) => (value, "file".to_owned()),
            None => (default.to_owned(), "default".to_owned()),
        };
        let value = match path.ends_with("url") && origin != "default" {
            true => masked(&value),
            false => value,
        };
        println!("{path}\t{value}\t{origin}");
    };
    for key in KEYS {
        show(key.path, key.env, key.default);
    }
    show(KEYS_TABLE, KEYS_ENV, "");
    // The client's settings can hold passwords (sasl.password): names only.
    let client = get(CLIENT_ENV).unwrap_or_default();
    let names: Vec<&str> = client
        .split(',')
        .filter_map(|setting| setting.split_once('=').map(|(name, _)| name))
        .collect();
    let origin = match lookup(CLIENT_ENV) {
        Some((_, Origin::Env)) => format!("env {CLIENT_ENV}"),
        Some(_) => "file".to_owned(),
        None => "default".to_owned(),
    };
    println!("{CLIENT_TABLE}\t{}\t{origin}", names.join(","));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_gives_values_by_their_names_in_the_environment() {
        let file = parse(
            "f.toml",
            r#"
[source]
url = "postgres://u@h/db"
slot = "shop_cdc"

[pipeline]
batch_rows = 200

[sink.kafka]
int8_as_text = true

[sink.kafka.keys]
"public.orders" = ["id"]
"public.lines" = ["order", "n"]

[sink.kafka.client]
"security.protocol" = "ssl"
"#,
        )
        .unwrap();
        let value = |name: &str| file.values.get(name).map(String::as_str);
        assert_eq!(value("CDC_SOURCE_URL"), Some("postgres://u@h/db"));
        assert_eq!(value("CDC_SLOT"), Some("shop_cdc"));
        assert_eq!(value("CDC_BATCH_ROWS"), Some("200"));
        assert_eq!(value("CDC_KAFKA_INT8_AS_TEXT"), Some("1"));
        assert_eq!(value("CDC_KAFKA_CLIENT"), Some("security.protocol=ssl"));
        assert_eq!(
            value("CDC_KAFKA_KEYS"),
            Some("public.lines=order+n,public.orders=id")
        );
        assert_eq!(value("CDC_SINK_URL"), None);
    }

    #[test]
    fn a_key_that_is_not_a_setting_is_refused() {
        for wrong in [
            "[pipeline]\nbatch_row = 1",
            "[pipelines]\nbatch_rows = 1",
            "batch_rows = 1",
            "[source]\nurl = [1]",
            "[sink.kafka.keys]\n\"public.a\" = \"id\"",
            "[sink.kafka.keys]\n\"public.a\" = [1]",
            "[source\nurl = 1",
        ] {
            assert!(parse("f.toml", wrong).is_err(), "{wrong}");
        }
        let said = parse("f.toml", "[pipeline]\nbatch_row = 1").unwrap_err();
        assert!(format!("{said}").contains("pipeline.batch_row is not a setting"));
    }

    #[test]
    fn every_setting_has_one_name_in_each_place() {
        for (n, key) in KEYS.iter().enumerate() {
            for other in &KEYS[n + 1..] {
                assert!(
                    key.path != other.path && key.env != other.env,
                    "{}",
                    key.path
                );
            }
        }
    }

    #[test]
    fn a_password_is_not_shown() {
        assert_eq!(
            masked("postgresql://cdc:secret@db:5432/shop?sslmode=require"),
            "postgresql://cdc:***@db:5432/shop?sslmode=require"
        );
        assert_eq!(
            masked("postgresql://cdc@db/shop"),
            "postgresql://cdc@db/shop"
        );
        assert_eq!(
            masked("kafka://k1:9092,k2:9092/shop"),
            "kafka://k1:9092,k2:9092/shop"
        );
        assert_eq!(masked("postgres://u:p@ss@h/d"), "postgres://u:***@h/d");
        assert_eq!(masked("postgres://u:p/s?s@h/d"), "postgres://u:***@h/d");
        assert_eq!(
            masked("postgresql://u@h:1/d?password=secret&sslmode=require"),
            "postgresql://u@h:1/d?password=***&sslmode=require"
        );
        assert_eq!(
            masked("host=h user=u password='a secret' dbname=d"),
            "host=h user=u password=***"
        );
        assert_eq!(masked("host=h user=u"), "host=h user=u");
        assert_eq!(masked("secret"), "***");
    }

    #[test]
    fn an_error_of_the_file_does_not_show_the_line() {
        let content = "[sink.kafka.client]\n\"sasl.password\" = \"secret\nx = 1\n";
        let error = format!("{:#}", parse("cdc.toml", content).unwrap_err());
        assert!(error.contains("cdc.toml cannot be read: line 2"), "{error}");
        assert!(!error.contains("secret"), "{error}");
    }
}
