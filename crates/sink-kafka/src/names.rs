//! The topic of a table.
use anyhow::{ensure, Result};

/// A topic name may hold `a-z A-Z 0-9 . _ -` and at most 249 characters.
const LONGEST: usize = 249;

/// A schema's or a table's name as a part of a topic name: every character a topic name
/// cannot hold becomes `_`, and so does the dot, which separates the parts. Two names can
/// become the same part; the sink refuses the second table then (see `KafkaSink`).
fn part(name: &str) -> String {
    name.chars()
        .map(|c| match c {
            'a'..='z' | 'A'..='Z' | '0'..='9' | '_' | '-' => c,
            _ => '_',
        })
        .collect()
}

/// `<prefix>.<schema>.<table>`.
pub fn table_topic(prefix: &str, schema: &str, table: &str) -> Result<String> {
    let topic = format!("{prefix}.{}.{}", part(schema), part(table));
    ensure!(
        topic.len() <= LONGEST,
        "the topic of {schema}.{table} would be {} characters long; a topic name has at most \
         {LONGEST}",
        topic.len()
    );
    Ok(topic)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_table_has_one_topic() {
        assert_eq!(
            table_topic("lab", "public", "order_items").unwrap(),
            "lab.public.order_items"
        );
        assert_eq!(table_topic("lab", "Sales", "T-1").unwrap(), "lab.Sales.T-1");
    }

    #[test]
    fn characters_a_topic_cannot_hold_become_underscores() {
        assert_eq!(
            table_topic("lab", "my schema", "주문.2026").unwrap(),
            "lab.my_schema.___2026"
        );
        assert_eq!(table_topic("lab", "a.b", "c").unwrap(), "lab.a_b.c");
        // Which is why two tables can ask for one topic.
        assert_eq!(
            table_topic("lab", "a", "b c").unwrap(),
            table_topic("lab", "a", "b.c").unwrap()
        );
    }

    #[test]
    fn a_name_that_is_too_long_is_refused() {
        let long = "t".repeat(240);
        assert!(table_topic("lab", "public", &long).is_err());
        assert!(table_topic("lab", "public", &"t".repeat(238)).is_ok());
    }
}
