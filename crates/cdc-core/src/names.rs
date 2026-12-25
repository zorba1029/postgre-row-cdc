//! The names of the replication slot and of the publication: one pair for the process, given
//! once before anything is opened (notes/v0.8-spec.md 3.1).
//!
//! The slot's name is also the key of the sink's position, in both sinks. A sink therefore
//! belongs to one slot, and a sink that holds the position of another is refused when it is
//! opened.
use std::sync::OnceLock;

/// The names of the lab, used when none are given.
pub const DEFAULT_SLOT: &str = "row_lab_slot";
pub const DEFAULT_PUBLICATION: &str = "row_lab_pub";

/// The longest name a slot may have: the temporary slots of a snapshot are named
/// `<slot>_snapshot_<pid>_<n>`, and the server allows 63 bytes.
pub const SLOT_NAME_MAX: usize = 40;

static NAMES: OnceLock<(String, String)> = OnceLock::new();

/// Lower-case letters, digits and `_`, not beginning with a digit: what the server takes as
/// a slot's name, and what needs no quoting in a replication command.
pub fn valid_name(name: &str, max: usize) -> bool {
    !name.is_empty()
        && name.len() <= max
        && !name.starts_with(|c: char| c.is_ascii_digit())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// Gives the process its names. Once: names that were given, or used, cannot be changed.
pub fn set_names(slot: &str, publication: &str) -> Result<(), String> {
    if !valid_name(slot, SLOT_NAME_MAX) {
        return Err(format!(
            "the slot's name {slot:?}: lower-case letters, digits and _, not beginning with \
             a digit, at most {SLOT_NAME_MAX} bytes"
        ));
    }
    if !valid_name(publication, 63) {
        return Err(format!(
            "the publication's name {publication:?}: lower-case letters, digits and _, not \
             beginning with a digit, at most 63 bytes"
        ));
    }
    let given = (slot.to_owned(), publication.to_owned());
    match NAMES.get_or_init(|| given.clone()) == &given {
        true => Ok(()),
        false => Err("the names of the slot and the publication were given before".into()),
    }
}

fn names() -> &'static (String, String) {
    NAMES.get_or_init(|| (DEFAULT_SLOT.to_owned(), DEFAULT_PUBLICATION.to_owned()))
}

/// Name of the replication slot; also the key of the sink's position.
pub fn slot() -> &'static str {
    &names().0
}

/// Name of the publication whose tables are delivered.
pub fn publication() -> &'static str {
    &names().1
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_what_needs_no_quoting() {
        for good in ["row_lab_slot", "a", "shop_cdc_2", "_x"] {
            assert!(valid_name(good, SLOT_NAME_MAX), "{good}");
        }
        for bad in ["", "Shop", "shop-cdc", "2shop", "shop cdc", "a\"b", "é"] {
            assert!(!valid_name(bad, SLOT_NAME_MAX), "{bad}");
        }
        assert!(valid_name(&"a".repeat(40), SLOT_NAME_MAX));
        assert!(!valid_name(&"a".repeat(41), SLOT_NAME_MAX));
    }
}
