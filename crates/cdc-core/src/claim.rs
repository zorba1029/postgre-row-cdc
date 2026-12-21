//! Who may open a sink: the rule that keeps a pipeline from taking a sink back from the
//! pipeline that replaced it (S6). Every connector follows it and every sink enforces it
//! in its own store, so it is kept in one place.
use crate::Error;

/// The name of a process in the sink, and the owners it may take the sink from.
///
/// - Before the process has tried to open the sink: from anyone. A new process is the
///   newest pipeline.
/// - Once it has tried: from itself and from the owner it found before the attempt. The
///   opening may have succeeded without the answer, and must then be recognised as its own.
/// - Once it knows that it opened the sink: from itself only.
///
/// Any other owner is a pipeline that opened the sink later. This one is superseded: it
/// ends, and does not open the sink again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Claim {
    owner: String,
    from: Option<Vec<String>>,
}

impl Claim {
    /// `owner` must differ from the name of every other process. It is written into the
    /// sink.
    pub fn new(owner: impl Into<String>) -> Self {
        Self {
            owner: owner.into(),
            from: None,
        }
    }

    pub fn owner(&self) -> &str {
        &self.owner
    }

    /// The owners the sink may be taken from; `None`: from anyone. For a sink that compares
    /// and opens in one step of its store.
    pub fn from(&self) -> Option<&[String]> {
        self.from.as_deref()
    }

    /// Whether this process may open a sink that `now` holds.
    pub fn allows(&self, now: &str) -> bool {
        self.from
            .as_ref()
            .is_none_or(|from| from.iter().any(|owner| owner == now))
    }

    /// `Err` when `now` holds the sink and this process may not take it from that owner.
    pub fn check(&self, now: &str) -> Result<(), Error> {
        if self.allows(now) {
            Ok(())
        } else {
            Err(self.superseded(now))
        }
    }

    /// Call before the sink is opened, with the owner the sink has ("" if none): the
    /// opening may succeed without this process learning it. Changes nothing after the
    /// first call.
    pub fn attempting(&mut self, found: &str) {
        if self.from.is_none() {
            self.from = Some(vec![self.owner.clone(), found.to_owned()]);
        }
    }

    /// Call when the sink is known to be opened by this process: from here on nobody else
    /// may have it.
    pub fn opened(&mut self) {
        self.from = Some(vec![self.owner.clone()]);
    }

    /// The error a superseded pipeline ends with. It is not transient.
    pub fn superseded(&self, now: &str) -> Error {
        superseded(now, &self.owner)
    }
}

/// As [`Claim::superseded`], for a sink that knows its own name only.
pub fn superseded(now: &str, this: &str) -> Error {
    Error::fatal(format!(
        "superseded: another pipeline ({now}) opened this sink after this one ({this}). Only \
         one pipeline may write to a sink"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_process_takes_the_sink_from_fewer_owners_as_it_learns() {
        let mut claim = Claim::new("me");
        // A new process is the newest pipeline.
        assert!(claim.allows("") && claim.allows("someone") && claim.from().is_none());

        claim.attempting("before");
        assert!(claim.allows("me") && claim.allows("before"));
        assert!(!claim.allows("later") && !claim.allows(""));
        // A second attempt does not widen it to whoever holds the sink by then.
        claim.attempting("later");
        assert!(!claim.allows("later"));

        claim.opened();
        assert!(claim.allows("me") && !claim.allows("before"));
        assert_eq!(claim.from(), Some(&["me".to_owned()][..]));
    }

    #[test]
    fn a_superseded_pipeline_ends_for_good() {
        let mut claim = Claim::new("me");
        claim.opened();
        assert!(claim.check("me").is_ok());
        let error = claim.check("other").unwrap_err();
        assert!(!error.is_transient());
        assert_eq!(
            error.to_string(),
            "superseded: another pipeline (other) opened this sink after this one (me). Only \
             one pipeline may write to a sink"
        );
    }
}
