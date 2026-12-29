use alloc::string::{String, ToString};
use core::{any::Any, error::Error, fmt};
use er::*;

// Only ignore an error if every cause ends in AktorStop and the task passing it on was asked to stop.
// Never ignore a failed MustFinish save.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AktorStop;
impl AktorStop {
    // Pick something nobody would write by accident. In a printed report we only have the text to go by.
    pub const TEXT: &str = "part of a normal aktor stop";
}
impl fmt::Display for AktorStop {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(Self::TEXT)
    }
}
impl Error for AktorStop {}

pub const CLOSE_FAILED: &str = "Shutdown failed";

#[derive(Clone, Copy, Debug)]
pub struct Tree {
    has_causes: bool,
    only_stops: bool,
    printed: usize,
}
impl Tree {
    pub fn of<E: 'static>(error: &dyn Any) -> Option<Self> {
        let tree = error.downcast_ref::<ErTree<E>>()?;
        let mut causes = tree
            .er_sub()
            .filter_map(|sub| match sub {
                ErSub::Branch(branch) => Some(walk_only_stops(branch.er_walk_tree())),
                ErSub::Saved(saved) => {
                    is_report(saved).then(|| only_stops(&saved.kind.to_string()))
                }
            })
            .peekable();

        Some(Self {
            has_causes: causes.peek().is_some(),
            only_stops: causes.all(|stop| stop),
            printed: tree.er_sub().count(),
        })
    }
}

pub fn only_stops_in(tree: Option<Tree>, report: &str) -> bool {
    let Some(tree) = tree else {
        return only_stops(report);
    };
    let is_cause = |line: &&str| line.starts_with("`- ") || line.starts_with("|- ");

    match report
        .lines()
        .filter(is_cause)
        .count()
        .checked_sub(tree.printed)
    {
        Some(0) => tree.has_causes && tree.only_stops,
        Some(1) => {
            let mut lines = report.lines().skip_while(|line| !is_cause(line));
            let mut source: String = lines.next().unwrap_or_default().into();
            for line in lines.take_while(|line| !is_cause(line)) {
                source.push('\n');
                source.push_str(line);
            }

            tree.only_stops && only_stops(&source)
        }
        Some(_) | None => only_stops(report),
    }
}

fn walk_only_stops(walk: ErWalkTree<'_>) -> bool {
    let depth = |item: &ErWalkItem<'_>| match item {
        ErWalkItem::Error(entry) => entry.depth,
        ErWalkItem::Saved { depth, .. } => *depth,
    };
    let mut causes = walk
        .filter(|item| match item {
            ErWalkItem::Error(_) => true,
            ErWalkItem::Saved { saved, .. } => is_report(saved),
        })
        .peekable();

    while let Some(cause) = causes.next() {
        if causes
            .peek()
            .is_some_and(|next| depth(next) > depth(&cause))
        {
            continue;
        }

        let stop = match cause {
            ErWalkItem::Error(entry) => {
                entry.error.is::<AktorStop>() || only_stops(&entry.error.to_string())
            }
            ErWalkItem::Saved { saved, .. } => only_stops(&saved.kind.to_string()),
        };
        if !stop {
            return false;
        }
    }
    true
}

// Er saves the report of an `(Error, String)` under the error's type. `.er_save("film", "batman")` is no cause.
fn is_report(saved: &ErSaved) -> bool {
    saved.title.contains("::")
}

pub fn only_stops(report: &str) -> bool {
    if report.contains(CLOSE_FAILED) {
        return false;
    }

    let mut bottom: Option<(usize, bool)> = None;
    let mut starts_at = Some(0);

    for line in report.lines().filter(|line| !line.trim().is_empty()) {
        let (depth, cause) = match (marked(line), starts_at) {
            (Some(marked), _) => marked,
            (None, Some(depth)) => (depth, line.trim_start_matches([' ', '|'])),
            (None, None) => {
                bottom = bottom.map(|(depth, _)| (depth, false));
                continue;
            }
        };

        if let Some((above, stop)) = bottom
            && depth <= above
            && !stop
        {
            return false;
        }
        bottom = Some((depth, without_location(cause) == AktorStop::TEXT));
        starts_at = cause.ends_with(" [saved]").then_some(depth + 1);
    }

    bottom.is_some_and(|(_, stop)| stop)
}

fn marked(line: &str) -> Option<(usize, &str)> {
    let gutter = line.find(|next| next != ' ' && next != '|')?;
    let (lines, text) = line.split_at(gutter);

    if let Some(text) = text.strip_prefix("`- ") {
        return Some((gutter * 2 + 1, text));
    }
    let text = text.strip_prefix("- ").filter(|_| lines.ends_with('|'))?;
    Some(((gutter - 1) * 2 + 1, text))
}

fn without_location(cause: &str) -> &str {
    let Some((text, location)) = cause.rsplit_once(" @ ") else {
        return cause;
    };

    let mut numbers = location.rsplitn(3, ':');
    let ends_in_a_line = [numbers.next(), numbers.next()]
        .into_iter()
        .all(|number| number.is_some_and(|number| number.parse::<u32>().is_ok()));
    if ends_in_a_line { text } else { cause }
}
