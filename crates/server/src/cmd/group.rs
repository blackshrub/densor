//! What the servers of a group tell each other, and what they tell about it.
use super::List;
use super::admin::no_sub;
use crate::group;

pub const LIST: List = &[
    ("group", |c, _| Err(no_sub(c.cmd))),
    ("group|hear", group::hear),
    ("group|help", |c, _| {
        c.out.texts(&[
            "GROUP <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
            "INFO",
            "    Tell who leads the group, what this server has, and how far the others are.",
            "HELP",
            "    Print this help.",
        ]);
        Ok(())
    }),
    ("group|info", |c, _| {
        let l: Vec<String> = group::info().into_iter().map(|(k, v)| format!("{k}:{v}\r\n")).collect();
        c.out.verbatim("txt", l.concat().as_bytes());
        Ok(())
    }),
];
