//! The glob patterns of listings, translated to regular expressions.

use std::iter::Peekable;
use std::str::Chars;

use regex::Regex;

use super::error::{Error, Result};

/// The limit of GCS.
const MAX_BYTES: usize = 1024;

pub fn parse(glob: &str) -> Result<Regex> {
    let pattern = if glob.len() <= MAX_BYTES { translate(glob) } else { None };
    pattern.and_then(|p| Regex::new(&p).ok()).ok_or_else(|| Error::invalid("matchGlob is not valid"))
}

fn translate(glob: &str) -> Option<String> {
    let mut regex = String::from("(?s)^");
    let mut chars = glob.chars().peekable();
    let mut braces = 0;
    let mut at_boundary = true;
    while let Some(c) = chars.next() {
        let was_at_boundary = std::mem::replace(&mut at_boundary, c == '/');
        match c {
            '*' if chars.next_if_eq(&'*').is_some() => {
                if braces > 0 {
                    return None;
                }
                if was_at_boundary && chars.next_if_eq(&'/').is_some() {
                    // Also matches no directory at all.
                    regex.push_str("(?:.*/)?");
                    at_boundary = true;
                } else {
                    regex.push_str(".*");
                }
            }
            '*' => regex.push_str("[^/]*"),
            '?' => regex.push_str("[^/]"),
            '[' => class(&mut chars, &mut regex)?,
            '{' => {
                braces += 1;
                regex.push_str("(?:");
            }
            ',' if braces > 0 => regex.push('|'),
            '}' if braces > 0 => {
                braces -= 1;
                regex.push(')');
            }
            '/' if braces > 0 => return None,
            '\\' => literal(chars.next()?, &mut regex),
            c => literal(c, &mut regex),
        }
    }
    regex.push('$');
    (braces == 0).then_some(regex)
}

/// What follows a `[`, up to and including the `]`.
fn class(chars: &mut Peekable<Chars>, regex: &mut String) -> Option<()> {
    regex.push('[');
    if chars.next_if(|c| matches!(c, '!' | '^')).is_some() {
        regex.push_str("^/");
    }
    let mut is_empty = true;
    loop {
        match chars.next()? {
            ']' if is_empty => return None,
            ']' => break,
            '-' => regex.push('-'),
            '\\' => literal(chars.next()?, regex),
            c => literal(c, regex),
        }
        is_empty = false;
    }
    regex.push(']');
    Some(())
}

fn literal(c: char, regex: &mut String) {
    // Also covers what is special inside of classes only.
    regex.push_str(&regex::escape(c.encode_utf8(&mut [0; 4])));
}
