/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::any::type_name;
use std::num::ParseIntError;
use std::str::FromStr;

/// Errors that can occur while parsing a string.
#[derive(Debug, thiserror::Error)]
pub enum ParserError {
    #[error("parse error: expected '{expected}' but got end of input")]
    UnexpectedEndOfInput { expected: &'static str },

    #[error("parse error: expected '{expected}' but got '{actual}'")]
    WrongToken {
        expected: &'static str,
        actual: String,
    },

    #[error("parse error: token '{actual}' is not a '{expected_type}'")]
    WrongTokenType {
        expected_type: &'static str,
        actual: String,
    },

    #[error("parse error: {error}: expected integer but got '{token}'")]
    NotAnInteger {
        token: String,
        #[source]
        error: ParseIntError,
    },
}

/// A simple parser, focused on providing an ergonomic API to consume lexemes and
/// to encourage useful errors.
///
/// At its simplest, a parser is an iterator over lexemes; it additionally provides
/// more advanced methods with which to (sometimes optionally) consume lexemes.
pub struct Parser<'a> {
    str: &'a str,
    delims: &'a [&'a str],
}

impl<'a> Parser<'a> {
    /// Create a new parser that uses the provided delimiters to to define
    /// lexical boundaries. Each delimiter is also a lexeme.
    pub fn new(str: &'a str, delims: &'a [&'a str]) -> Self {
        Self { str, delims }
    }

    /// Peek the next available lexeme, returning `None` if the the parser has
    /// reached the end of its input
    pub fn peek(&self) -> Option<&'a str> {
        self.split().map(|(token, _)| token)
    }

    /// Peek the next raw char (no trimming). Useful to detect a
    /// starting quote.
    pub fn peek_char(&self) -> Option<char> {
        self.str.chars().next()
    }

    /// Like `peek`, but return a parsing error if the parser has reached the
    /// end of its input.
    pub fn peek_or_err(&self, expected: &'static str) -> Result<&'a str, ParserError> {
        self.split()
            .map(|(token, _)| token)
            .ok_or(ParserError::UnexpectedEndOfInput { expected })
    }

    /// Returns an error if the next token is not `expected`. The token is consumed
    /// if it is `expected`.
    pub fn expect(&mut self, expected: &'static str) -> Result<(), ParserError> {
        let token = self.peek_or_err(expected)?;
        if token != expected {
            Err(ParserError::WrongToken {
                expected,
                actual: token.to_string(),
            })
        } else {
            let _ = self.next();
            Ok(())
        }
    }

    /// Returns the next token, or an error if the parser has reached the end of
    /// its input.
    pub fn next_or_err(&mut self, expected: &'static str) -> Result<&'a str, ParserError> {
        self.next()
            .ok_or(ParserError::UnexpectedEndOfInput { expected })
    }

    /// Try to parse the next token as a `T`. The token is consumed if on success.
    pub fn try_parse<T: FromStr>(&mut self) -> Result<T, ParserError> {
        let token = self.peek_or_err("a token")?;
        let result = token.parse().map_err(|_e| ParserError::WrongTokenType {
            expected_type: type_name::<T>(),
            actual: token.to_string(),
        });
        if result.is_ok() {
            let _ = self.next();
        }
        result
    }

    /// Returns true if the parser has reached the end of its input.
    pub fn is_empty(&self) -> bool {
        self.str.trim().is_empty()
    }

    fn split(&self) -> Option<(&'a str, &'a str)> {
        if self.str.is_empty() {
            return None;
        }

        match self
            .delims
            .iter()
            .enumerate()
            .flat_map(|(index, d)| self.str.find(d).map(|pos| (index, pos)))
            .min_by_key(|&(_, v)| v)
        {
            Some((index, 0)) => Some((self.delims[index], &self.str[self.delims[index].len()..])),
            Some((_, pos)) => Some((self.str[..pos].trim(), &self.str[pos..])),
            None => Some((self.str.trim(), "")),
        }
    }

    /// Parse a double-quoted string literal, returning the unescaped
    /// contents. Supports \" \\ \n \r \t escapes, and the \0, \' and
    /// \u{...} escapes that Rust's debug formatting also writes, so a
    /// label quoted with `{:?}` parses back unchanged. Leaves the rest of
    /// the input intact.
    pub fn parse_string_literal(&mut self) -> Result<String, ParserError> {
        let mut s = self.str;

        if !s.starts_with('"') {
            let tok = self.peek_or_err("\"")?;
            return Err(ParserError::WrongToken {
                expected: "\"",
                actual: tok.to_string(),
            });
        }

        // Skip the opening quote
        s = &s[1..];
        let mut out = String::new();
        let mut consumed = 1; // We already consumed the opening quote.

        let mut chars = s.chars();
        while let Some(c) = chars.next() {
            consumed += c.len_utf8();
            match c {
                '\\' => {
                    // Escape sequence.
                    if let Some(e) = chars.next() {
                        consumed += e.len_utf8();
                        match e {
                            '\\' => out.push('\\'),
                            '"' => out.push('"'),
                            'n' => out.push('\n'),
                            'r' => out.push('\r'),
                            't' => out.push('\t'),
                            '0' => out.push('\0'),
                            '\'' => out.push('\''),
                            'u' => {
                                // `\u{HEX}`: up to six hex digits naming a
                                // Unicode scalar value.
                                let rest = chars.as_str();
                                let escape = rest
                                    .strip_prefix('{')
                                    .and_then(|body| body.split_once('}'))
                                    .filter(|(hex, _)| {
                                        (1..=6).contains(&hex.len())
                                            && hex.chars().all(|c| c.is_ascii_hexdigit())
                                    })
                                    .and_then(|(hex, _)| {
                                        u32::from_str_radix(hex, 16)
                                            .ok()
                                            .and_then(char::from_u32)
                                            .map(|ch| (ch, hex.len() + 2))
                                    });
                                let Some((ch, len)) = escape else {
                                    return Err(ParserError::WrongToken {
                                        expected: "unicode escape \\u{HEX}",
                                        actual: rest.chars().take(10).collect(),
                                    });
                                };
                                out.push(ch);
                                consumed += len;
                                chars = rest[len..].chars();
                            }
                            other => {
                                // Pass through unknown escapes
                                // verbatim.
                                out.push('\\');
                                out.push(other);
                            }
                        }
                    } else {
                        return Err(ParserError::UnexpectedEndOfInput {
                            expected: "escape sequence",
                        });
                    }
                }
                '"' => {
                    // closing quote
                    self.str = &self.str[consumed..];
                    return Ok(out);
                }
                _ => out.push(c),
            }
        }

        Err(ParserError::UnexpectedEndOfInput {
            expected: "closing quote",
        })
    }
}

impl<'a> Iterator for Parser<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<Self::Item> {
        self.split().map(|(token, rest)| {
            self.str = rest;
            token
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_basic() {
        let mut p = Parser::new("foo,bar", &[","]);
        assert_eq!(p.next(), Some("foo"));
        assert_eq!(p.next(), Some(","));
        assert_eq!(p.peek(), Some("bar"));
        assert_eq!(p.next(), Some("bar"));
        assert_eq!(p.next(), None);
        assert_eq!(p.peek(), None);
    }
}
