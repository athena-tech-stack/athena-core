//! Parse the shell subset whose effects can be composed without evaluation.
//! Words retain quote/adjacency information until redirects have been removed
//! from argv. Expansions, control structures, and unsupported operators raise
//! the whole invocation to the confirmation-required tier.

use std::{iter::Peekable, str::CharIndices};

use super::{merge, ToolMutationTier};

pub(super) struct Parsed {
    pub commands: Vec<Vec<String>>,
    pub effect: ToolMutationTier,
}

struct Word {
    text: String,
    end: usize,
    io_number: bool,
}

#[derive(Clone, Copy)]
enum Separator {
    Newline,
    Terminator,
    Join,
}

#[derive(Clone, Copy)]
enum Redirect {
    Read,
    Write,
    ReadWrite,
    Duplicate,
}

enum Token {
    Word(Word),
    Separator(Separator),
    Redirect(Redirect),
}

pub(super) fn parse(command: &str) -> Option<Parsed> {
    let (tokens, opaque) = tokenize(command)?;
    let mut parsed = Parsed {
        commands: Vec::new(),
        effect: if opaque {
            ToolMutationTier::Destructive
        } else {
            ToolMutationTier::ReadOnly
        },
    };
    let mut argv = Vec::new();
    let mut required = false;
    let mut tokens = tokens.into_iter().peekable();
    while let Some(token) = tokens.next() {
        match token {
            Token::Word(word) => argv.push(word.text),
            Token::Redirect(kind) => {
                let Some(Token::Word(target)) = tokens.next() else {
                    parsed.effect = ToolMutationTier::Destructive;
                    continue;
                };
                let effect = match kind {
                    Redirect::Read => ToolMutationTier::ReadOnly,
                    Redirect::Write if target.text == "/dev/null" => ToolMutationTier::ReadOnly,
                    Redirect::Duplicate if is_descriptor(&target.text) => {
                        ToolMutationTier::ReadOnly
                    }
                    _ => ToolMutationTier::Mutating,
                };
                parsed.effect = merge(parsed.effect, effect);
            }
            Token::Separator(separator) => {
                let had_command = !argv.is_empty();
                if had_command {
                    parsed.commands.push(std::mem::take(&mut argv));
                }
                match separator {
                    Separator::Newline if !had_command => {}
                    Separator::Newline | Separator::Terminator if had_command => required = false,
                    Separator::Join if had_command => required = true,
                    _ => parsed.effect = ToolMutationTier::Destructive,
                }
            }
        }
    }
    if !argv.is_empty() {
        parsed.commands.push(argv);
    } else if required {
        parsed.effect = ToolMutationTier::Destructive;
    }
    Some(parsed)
}

fn is_descriptor(target: &str) -> bool {
    target == "-"
        || (!target.trim_end_matches('-').is_empty()
            && target
                .strip_suffix('-')
                .unwrap_or(target)
                .bytes()
                .all(|c| c.is_ascii_digit()))
}

fn tokenize(command: &str) -> Option<(Vec<Token>, bool)> {
    let mut chars = command.char_indices().peekable();
    let mut tokens = Vec::new();
    let mut opaque = false;
    while let Some(&(offset, character)) = chars.peek() {
        match character {
            ' ' | '\t' => {
                chars.next();
            }
            '#' => {
                // At a word boundary, an unquoted # starts a shell comment.
                while chars.peek().is_some_and(|(_, c)| *c != '\n') {
                    chars.next();
                }
            }
            '\n' | ';' => {
                chars.next();
                tokens.push(Token::Separator(if character == '\n' {
                    Separator::Newline
                } else {
                    Separator::Terminator
                }));
            }
            '|' | '&' if !(character == '&' && command[offset..].starts_with("&>")) => {
                chars.next();
                if take(&mut chars, character) {
                    // && and || have the same effect composition as a pipe.
                } else if character == '&' || take(&mut chars, '&') {
                    opaque = true;
                }
                tokens.push(Token::Separator(Separator::Join));
            }
            '<' | '>' | '&' => {
                // An adjacent unquoted number is a descriptor, not an argv
                // operand. Quoted digits and whitespace-separated digits are
                // ordinary words.
                if matches!(tokens.last(), Some(Token::Word(word)) if word.io_number && word.end == offset)
                {
                    tokens.pop();
                }
                chars.next();
                let kind = match character {
                    '&' => {
                        take(&mut chars, '>');
                        take(&mut chars, '>');
                        Redirect::Write
                    }
                    '<' if take(&mut chars, '<') => {
                        // Here-documents/strings may evaluate their body.
                        opaque = true;
                        take(&mut chars, '<');
                        Redirect::Read
                    }
                    '<' if take(&mut chars, '>') => Redirect::ReadWrite,
                    '<' if take(&mut chars, '&') => Redirect::Duplicate,
                    '<' => Redirect::Read,
                    '>' if take(&mut chars, '&') => Redirect::Duplicate,
                    _ => {
                        if !take(&mut chars, '>') {
                            take(&mut chars, '|');
                        }
                        Redirect::Write
                    }
                };
                tokens.push(Token::Redirect(kind));
            }
            '(' | ')' => {
                chars.next();
                opaque = true;
            }
            _ => tokens.push(Token::Word(read_word(&mut chars, &mut opaque)?)),
        }
    }
    Some((tokens, opaque))
}

fn take(chars: &mut Peekable<CharIndices<'_>>, expected: char) -> bool {
    chars
        .next_if(|(_, character)| *character == expected)
        .is_some()
}

fn read_word(chars: &mut Peekable<CharIndices<'_>>, opaque: &mut bool) -> Option<Word> {
    #[derive(PartialEq)]
    enum Quote {
        None,
        Single,
        Double,
    }

    let mut quote = Quote::None;
    let mut text = String::new();
    let mut literal = true;
    let mut end = 0;
    while let Some(&(offset, character)) = chars.peek() {
        if quote == Quote::None
            && matches!(
                character,
                ' ' | '\t' | '\n' | ';' | '&' | '|' | '<' | '>' | '(' | ')'
            )
        {
            break;
        }
        chars.next();
        end = offset + character.len_utf8();
        match quote {
            Quote::Single => {
                if character == '\'' {
                    quote = Quote::None;
                } else {
                    text.push(character);
                }
            }
            Quote::Double => match character {
                '"' => quote = Quote::None,
                '\\' => {
                    let (offset, escaped) = chars.next()?;
                    end = offset + escaped.len_utf8();
                    match escaped {
                        '$' | '`' | '"' | '\\' => text.push(escaped),
                        '\n' => {}
                        _ => {
                            text.push('\\');
                            text.push(escaped);
                        }
                    }
                }
                _ => {
                    if matches!(character, '$' | '`') {
                        *opaque = true;
                    }
                    text.push(character);
                }
            },
            Quote::None => match character {
                '\'' => {
                    literal = false;
                    quote = Quote::Single;
                }
                '"' => {
                    literal = false;
                    quote = Quote::Double;
                }
                '\\' => {
                    literal = false;
                    let (offset, escaped) = chars.next()?;
                    end = offset + escaped.len_utf8();
                    if escaped != '\n' {
                        text.push(escaped);
                    }
                }
                _ => {
                    // Unquoted shell expansions can turn data into options
                    // (find . -del* -> find . -delete). Zsh also has extended
                    // glob and equals expansions. Only literal argv is proof
                    // that command-specific read rules apply.
                    if matches!(
                        character,
                        '$' | '`' | '{' | '}' | '*' | '?' | '[' | ']' | '~' | '^' | '#'
                    ) || (character == '=' && text.is_empty())
                    {
                        *opaque = true;
                    }
                    text.push(character);
                }
            },
        }
    }
    if quote != Quote::None {
        return None;
    }
    let io_number = literal && !text.is_empty() && text.bytes().all(|c| c.is_ascii_digit());
    Some(Word {
        text,
        end,
        io_number,
    })
}

pub(super) fn is_control_word(command: &str) -> bool {
    matches!(
        command,
        "!" | "case"
            | "do"
            | "done"
            | "elif"
            | "else"
            | "esac"
            | "fi"
            | "for"
            | "function"
            | "if"
            | "in"
            | "select"
            | "then"
            | "time"
            | "until"
            | "while"
    ) || command.contains('=')
}
