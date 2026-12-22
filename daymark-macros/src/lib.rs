#![forbid(unsafe_code)]

use proc_macro::Delimiter;
use proc_macro::Group;
use proc_macro::Ident;
use proc_macro::Literal;
use proc_macro::Spacing;
use proc_macro::Span;
use proc_macro::TokenStream;
use proc_macro::TokenTree;

type Error = (Span, String);

#[derive(Default)]
struct Object(Vec<(String, Node)>);

enum Node {
    Leaf(Ident),
    Object(Object),
    Array(Vec<Node>),
}

impl Object {
    fn insert(&mut self, path: &[String], value: Node, span: Span) -> Result<(), Error> {
        let mut object = self;
        for (index, key) in path.iter().enumerate() {
            let existing = object.0.iter().position(|(name, _)| name == key);
            if index + 1 == path.len() {
                if existing.is_some() {
                    return Err((
                        span,
                        format!("duplicate daymark field '{}'", path.join(".")),
                    ));
                }
                object.0.push((key.clone(), value));
                return Ok(());
            }
            let slot = match existing {
                Some(i) => &mut object.0[i].1,
                None => {
                    object.0.push((key.clone(), Node::Object(Self::default())));
                    &mut object.0.last_mut().unwrap().1
                }
            };
            let Node::Object(next) = slot else {
                return Err((
                    span,
                    format!("daymark field '{}' conflicts with a value", path.join(".")),
                ));
            };
            object = next;
        }
        unreachable!()
    }
}

impl Node {
    fn tokens(self) -> TokenTree {
        match self {
            Self::Leaf(id) => TokenTree::Ident(id),
            Self::Object(object) => {
                let mut fields = TokenStream::new();
                for (key, node) in object.0 {
                    fields.extend([TokenTree::Literal(Literal::string(&key)), node.tokens()]);
                }
                Group::new(Delimiter::Brace, fields).into()
            }
            Self::Array(items) => Group::new(
                Delimiter::Bracket,
                items.into_iter().map(Self::tokens).collect(),
            )
            .into(),
        }
    }
}

struct Parser {
    bindings: TokenStream,
    index: usize,
}

impl Parser {
    fn object(&mut self, tokens: &[TokenTree], separator: char) -> Result<Node, Error> {
        let mut fields = Object::default();
        for item in split_items(tokens) {
            let span = item.first().map_or_else(Span::call_site, TokenTree::span);
            let (key, value) = match assignment(item, separator) {
                Some(at) => (&item[..at], &item[at + 1..]),
                None if matches!(item, [TokenTree::Ident(_)]) => (item, item),
                None => {
                    return Err((
                        span,
                        format!("expected 'key {separator} value' or a field identifier"),
                    ));
                }
            };
            let path = key_path(key).ok_or_else(|| {
                (
                    span,
                    "expected an identifier, dotted key or string literal".into(),
                )
            })?;
            if value.is_empty() {
                return Err((span, "missing daymark field value".into()));
            }
            fields.insert(&path, self.value(value)?, span)?;
        }
        Ok(Node::Object(fields))
    }

    fn value(&mut self, tokens: &[TokenTree]) -> Result<Node, Error> {
        if let [TokenTree::Group(group)] = tokens {
            let inner: Vec<_> = group.stream().into_iter().collect();
            if !inner.iter().any(|t| punct(t, ';')) {
                match group.delimiter() {
                    Delimiter::Brace
                        if inner.is_empty()
                            || split_items(&inner).iter().any(|part| {
                                assignment(part, ':')
                                    .is_some_and(|i| key_path(&part[..i]).is_some())
                            }) =>
                    {
                        return self.object(&inner, ':');
                    }
                    Delimiter::Bracket => {
                        let mut elems = Vec::new();
                        for part in split_items(&inner) {
                            if part.is_empty() {
                                return Err((group.span(), "missing daymark array element".into()));
                            }
                            elems.push(self.value(part)?);
                        }
                        return Ok(Node::Array(elems));
                    }
                    _ => {}
                }
            }
        }
        let id = Ident::new(&format!("__daymark_{}", self.index), Span::mixed_site());
        self.index += 1;
        let mut binding = TokenStream::from(TokenTree::Ident(id.clone()));
        binding.extend(tokens.iter().cloned());
        self.bindings.extend([TokenTree::Group(Group::new(
            Delimiter::Parenthesis,
            binding,
        ))]);
        Ok(Node::Leaf(id))
    }
}

fn key_path(tokens: &[TokenTree]) -> Option<Vec<String>> {
    if let [TokenTree::Literal(lit)] = tokens {
        return Some(vec![decode_utf8_str_literal(&lit.to_string())?]);
    }
    if tokens.len().is_multiple_of(2) {
        return None;
    }
    let mut path = Vec::new();
    for chunk in tokens.chunks(2) {
        let TokenTree::Ident(ident) = &chunk[0] else {
            return None;
        };
        if chunk.get(1).is_some_and(|t| !punct(t, '.')) {
            return None;
        }
        let key = ident.to_string();
        path.push(key.strip_prefix("r#").unwrap_or(&key).to_owned());
    }
    Some(path)
}

fn punct(token: &TokenTree, ch: char) -> bool {
    matches!(token, TokenTree::Punct(p) if p.as_char() == ch)
}

fn assignment(tokens: &[TokenTree], separator: char) -> Option<usize> {
    let mut iter = tokens.iter().enumerate().peekable();
    while let Some((i, token)) = iter.next() {
        if !punct(token, separator) {
            continue;
        }
        if separator == ':'
            && matches!(token, TokenTree::Punct(p) if p.spacing() == Spacing::Joint)
            && iter.next_if(|(_, next)| punct(next, ':')).is_some()
        {
            continue;
        }
        return Some(i);
    }
    None
}

fn split_items(tokens: &[TokenTree]) -> Vec<&[TokenTree]> {
    let mut items = Vec::new();
    let mut start = 0;
    let mut depth = 0;
    for (i, token) in tokens.iter().enumerate() {
        if punct(token, '<')
            && (depth > 0
                || i == start
                || matches!(&tokens[i - 1], TokenTree::Punct(p) if !matches!(p.as_char(), '.' | '?' | '>' | '<')))
        {
            depth += 1;
        } else if depth > 0 && punct(token, '>') && !punct(&tokens[i - 1], '-') {
            depth -= 1;
        } else if depth == 0 && punct(token, ',') {
            items.push(&tokens[start..i]);
            start = i + 1;
        }
    }
    if start < tokens.len() {
        items.push(&tokens[start..]);
    }
    items
}

#[proc_macro]
pub fn __fields(input: TokenStream) -> TokenStream {
    let mut input = input.into_iter();
    let Some(TokenTree::Group(callback)) = input.next() else {
        unreachable!()
    };
    let mut args = TokenStream::from(input.next().unwrap());
    let mut parser = Parser {
        bindings: TokenStream::new(),
        index: 0,
    };
    let fields = match parser.object(&input.collect::<Vec<_>>(), '=') {
        Ok(fields) => fields,
        Err((span, message)) => {
            let mut error = TokenStream::new();
            for mut token in format!("::core::compile_error!({message:?})")
                .parse::<TokenStream>()
                .unwrap()
            {
                token.set_span(span);
                error.extend([token]);
            }
            return error;
        }
    };
    args.extend([
        TokenTree::Group(Group::new(Delimiter::Bracket, parser.bindings)),
        fields.tokens(),
    ]);
    let mut out = callback.stream();
    out.extend([TokenTree::Group(Group::new(Delimiter::Parenthesis, args))]);
    out
}

fn is_regular_str_literal(repr: &str) -> bool {
    let b = repr.as_bytes();
    b.len() >= 2 && b[0] == b'"' && b[b.len() - 1] == b'"'
}

fn is_raw_utf8_str_literal(repr: &str) -> bool {
    let b = repr.as_bytes();
    if b.len() < 3 || b[0] != b'r' {
        return false;
    }
    let hashes = b[1..].iter().take_while(|&&c| c == b'#').count();
    b.len() >= hashes * 2 + 3
        && b[1 + hashes] == b'"'
        && b[b.len() - hashes - 1] == b'"'
        && b[b.len() - hashes..].iter().all(|&c| c == b'#')
}

fn decode_utf8_str_literal(repr: &str) -> Option<String> {
    if is_raw_utf8_str_literal(repr) {
        let hashes = repr.as_bytes()[1..]
            .iter()
            .take_while(|&&c| c == b'#')
            .count();
        return Some(repr[2 + hashes..repr.len() - 1 - hashes].to_owned());
    }
    if !is_regular_str_literal(repr) {
        return None;
    }
    let inner = &repr[1..repr.len() - 1];
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        match chars.next()? {
            'n' => out.push('\n'),
            'r' => out.push('\r'),
            't' => out.push('\t'),
            '\\' => out.push('\\'),
            '\'' => out.push('\''),
            '"' => out.push('"'),
            '0' => out.push('\0'),
            '\r' | '\n' => {
                while matches!(chars.peek(), Some(' ' | '\t' | '\n' | '\r')) {
                    chars.next();
                }
            }
            'x' => {
                let hi = hex_val(chars.next()? as u8)?;
                let lo = hex_val(chars.next()? as u8)?;
                out.push(((hi << 4) | lo) as char);
            }
            'u' => {
                if chars.next() != Some('{') {
                    return None;
                }
                let mut code: u32 = 0;
                for c in chars.by_ref() {
                    if c == '}' {
                        break;
                    }
                    if c != '_' {
                        code = code
                            .checked_mul(16)?
                            .checked_add(u32::from(hex_val(c as u8)?))?;
                    }
                }
                out.push(char::from_u32(code)?);
            }
            other => out.push(other),
        }
    }
    Some(out)
}

const fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}
