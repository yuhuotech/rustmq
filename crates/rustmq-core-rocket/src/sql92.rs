//! Recursive-descent SQL92 boolean expression parser & evaluator for RocketMQ message filtering,
//! plus standard RocketMQ Tag filter matching (`*` or `TAGA || TAGB`).

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use dashmap::DashMap;
use rustmq_common::{Result, RustMqError};

/// Evaluates a standard RocketMQ Tag expression (`*` or `TagA || TagB`) against a message tag.
/// Matches `CompiledFilter` semantics: empty expressions, `"||"`, or any `"*"` branch match all.
pub fn match_tag_expression(expr: &str, msg_tag: Option<&str>) -> bool {
    let trimmed = expr.trim();
    if trimmed.is_empty() || trimmed == "*" {
        return true;
    }
    let mut has_concrete_branch = false;
    let mut matched = false;
    for part in trimmed.split("||") {
        let branch = part.trim();
        if branch == "*" {
            return true;
        }
        if !branch.is_empty() {
            has_concrete_branch = true;
            if let Some(tag) = msg_tag
                && !tag.is_empty()
                && branch == tag
            {
                matched = true;
            }
        }
    }
    if !has_concrete_branch {
        return true;
    }
    matched
}

const MAX_SQL92_INPUT_LEN: usize = 16 * 1024;
const MAX_SQL92_TOKENS: usize = 2048;
const MAX_SQL92_DEPTH: usize = 64;
const MAX_SQL92_CACHE_ENTRIES: usize = 4096;

static SQL92_CACHE: OnceLock<DashMap<String, Arc<Sql92Expr>>> = OnceLock::new();

/// Compiled SQL92 boolean expression AST.
#[derive(Debug, Clone, PartialEq)]
pub struct Sql92Expr {
    root: BoolExpr,
}

impl Sql92Expr {
    /// Parses (or retrieves from a bounded AST cache) a SQL92 boolean filter expression.
    pub fn parse_cached(input: &str) -> Result<Arc<Self>> {
        let cache = SQL92_CACHE.get_or_init(DashMap::new);
        if let Some(hit) = cache.get(input) {
            return Ok(Arc::clone(hit.value()));
        }
        let parsed = Arc::new(Self::parse(input)?);
        if cache.len() >= MAX_SQL92_CACHE_ENTRIES {
            cache.clear();
        }
        cache.insert(input.to_owned(), Arc::clone(&parsed));
        Ok(parsed)
    }

    /// Parses a SQL92 boolean filter expression, failing fast on invalid syntax or resource limits.
    pub fn parse(input: &str) -> Result<Self> {
        if input.len() > MAX_SQL92_INPUT_LEN {
            return Err(RustMqError::Protocol(format!(
                "SQL92 filter expression length {} exceeds limit {MAX_SQL92_INPUT_LEN}",
                input.len()
            )));
        }
        let tokens = tokenize(input)?;
        if tokens.is_empty() {
            return Err(RustMqError::Protocol(
                "SQL92 filter expression cannot be empty".into(),
            ));
        }
        let mut parser = Parser {
            tokens,
            pos: 0,
            depth: 0,
        };
        let root = parser.parse_or()?;
        if parser.pos < parser.tokens.len() {
            return Err(RustMqError::Protocol(format!(
                "unexpected trailing token {:?} in SQL92 expression",
                parser.tokens[parser.pos]
            )));
        }
        Ok(Self { root })
    }

    /// Evaluates the expression against message properties (standard SQL92 3-valued logic;
    /// only `TriBool::True` matches).
    pub fn evaluate(&self, props: &BTreeMap<String, String>) -> bool {
        eval_bool(&self.root, props) == TriBool::True
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TriBool {
    True,
    False,
    Unknown,
}

impl TriBool {
    fn not(self) -> Self {
        match self {
            Self::True => Self::False,
            Self::False => Self::True,
            Self::Unknown => Self::Unknown,
        }
    }

    fn and(self, rhs: Self) -> Self {
        match (self, rhs) {
            (Self::False, _) | (_, Self::False) => Self::False,
            (Self::True, Self::True) => Self::True,
            _ => Self::Unknown,
        }
    }

    fn or(self, rhs: Self) -> Self {
        match (self, rhs) {
            (Self::True, _) | (_, Self::True) => Self::True,
            (Self::False, Self::False) => Self::False,
            _ => Self::Unknown,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum BoolExpr {
    Literal(bool),
    Not(Box<BoolExpr>),
    And(Box<BoolExpr>, Box<BoolExpr>),
    Or(Box<BoolExpr>, Box<BoolExpr>),
    Compare {
        left: ValueExpr,
        op: CompOp,
        right: ValueExpr,
    },
    Between {
        expr: ValueExpr,
        low: ValueExpr,
        high: ValueExpr,
        negated: bool,
    },
    InList {
        expr: ValueExpr,
        list: Vec<ValueExpr>,
        negated: bool,
    },
    IsNull {
        expr: ValueExpr,
        negated: bool,
    },
    /// Bare boolean property identifier (e.g. `isVip` or `NOT isVip`).
    BoolIdent(String),
}

#[derive(Debug, Clone, PartialEq)]
enum ValueExpr {
    Ident(String),
    Str(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    Null,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CompOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    And,
    Or,
    Not,
    Between,
    In,
    Is,
    Null,
    True,
    False,
    LParen,
    RParen,
    Comma,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Ident(String),
    Str(String),
    Int(i64),
    Float(f64),
}

fn tokenize(input: &str) -> Result<Vec<Token>> {
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;
    let mut tokens = Vec::new();

    while i < chars.len() {
        if tokens.len() >= MAX_SQL92_TOKENS {
            return Err(RustMqError::Protocol(format!(
                "SQL92 filter expression exceeds maximum token count ({MAX_SQL92_TOKENS})"
            )));
        }
        let ch = chars[i];
        if ch.is_whitespace() {
            i += 1;
            continue;
        }
        match ch {
            '(' => {
                tokens.push(Token::LParen);
                i += 1;
            }
            ')' => {
                tokens.push(Token::RParen);
                i += 1;
            }
            ',' => {
                tokens.push(Token::Comma);
                i += 1;
            }
            '=' => {
                tokens.push(Token::Eq);
                i += 1;
            }
            '!' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Ne);
                    i += 2;
                } else {
                    return Err(RustMqError::Protocol(format!(
                        "unexpected '!' at position {i} in SQL92 expression"
                    )));
                }
            }
            '<' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Le);
                    i += 2;
                } else if i + 1 < chars.len() && chars[i + 1] == '>' {
                    tokens.push(Token::Ne);
                    i += 2;
                } else {
                    tokens.push(Token::Lt);
                    i += 1;
                }
            }
            '>' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Ge);
                    i += 2;
                } else {
                    tokens.push(Token::Gt);
                    i += 1;
                }
            }
            '\'' => {
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < chars.len() {
                    if chars[i] == '\'' {
                        if i + 1 < chars.len() && chars[i + 1] == '\'' {
                            s.push('\'');
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        s.push(chars[i]);
                        i += 1;
                    }
                }
                if !closed {
                    return Err(RustMqError::Protocol(
                        "unterminated string literal in SQL92 expression".into(),
                    ));
                }
                tokens.push(Token::Str(s));
            }
            '"' => {
                i += 1;
                let mut ident = String::new();
                let mut closed = false;
                while i < chars.len() {
                    if chars[i] == '"' {
                        if i + 1 < chars.len() && chars[i + 1] == '"' {
                            ident.push('"');
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        ident.push(chars[i]);
                        i += 1;
                    }
                }
                if !closed || ident.is_empty() {
                    return Err(RustMqError::Protocol(
                        "unterminated or empty quoted identifier in SQL92 expression".into(),
                    ));
                }
                tokens.push(Token::Ident(ident));
            }
            c if c.is_ascii_digit()
                || ((c == '-' || c == '+')
                    && i + 1 < chars.len()
                    && chars[i + 1].is_ascii_digit()) =>
            {
                let start = i;
                if c == '-' || c == '+' {
                    i += 1;
                }
                let mut is_float = false;
                while i < chars.len() && chars[i].is_ascii_digit() {
                    i += 1;
                }
                if i < chars.len() && chars[i] == '.' {
                    is_float = true;
                    i += 1;
                    let frac_start = i;
                    while i < chars.len() && chars[i].is_ascii_digit() {
                        i += 1;
                    }
                    if i == frac_start {
                        return Err(RustMqError::Protocol(
                            "malformed float literal in SQL92 expression".into(),
                        ));
                    }
                }
                if i < chars.len() && (chars[i] == 'e' || chars[i] == 'E') {
                    is_float = true;
                    i += 1;
                    if i < chars.len() && (chars[i] == '+' || chars[i] == '-') {
                        i += 1;
                    }
                    let exp_start = i;
                    while i < chars.len() && chars[i].is_ascii_digit() {
                        i += 1;
                    }
                    if i == exp_start {
                        return Err(RustMqError::Protocol(
                            "malformed exponent in SQL92 float literal".into(),
                        ));
                    }
                }
                let raw: String = chars[start..i].iter().collect();
                if is_float {
                    let v: f64 = raw.parse().map_err(|e| {
                        RustMqError::Protocol(format!("invalid float '{raw}': {e}"))
                    })?;
                    if !v.is_finite() {
                        return Err(RustMqError::Protocol(format!(
                            "non-finite float literal '{raw}' in SQL92 expression"
                        )));
                    }
                    tokens.push(Token::Float(v));
                } else {
                    let v: i64 = raw.parse().map_err(|e| {
                        RustMqError::Protocol(format!("invalid integer '{raw}': {e}"))
                    })?;
                    tokens.push(Token::Int(v));
                }
            }
            c if c.is_ascii_alphabetic() || c == '_' || c == '$' => {
                let start = i;
                while i < chars.len()
                    && (chars[i].is_ascii_alphanumeric()
                        || chars[i] == '_'
                        || chars[i] == '$'
                        || chars[i] == '.')
                {
                    i += 1;
                }
                let word: String = chars[start..i].iter().collect();
                let tok = match word.to_ascii_uppercase().as_str() {
                    "AND" => Token::And,
                    "OR" => Token::Or,
                    "NOT" => Token::Not,
                    "BETWEEN" => Token::Between,
                    "IN" => Token::In,
                    "IS" => Token::Is,
                    "NULL" => Token::Null,
                    "TRUE" => Token::True,
                    "FALSE" => Token::False,
                    _ => Token::Ident(word),
                };
                tokens.push(tok);
            }
            other => {
                return Err(RustMqError::Protocol(format!(
                    "unexpected character '{other}' at position {i} in SQL92 expression"
                )));
            }
        }
    }

    Ok(tokens)
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
    depth: usize,
}

impl Parser {
    fn enter_depth(&mut self) -> Result<()> {
        self.depth += 1;
        if self.depth > MAX_SQL92_DEPTH {
            return Err(RustMqError::Protocol(format!(
                "SQL92 expression exceeds maximum nesting depth ({MAX_SQL92_DEPTH})"
            )));
        }
        Ok(())
    }

    fn exit_depth(&mut self) {
        self.depth = self.depth.saturating_sub(1);
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<Token> {
        if self.pos < self.tokens.len() {
            let tok = self.tokens[self.pos].clone();
            self.pos += 1;
            Some(tok)
        } else {
            None
        }
    }

    fn parse_or(&mut self) -> Result<BoolExpr> {
        let mut left = self.parse_and()?;
        while matches!(self.peek(), Some(Token::Or)) {
            self.next();
            let right = self.parse_and()?;
            left = BoolExpr::Or(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<BoolExpr> {
        let mut left = self.parse_not()?;
        while matches!(self.peek(), Some(Token::And)) {
            self.next();
            let right = self.parse_not()?;
            left = BoolExpr::And(Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    fn parse_not(&mut self) -> Result<BoolExpr> {
        if matches!(self.peek(), Some(Token::Not)) {
            self.next();
            self.enter_depth()?;
            let inner = self.parse_not();
            self.exit_depth();
            return Ok(BoolExpr::Not(Box::new(inner?)));
        }
        self.parse_primary()
    }

    fn is_parenthesized_value_predicate(&self) -> bool {
        let mut idx = self.pos;
        let mut parens = 0usize;
        while matches!(self.tokens.get(idx), Some(Token::LParen)) {
            parens += 1;
            idx += 1;
        }
        if parens == 0 {
            return false;
        }
        if !matches!(
            self.tokens.get(idx),
            Some(
                Token::Ident(_)
                    | Token::Str(_)
                    | Token::Int(_)
                    | Token::Float(_)
                    | Token::True
                    | Token::False
                    | Token::Null
            )
        ) {
            return false;
        }
        idx += 1;
        for _ in 0..parens {
            if !matches!(self.tokens.get(idx), Some(Token::RParen)) {
                return false;
            }
            idx += 1;
        }
        matches!(
            self.tokens.get(idx),
            Some(
                Token::Eq
                    | Token::Ne
                    | Token::Lt
                    | Token::Le
                    | Token::Gt
                    | Token::Ge
                    | Token::Is
                    | Token::Between
                    | Token::In
                    | Token::Not
            )
        )
    }

    fn parse_primary(&mut self) -> Result<BoolExpr> {
        if matches!(self.peek(), Some(Token::LParen)) && !self.is_parenthesized_value_predicate() {
            self.next();
            self.enter_depth()?;
            let inner = self.parse_or();
            self.exit_depth();
            let inner = inner?;
            if !matches!(self.next(), Some(Token::RParen)) {
                return Err(RustMqError::Protocol(
                    "missing closing ')' in SQL92 expression".into(),
                ));
            }
            return Ok(inner);
        }

        let left = self.parse_value()?;
        self.parse_predicate_tail(left)
    }

    fn parse_predicate_tail(&mut self, left: ValueExpr) -> Result<BoolExpr> {
        match self.peek() {
            Some(Token::Eq) => {
                self.next();
                let right = self.parse_value()?;
                Ok(BoolExpr::Compare {
                    left,
                    op: CompOp::Eq,
                    right,
                })
            }
            Some(Token::Ne) => {
                self.next();
                let right = self.parse_value()?;
                Ok(BoolExpr::Compare {
                    left,
                    op: CompOp::Ne,
                    right,
                })
            }
            Some(Token::Lt) => {
                self.next();
                let right = self.parse_value()?;
                Ok(BoolExpr::Compare {
                    left,
                    op: CompOp::Lt,
                    right,
                })
            }
            Some(Token::Le) => {
                self.next();
                let right = self.parse_value()?;
                Ok(BoolExpr::Compare {
                    left,
                    op: CompOp::Le,
                    right,
                })
            }
            Some(Token::Gt) => {
                self.next();
                let right = self.parse_value()?;
                Ok(BoolExpr::Compare {
                    left,
                    op: CompOp::Gt,
                    right,
                })
            }
            Some(Token::Ge) => {
                self.next();
                let right = self.parse_value()?;
                Ok(BoolExpr::Compare {
                    left,
                    op: CompOp::Ge,
                    right,
                })
            }
            Some(Token::Is) => {
                self.next();
                let negated = if matches!(self.peek(), Some(Token::Not)) {
                    self.next();
                    true
                } else {
                    false
                };
                if !matches!(self.next(), Some(Token::Null)) {
                    return Err(RustMqError::Protocol(
                        "expected NULL after IS [NOT] in SQL92 expression".into(),
                    ));
                }
                Ok(BoolExpr::IsNull {
                    expr: left,
                    negated,
                })
            }
            Some(Token::Between) => {
                self.next();
                self.parse_between(left, false)
            }
            Some(Token::In) => {
                self.next();
                self.parse_in_list(left, false)
            }
            Some(Token::Not) => {
                self.next();
                match self.next() {
                    Some(Token::Between) => self.parse_between(left, true),
                    Some(Token::In) => self.parse_in_list(left, true),
                    other => Err(RustMqError::Protocol(format!(
                        "expected BETWEEN or IN after NOT, got {other:?}"
                    ))),
                }
            }
            _ => match left {
                ValueExpr::Bool(b) => Ok(BoolExpr::Literal(b)),
                ValueExpr::Ident(name) => Ok(BoolExpr::BoolIdent(name)),
                other => Err(RustMqError::Protocol(format!(
                    "expected comparison operator after {other:?} in SQL92 expression"
                ))),
            },
        }
    }

    fn parse_between(&mut self, expr: ValueExpr, negated: bool) -> Result<BoolExpr> {
        let low = self.parse_value()?;
        if !matches!(self.next(), Some(Token::And)) {
            return Err(RustMqError::Protocol(
                "expected AND in BETWEEN ... AND ... expression".into(),
            ));
        }
        let high = self.parse_value()?;
        Ok(BoolExpr::Between {
            expr,
            low,
            high,
            negated,
        })
    }

    fn parse_in_list(&mut self, expr: ValueExpr, negated: bool) -> Result<BoolExpr> {
        if !matches!(self.next(), Some(Token::LParen)) {
            return Err(RustMqError::Protocol(
                "expected '(' after IN in SQL92 expression".into(),
            ));
        }
        let mut list = Vec::new();
        loop {
            list.push(self.parse_value()?);
            match self.peek() {
                Some(Token::Comma) => {
                    self.next();
                }
                Some(Token::RParen) => {
                    self.next();
                    break;
                }
                other => {
                    return Err(RustMqError::Protocol(format!(
                        "expected ',' or ')' in IN list, got {other:?}"
                    )));
                }
            }
        }
        if list.is_empty() {
            return Err(RustMqError::Protocol(
                "IN (...) list cannot be empty in SQL92 expression".into(),
            ));
        }
        Ok(BoolExpr::InList {
            expr,
            list,
            negated,
        })
    }

    fn parse_value(&mut self) -> Result<ValueExpr> {
        if matches!(self.peek(), Some(Token::LParen)) {
            self.next();
            self.enter_depth()?;
            let inner = self.parse_value();
            self.exit_depth();
            let inner = inner?;
            if !matches!(self.next(), Some(Token::RParen)) {
                return Err(RustMqError::Protocol(
                    "missing closing ')' around SQL92 value expression".into(),
                ));
            }
            return Ok(inner);
        }
        match self.next() {
            Some(Token::Ident(s)) => Ok(ValueExpr::Ident(s)),
            Some(Token::Str(s)) => Ok(ValueExpr::Str(s)),
            Some(Token::Int(v)) => Ok(ValueExpr::Int(v)),
            Some(Token::Float(v)) => Ok(ValueExpr::Float(v)),
            Some(Token::True) => Ok(ValueExpr::Bool(true)),
            Some(Token::False) => Ok(ValueExpr::Bool(false)),
            Some(Token::Null) => Ok(ValueExpr::Null),
            other => Err(RustMqError::Protocol(format!(
                "expected value or identifier in SQL92 expression, got {other:?}"
            ))),
        }
    }
}

#[derive(Debug, Clone)]
enum RuntimeVal<'a> {
    Null,
    Prop(&'a str),
    Str(&'a str),
    Int(i64),
    Float(f64),
    Bool(bool),
}

fn eval_value<'a>(expr: &'a ValueExpr, props: &'a BTreeMap<String, String>) -> RuntimeVal<'a> {
    match expr {
        ValueExpr::Ident(name) => match props.get(name) {
            Some(v) => RuntimeVal::Prop(v.as_str()),
            None => RuntimeVal::Null,
        },
        ValueExpr::Str(s) => RuntimeVal::Str(s.as_str()),
        ValueExpr::Int(v) => RuntimeVal::Int(*v),
        ValueExpr::Float(v) => RuntimeVal::Float(*v),
        ValueExpr::Bool(b) => RuntimeVal::Bool(*b),
        ValueExpr::Null => RuntimeVal::Null,
    }
}

fn eval_bool(expr: &BoolExpr, props: &BTreeMap<String, String>) -> TriBool {
    match expr {
        BoolExpr::Literal(b) => {
            if *b {
                TriBool::True
            } else {
                TriBool::False
            }
        }
        BoolExpr::BoolIdent(name) => match props.get(name) {
            Some(v) if v.eq_ignore_ascii_case("true") => TriBool::True,
            Some(v) if v.eq_ignore_ascii_case("false") => TriBool::False,
            _ => TriBool::Unknown,
        },
        BoolExpr::Not(inner) => eval_bool(inner, props).not(),
        BoolExpr::And(l, r) => eval_bool(l, props).and(eval_bool(r, props)),
        BoolExpr::Or(l, r) => eval_bool(l, props).or(eval_bool(r, props)),
        BoolExpr::IsNull { expr, negated } => {
            let is_null = matches!(eval_value(expr, props), RuntimeVal::Null);
            let res = if *negated { !is_null } else { is_null };
            if res { TriBool::True } else { TriBool::False }
        }
        BoolExpr::Compare { left, op, right } => {
            let lv = eval_value(left, props);
            let rv = eval_value(right, props);
            compare_values(&lv, &rv, *op)
        }
        BoolExpr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let v = eval_value(expr, props);
            let lo = eval_value(low, props);
            let hi = eval_value(high, props);
            let ge_lo = compare_values(&v, &lo, CompOp::Ge);
            let le_hi = compare_values(&v, &hi, CompOp::Le);
            let within = ge_lo.and(le_hi);
            if *negated { within.not() } else { within }
        }
        BoolExpr::InList {
            expr,
            list,
            negated,
        } => {
            let v = eval_value(expr, props);
            if matches!(v, RuntimeVal::Null) {
                return TriBool::Unknown;
            }
            let mut acc = TriBool::False;
            for item in list {
                let iv = eval_value(item, props);
                acc = acc.or(compare_values(&v, &iv, CompOp::Eq));
                if acc == TriBool::True {
                    break;
                }
            }
            if *negated { acc.not() } else { acc }
        }
    }
}

fn compare_values(left: &RuntimeVal<'_>, right: &RuntimeVal<'_>, op: CompOp) -> TriBool {
    if matches!(left, RuntimeVal::Null) || matches!(right, RuntimeVal::Null) {
        return TriBool::Unknown;
    }

    // Check boolean comparisons first when either side is a boolean literal.
    if let (Some(lb), Some(rb)) = (as_bool_if_targeted(left, right), as_bool_if_targeted(right, left))
    {
        let matched = match op {
            CompOp::Eq => lb == rb,
            CompOp::Ne => lb != rb,
            _ => return TriBool::Unknown,
        };
        return if matched { TriBool::True } else { TriBool::False };
    }

    // Numeric comparison when either side is an Int/Float literal, OR when comparing two
    // property values that both parse cleanly as finite numbers (consistent across =, <>, <, <=, >, >=).
    let both_props_numeric = matches!(left, RuntimeVal::Prop(_))
        && matches!(right, RuntimeVal::Prop(_))
        && to_f64(left).is_some()
        && to_f64(right).is_some();
    let numeric_targeted = matches!(left, RuntimeVal::Int(_) | RuntimeVal::Float(_))
        || matches!(right, RuntimeVal::Int(_) | RuntimeVal::Float(_))
        || both_props_numeric;
    if numeric_targeted {
        let ord = match (to_int(left), to_int(right)) {
            (Some(li), Some(ri)) => Some(li.cmp(&ri)),
            _ => match (to_f64(left), to_f64(right)) {
                (Some(lf), Some(rf)) => lf.partial_cmp(&rf),
                _ => None,
            },
        };
        return match ord {
            Some(o) => apply_ordering(o, op),
            None => TriBool::Unknown,
        };
    }

    // String comparison
    match (as_str(left), as_str(right)) {
        (Some(ls), Some(rs)) => apply_ordering(ls.cmp(rs), op),
        _ => TriBool::Unknown,
    }
}

fn as_bool_if_targeted(val: &RuntimeVal<'_>, other: &RuntimeVal<'_>) -> Option<bool> {
    if !matches!(val, RuntimeVal::Bool(_)) && !matches!(other, RuntimeVal::Bool(_)) {
        return None;
    }
    match val {
        RuntimeVal::Bool(b) => Some(*b),
        RuntimeVal::Prop(s) | RuntimeVal::Str(s) => {
            if s.eq_ignore_ascii_case("true") {
                Some(true)
            } else if s.eq_ignore_ascii_case("false") {
                Some(false)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn to_int(val: &RuntimeVal<'_>) -> Option<i64> {
    match val {
        RuntimeVal::Int(i) => Some(*i),
        RuntimeVal::Prop(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn to_f64(val: &RuntimeVal<'_>) -> Option<f64> {
    match val {
        RuntimeVal::Int(i) => Some(*i as f64),
        RuntimeVal::Float(f) if f.is_finite() => Some(*f),
        RuntimeVal::Prop(s) => s.trim().parse::<f64>().ok().filter(|f| f.is_finite()),
        _ => None,
    }
}

fn as_str<'a>(val: &'a RuntimeVal<'a>) -> Option<&'a str> {
    match val {
        RuntimeVal::Prop(s) | RuntimeVal::Str(s) => Some(s),
        _ => None,
    }
}

fn apply_ordering(ord: Ordering, op: CompOp) -> TriBool {
    let matched = match op {
        CompOp::Eq => ord == Ordering::Equal,
        CompOp::Ne => ord != Ordering::Equal,
        CompOp::Lt => ord == Ordering::Less,
        CompOp::Le => ord != Ordering::Greater,
        CompOp::Gt => ord == Ordering::Greater,
        CompOp::Ge => ord != Ordering::Less,
    };
    if matched {
        TriBool::True
    } else {
        TriBool::False
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{Sql92Expr, match_tag_expression};

    fn sample_props() -> BTreeMap<String, String> {
        let mut p = BTreeMap::new();
        p.insert("TAGS".into(), "OrderCreated".into());
        p.insert("region".into(), "us-east".into());
        p.insert("amount".into(), "150".into());
        p.insert("score".into(), "98.5".into());
        p.insert("vip".into(), "true".into());
        p
    }

    #[test]
    fn tag_filter_matching() {
        assert!(match_tag_expression("*", Some("A")));
        assert!(match_tag_expression("*", None));
        assert!(match_tag_expression("TagA || TagB", Some("TagB")));
        assert!(!match_tag_expression("TagA || TagB", Some("TagC")));
        assert!(!match_tag_expression("TagA", None));
    }

    #[test]
    fn sql92_complex_expressions_evaluate_correctly() {
        let props = sample_props();

        let e1 = Sql92Expr::parse(
            "(region IN ('us-east', 'eu-west') AND amount BETWEEN 100 AND 200) AND score >= 98.5",
        )
        .unwrap();
        assert!(e1.evaluate(&props));

        let e2 = Sql92Expr::parse("NOT (amount < 100 OR region <> 'us-east') AND vip = TRUE")
            .unwrap();
        assert!(e2.evaluate(&props));

        let e3 = Sql92Expr::parse("missing_prop IS NULL AND region IS NOT NULL").unwrap();
        assert!(e3.evaluate(&props));

        let e4 = Sql92Expr::parse("amount NOT BETWEEN 10 AND 50 AND region NOT IN ('ap', 'cn')")
            .unwrap();
        assert!(e4.evaluate(&props));

        let e5 = Sql92Expr::parse("amount != 150 OR score < 90").unwrap();
        assert!(!e5.evaluate(&props));

        // Three-valued logic: NULL comparison is UNKNOWN, NOT UNKNOWN is UNKNOWN -> false
        let e6 = Sql92Expr::parse("NOT (missing_prop = 1)").unwrap();
        assert!(!e6.evaluate(&props));
        let e7 = Sql92Expr::parse("missing_prop = 1 OR amount = 150").unwrap();
        assert!(e7.evaluate(&props));
    }

    #[test]
    fn sql92_rejects_malformed_syntax_fail_fast() {
        assert!(Sql92Expr::parse("").is_err());
        assert!(Sql92Expr::parse("(a = 1").is_err());
        assert!(Sql92Expr::parse("a = 'unterminated").is_err());
        assert!(Sql92Expr::parse("a IN ()").is_err());
        assert!(Sql92Expr::parse("a BETWEEN 1 OR 2").is_err());
        assert!(Sql92Expr::parse("a = 1 GARBAGE").is_err());
        assert!(Sql92Expr::parse("a IS 123").is_err());
    }

    #[test]
    fn sql92_bounds_depth_and_handles_numeric_props_and_null_literal() {
        // 1) Deeply nested expression must fail fast rather than overflowing the stack.
        let deep = format!("{}a = 1{}", "(".repeat(200), ")".repeat(200));
        assert!(
            Sql92Expr::parse(&deep).is_err(),
            "excessive SQL92 nesting depth must return Err"
        );

        // 2) Two-property numeric ordering: "10" > "2" must evaluate true numerically.
        let mut props = BTreeMap::new();
        props.insert("a".into(), "10".into());
        props.insert("b".into(), "2".into());
        let cmp = Sql92Expr::parse("a > b").unwrap();
        assert!(
            cmp.evaluate(&props),
            "two numeric properties '10' > '2' must compare numerically"
        );

        // 3) NULL literal in value position parses cleanly and obeys 3-valued logic.
        let null_is_null = Sql92Expr::parse("NULL IS NULL").unwrap();
        assert!(null_is_null.evaluate(&props));
        let eq_null = Sql92Expr::parse("a = NULL").unwrap();
        assert!(!eq_null.evaluate(&props));
    }

    #[test]
    fn sql92_rejects_non_finite_unifies_numeric_eq_supports_paren_values_and_tag_wildcard() {
        // 1) Non-finite float literals and "inf"/"NaN" property strings must not compare as numbers.
        assert!(
            Sql92Expr::parse("a > 1e999").is_err(),
            "overflowing float literal 1e999 must fail parsing"
        );
        let mut props = BTreeMap::new();
        props.insert("code".into(), "inf".into());
        props.insert("nan_prop".into(), "NaN".into());
        props.insert("a".into(), "10".into());
        props.insert("b".into(), "10.0".into());
        assert!(
            !Sql92Expr::parse("code > 100").unwrap().evaluate(&props),
            "string property 'inf' must not evaluate > 100 as true"
        );
        assert!(
            !Sql92Expr::parse("nan_prop <> 1").unwrap().evaluate(&props),
            "string property 'NaN' must not coerce to float"
        );

        // 2) Two numeric properties must compare consistently across =, <>, >=, <=, BETWEEN.
        assert!(
            Sql92Expr::parse("a = b").unwrap().evaluate(&props),
            "a='10' and b='10.0' must satisfy a = b consistently with a >= b AND a <= b"
        );
        assert!(
            !Sql92Expr::parse("a <> b").unwrap().evaluate(&props),
            "a='10' and b='10.0' must not satisfy a <> b"
        );

        // 3) Parenthesized value expressions must parse and evaluate cleanly.
        assert!(Sql92Expr::parse("(a) = (10)").unwrap().evaluate(&props));
        assert!(
            Sql92Expr::parse("((a)) BETWEEN (5) AND (20)")
                .unwrap()
                .evaluate(&props)
        );
        assert!(
            Sql92Expr::parse("(a) IS NOT NULL AND (a) IN ((10), (20))")
                .unwrap()
                .evaluate(&props)
        );

        // 4) match_tag_expression must match CompiledFilter on wildcard/empty branches.
        assert!(match_tag_expression("TagA || *", Some("Other")));
        assert!(match_tag_expression("TagA || *", None));
        assert!(match_tag_expression("||", Some("Any")));
        assert!(match_tag_expression("||", None));
    }

    #[test]
    fn sql92_operators_escapes_quoted_idents_three_valued_logic_and_type_coercion() {
        let mut props = sample_props();
        props.insert("author".into(), "O'Reilly".into());
        props.insert("my-header".into(), "val-1".into());
        props.insert("q\"name".into(), "quoted".into());
        props.insert("neg".into(), "-42".into());
        props.insert("flag_false".into(), "false".into());
        props.insert("flag_other".into(), "maybe".into());

        // <= operator, escaped single quotes, quoted identifiers (including escaped double quotes),
        // signed integers & signed/scientific floats.
        assert!(Sql92Expr::parse("amount <= 150").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("amount <= 100").unwrap().evaluate(&props));
        assert!(
            Sql92Expr::parse("author = 'O''Reilly'")
                .unwrap()
                .evaluate(&props)
        );
        assert!(
            Sql92Expr::parse("\"my-header\" = 'val-1' AND \"q\"\"name\" = 'quoted'")
                .unwrap()
                .evaluate(&props)
        );
        assert!(
            Sql92Expr::parse("neg = -42 AND amount = +150 AND score <= +9.85e+1 AND score > 1.5e-1")
                .unwrap()
                .evaluate(&props)
        );

        // Bare boolean literals & bare boolean identifiers (true / false / invalid / missing).
        assert!(Sql92Expr::parse("TRUE").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("FALSE").unwrap().evaluate(&props));
        assert!(Sql92Expr::parse("NOT FALSE").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("NOT TRUE").unwrap().evaluate(&props));
        assert!(Sql92Expr::parse("vip").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("flag_false").unwrap().evaluate(&props));
        assert!(Sql92Expr::parse("NOT flag_false").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("flag_other").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("NOT flag_other").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("missing").unwrap().evaluate(&props));

        // Parenthesized NOT and parenthesized bare bool identifier exercise lookahead branches.
        assert!(Sql92Expr::parse("(NOT flag_false)").unwrap().evaluate(&props));
        assert!(Sql92Expr::parse("(vip)").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("((flag_false))").unwrap().evaluate(&props));

        // Boolean comparisons: =, !=, and ordering (< returns Unknown -> false),
        // plus incompatible types (string/int vs boolean, string vs number).
        assert!(Sql92Expr::parse("vip != FALSE").unwrap().evaluate(&props));
        assert!(Sql92Expr::parse("flag_false = FALSE").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("vip < TRUE").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("flag_other = TRUE").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("1 = TRUE").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("TRUE = 'abc'").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("'abc' = TRUE").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("'abc' < 10").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("TRUE < 10").unwrap().evaluate(&props));

        // Three-valued logic truth table for AND / OR / NOT / IN with NULL.
        assert!(!Sql92Expr::parse("NOT (amount = 150)").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("amount = 150 AND missing = 1").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("missing = 1 AND amount = 150").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("amount = 999 OR missing = 1").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("missing IN ('a', 'b')").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("missing NOT IN ('a', 'b')").unwrap().evaluate(&props));
        assert!(!Sql92Expr::parse("region NOT IN ('other', NULL)").unwrap().evaluate(&props));
        assert!(Sql92Expr::parse("region IN ('us-east', NULL)").unwrap().evaluate(&props));

        // String ordering operators.
        assert!(
            Sql92Expr::parse("region < 'z' AND region <= 'us-east' AND region > 'a'")
                .unwrap()
                .evaluate(&props)
        );
    }

    #[test]
    fn sql92_rejects_limits_and_all_malformed_lexer_and_parser_inputs() {
        // Length limit (> 16 KiB).
        let too_long = "a = 1 OR ".repeat(2_000);
        assert!(Sql92Expr::parse(&too_long).is_err());

        // Token count limit (> 2048 tokens while staying under 16 KiB).
        let too_many_tokens = format!("{}a = 1", "a = 1 OR ".repeat(600));
        assert!(too_many_tokens.len() < super::MAX_SQL92_INPUT_LEN);
        assert!(Sql92Expr::parse(&too_many_tokens).is_err());

        // Deep NOT nesting exceeds MAX_SQL92_DEPTH.
        let deep_not = format!("{}TRUE", "NOT ".repeat(80));
        assert!(Sql92Expr::parse(&deep_not).is_err());

        let bad_exprs = [
            "!a = 1",                                  // standalone '!'
            "\"unterminated = 1",                      // unterminated quoted identifier
            "\"\" = 1",                                // empty quoted identifier
            "a = 1.",                                  // malformed float without fraction
            "a = 1e",                                  // malformed exponent
            "a = 1e+",                                 // malformed signed exponent
            "a = 99999999999999999999999999999999",    // i64 overflow
            "a = @",                                   // unexpected character
            "a NOT = 1",                               // invalid token after NOT
            "123",                                     // bare numeric literal without comparison
            "'hello'",                                 // bare string literal without comparison
            "a IN 1",                                  // missing '(' after IN
            "a IN (1 2)",                              // missing ',' or ')' in IN list
            "a = (10",                                 // missing ')' around value expression
            "(a = (10)) AND",                          // truncated RHS
        ];
        for expr in bad_exprs {
            assert!(
                Sql92Expr::parse(expr).is_err(),
                "expected syntax error for SQL92 expression: {expr}"
            );
        }
    }
}
