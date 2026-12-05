//! Roles (design.md D78): CREATE, ALTER and DROP ROLE (USER, GROUP), GRANT and REVOKE of roles,
//! ALTER ROLE … SET, SET ROLE and SET SESSION AUTHORIZATION, and the login check, as Postgres 17
//! has them (its user.c, acl.c and variable.c), messages included. Roles live in meta
//! (strata_roles, strata_role_members, strata_role_settings), where every aggregator reads them;
//! each keeps a snapshot (Auth), which a change reloads on every aggregator before it returns
//! (sessions.rs), so a role created through one logs in through another at once.
//!
//! sqlparser parses few of these statements, and some wrongly (CREATE ROLE IF NOT EXISTS), so
//! ddl::parse hands their tokens to `parse` here, and carries the statement's text to execution in
//! a SET stand-in (`stand_in`), where `parse_text` reads it again.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, RwLock};

use anyhow::{Context, Result, anyhow, bail, ensure};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use datafusion::arrow::array::{
    ArrayRef, BooleanArray, Int32Array, ListBuilder, RecordBatch, StringArray, StringBuilder,
    TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::sql::sqlparser::ast::{
    ContextModifier, Expr, Ident, ObjectName, Reset, Set, SetSessionAuthorizationParamKind,
    Statement, Value,
};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::ParserError;
use datafusion::sql::sqlparser::tokenizer::{Location, Token, TokenWithSpan, Tokenizer};
use datafusion_pg_catalog::pg_catalog::oid_field::oid_field;
use tokio_postgres::{Client, GenericClient};

use crate::cluster::NodePool;
use crate::privileges::{Class, Object, Relation};
use crate::server::{Refusal, raise_notice, raise_warning};
use crate::txn::{Tx, TxBlock};

/// The bootstrap superuser, postgres, as in Postgres.
pub const BOOTSTRAP: i64 = 10;
/// pg_database_owner: the owner of the database is its one, implicit member.
pub const DATABASE_OWNER: i64 = 6171;
/// The oid of the one database there is (pgcatalog.rs, pg_database).
pub(crate) const DATABASE: i32 = 5;
/// Below it, Postgres's own roles, which DROP ROLE refuses.
pub(crate) const FIRST_NORMAL: i64 = 16384;
/// Postgres's SCRAM iteration count (scram_iterations).
const SCRAM_ITERATIONS: usize = 4096;

/// The SET variable of the stand-in ddl::parse puts in a role statement's place. No identifier a
/// client writes unquoted is spelled this way.
const MARK: &str = "strata role";

/// Starts a ParserError message `parse` raises with Postgres's code and position, which the
/// server decodes (`decode`) rather than reading it as a syntax error.
const ERROR_MARK: &str = "\u{1}strata\u{1}";

// --- Parsing ------------------------------------------------------------------------------------

/// A role named in a statement: Postgres's RoleSpec.
#[derive(Clone, Debug, PartialEq)]
pub enum Spec {
    Name(String),
    CurrentRole,
    CurrentUser,
    SessionUser,
    Public,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    Role,
    User,
    Group,
}

/// CREATE and ALTER ROLE's options, each given at most once.
#[derive(Clone, Debug, Default)]
struct Options {
    /// Some(None): PASSWORD NULL.
    password: Option<Option<String>>,
    superuser: Option<bool>,
    inherit: Option<bool>,
    createrole: Option<bool>,
    createdb: Option<bool>,
    login: Option<bool>,
    replication: Option<bool>,
    bypassrls: Option<bool>,
    connlimit: Option<i32>,
    valid_until: Option<String>,
    /// IN ROLE, IN GROUP.
    add_to: Option<Vec<Spec>>,
    /// ROLE, USER.
    members: Option<Vec<Spec>>,
    /// ADMIN.
    admins: Option<Vec<Spec>>,
    /// SYSID, which Postgres ignores with a NOTICE.
    sysid: bool,
}

/// A role GRANT or REVOKE names; `columns`: with a column list, which Postgres refuses as it
/// runs.
#[derive(Clone, Debug)]
struct Granted {
    name: String,
    columns: bool,
}

/// WITH ADMIN, INHERIT and SET of GRANT, or REVOKE's … OPTION FOR, which turns one off.
#[derive(Clone, Copy, Debug, Default)]
struct GrantOptions {
    admin: Option<bool>,
    inherit: Option<bool>,
    set: Option<bool>,
}

#[derive(Clone, Debug)]
enum SetValue {
    /// SET name TO values; None: DEFAULT.
    To(Option<Vec<String>>),
    /// SET name FROM CURRENT.
    Current,
}

#[derive(Clone, Debug)]
enum Setting {
    Set(String, SetValue),
    Reset(String),
    ResetAll,
}

#[derive(Clone, Debug)]
enum Command {
    Create {
        kind: Kind,
        name: String,
        options: Options,
    },
    /// ALTER ROLE; `drop_members`: ALTER GROUP … DROP USER.
    Alter {
        role: Spec,
        options: Options,
        drop_members: bool,
    },
    Rename {
        name: String,
        to: String,
    },
    /// ALTER ROLE … SET or RESET; `role` None: ALL.
    Setting {
        role: Option<Spec>,
        database: Option<String>,
        setting: Setting,
    },
    Drop {
        if_exists: bool,
        roles: Vec<Spec>,
    },
    Grant {
        roles: Vec<Granted>,
        members: Vec<Spec>,
        options: GrantOptions,
        granted_by: Option<Spec>,
    },
    Revoke {
        roles: Vec<Granted>,
        members: Vec<Spec>,
        option: GrantOptions,
        granted_by: Option<Spec>,
        cascade: bool,
    },
    /// GRANT or REVOKE of privileges ON objects (privileges.rs).
    Objects(crate::privileges::Grant),
    /// ALTER TABLE or VIEW … OWNER TO (privileges.rs).
    Owner(crate::privileges::OwnerChange),
    /// ALTER TYPE … OWNER TO (privileges.rs).
    TypeOwner {
        name: datafusion::sql::sqlparser::ast::ObjectName,
        owner: Spec,
    },
    Reassign {
        roles: Vec<Spec>,
        to: Spec,
    },
    /// DROP OWNED, which drops relations too: run by ddl.rs (`drop_owned`).
    DropOwned {
        roles: Vec<Spec>,
        cascade: bool,
    },
    /// ALTER DATABASE … SET or RESET, as ALTER ROLE ALL IN DATABASE.
    DatabaseSetting {
        database: String,
        setting: Setting,
    },
    /// ALTER DATABASE … OWNER TO or RENAME TO (privileges.rs).
    Database(crate::privileges::DatabaseChange),
    /// ALTER DEFAULT PRIVILEGES (privileges.rs).
    DefaultPrivileges(crate::privileges::DefaultPrivileges),
}

impl Command {
    fn tag(&self) -> &'static str {
        match self {
            Command::Create { .. } => "CREATE ROLE",
            Command::Alter { .. } | Command::Rename { .. } | Command::Setting { .. } => {
                "ALTER ROLE"
            }
            Command::Drop { .. } => "DROP ROLE",
            Command::Grant { .. } => "GRANT ROLE",
            Command::Revoke { .. } => "REVOKE ROLE",
            Command::Objects(g) if g.grant => "GRANT",
            Command::Objects(_) => "REVOKE",
            Command::Owner(o) if o.view => "ALTER VIEW",
            Command::Owner(_) => "ALTER TABLE",
            Command::TypeOwner { .. } => "ALTER TYPE",
            Command::Reassign { .. } => "REASSIGN OWNED",
            Command::DatabaseSetting { .. } | Command::Database(_) => "ALTER DATABASE",
            Command::DropOwned { .. } => "DROP OWNED",
            Command::DefaultPrivileges(_) => "ALTER DEFAULT PRIVILEGES",
        }
    }
}

/// Postgres's column-name and type-or-function-name keywords, which quote_identifier quotes as
/// it quotes every keyword but the unreserved ones (`"int"`, `"left"`); and the reserved ones
/// RESERVED leaves to role specifications.
const QUOTED: &[&str] = &[
    "current_role",
    "current_user",
    "session_user",
    "authorization",
    "between",
    "bigint",
    "binary",
    "bit",
    "boolean",
    "char",
    "character",
    "coalesce",
    "collation",
    "concurrently",
    "cross",
    "current_schema",
    "dec",
    "decimal",
    "exists",
    "extract",
    "float",
    "freeze",
    "full",
    "greatest",
    "grouping",
    "ilike",
    "inner",
    "inout",
    "int",
    "integer",
    "interval",
    "is",
    "isnull",
    "join",
    "json",
    "json_array",
    "json_arrayagg",
    "json_exists",
    "json_object",
    "json_objectagg",
    "json_query",
    "json_scalar",
    "json_serialize",
    "json_table",
    "json_value",
    "least",
    "left",
    "like",
    "merge_action",
    "national",
    "natural",
    "nchar",
    "none",
    "normalize",
    "notnull",
    "nullif",
    "numeric",
    "out",
    "outer",
    "overlaps",
    "overlay",
    "position",
    "precision",
    "real",
    "right",
    "row",
    "setof",
    "similar",
    "smallint",
    "substring",
    "tablesample",
    "time",
    "timestamp",
    "treat",
    "trim",
    "values",
    "varchar",
    "verbose",
    "xmlattributes",
    "xmlconcat",
    "xmlelement",
    "xmlexists",
    "xmlforest",
    "xmlnamespaces",
    "xmlparse",
    "xmlpi",
    "xmlroot",
    "xmlserialize",
    "xmltable",
];

/// Postgres's reserved keywords, which no role name is unquoted.
const RESERVED: &[&str] = &[
    "all",
    "analyse",
    "analyze",
    "and",
    "any",
    "array",
    "as",
    "asc",
    "asymmetric",
    "both",
    "case",
    "cast",
    "check",
    "collate",
    "column",
    "constraint",
    "create",
    "current_catalog",
    "current_date",
    "current_time",
    "current_timestamp",
    "default",
    "deferrable",
    "desc",
    "distinct",
    "do",
    "else",
    "end",
    "except",
    "false",
    "fetch",
    "for",
    "foreign",
    "from",
    "grant",
    "group",
    "having",
    "in",
    "initially",
    "intersect",
    "into",
    "lateral",
    "leading",
    "limit",
    "localtime",
    "localtimestamp",
    "not",
    "null",
    "offset",
    "on",
    "only",
    "or",
    "order",
    "placing",
    "primary",
    "references",
    "returning",
    "select",
    "some",
    "symmetric",
    "system_user",
    "table",
    "then",
    "to",
    "trailing",
    "true",
    "union",
    "unique",
    "user",
    "using",
    "variadic",
    "when",
    "where",
    "window",
    "with",
];

fn unquoted(t: &TokenWithSpan, word: &str) -> bool {
    matches!(&t.token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(word))
}

/// Whether the statement of `tokens` (whitespace left out) is one this module runs: CREATE, ALTER
/// or DROP of a ROLE, USER or GROUP, a GRANT or REVOKE, of roles or of privileges ON objects,
/// REASSIGN OWNED or DROP OWNED, ALTER DATABASE, or ALTER DEFAULT PRIVILEGES.
pub fn is_role_statement(tokens: &[&TokenWithSpan]) -> bool {
    let [first, second, ..] = tokens else {
        return false;
    };
    if (unquoted(first, "reassign") || unquoted(first, "drop")) && unquoted(second, "owned") {
        return true;
    }
    if unquoted(first, "alter") && (unquoted(second, "database") || unquoted(second, "default")) {
        return true;
    }
    if ["create", "alter", "drop"]
        .iter()
        .any(|w| unquoted(first, w))
    {
        return ["role", "user", "group"]
            .iter()
            .any(|w| unquoted(second, w));
    }
    unquoted(first, "grant") || unquoted(first, "revoke")
}

/// A role statement's stand-in, carrying its text (`parse_text`).
pub fn stand_in(text: &str) -> Statement {
    Statement::Set(Set::SingleAssignment {
        scope: None,
        hivevar: false,
        variable: ObjectName::from(vec![Ident::new(MARK)]),
        values: vec![Expr::value(Value::SingleQuotedString(text.to_owned()))],
    })
}

/// The text of the role statement `set` stands in for, if it is a stand-in.
pub fn command_text(set: &Set) -> Option<&str> {
    let Set::SingleAssignment {
        variable, values, ..
    } = set
    else {
        return None;
    };
    let [ident] = &variable.0[..] else {
        return None;
    };
    let ident = ident.as_ident()?;
    if ident.quote_style.is_some() || ident.value != MARK {
        return None;
    }
    match values.as_slice() {
        [Expr::Value(v)] => match &v.value {
            Value::SingleQuotedString(text) => Some(text),
            _ => None,
        },
        _ => None,
    }
}

/// Checks a role statement as Postgres's grammar does, raising its errors where it raises them.
pub fn check(tokens: &[&TokenWithSpan]) -> Result<(), ParserError> {
    Parser::new(tokens).statement().map(|_| ())
}

fn parse_text(text: &str) -> Result<Command> {
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, text)
        .tokenize_with_location()
        .map_err(|e| anyhow!("{e}"))?;
    let words: Vec<&TokenWithSpan> = tokens
        .iter()
        .filter(|t| !matches!(t.token, Token::Whitespace(_) | Token::SemiColon))
        .collect();
    Ok(Parser::new(&words).statement()?)
}

/// What `positioned_error` encodes.
pub struct ParseFailure {
    pub code: &'static str,
    pub message: String,
    pub hint: Option<String>,
    /// Line and column, 1-based.
    pub at: (u64, u64),
}

pub(crate) fn positioned_error(
    code: &'static str,
    message: impl Into<String>,
    hint: Option<&str>,
    at: Location,
) -> ParserError {
    ParserError::ParserError(format!(
        "{ERROR_MARK}{code}\u{1}{}\u{1}{}\u{1}{}\u{1}{}",
        message.into(),
        hint.unwrap_or(""),
        at.line,
        at.column
    ))
}

/// A ParserError message `parse` raised with Postgres's code and position.
pub fn decode(message: &str) -> Option<ParseFailure> {
    let rest = message.strip_prefix(ERROR_MARK)?;
    let parts: Vec<&str> = rest.split('\u{1}').collect();
    let [code, message, hint, line, column] = parts[..] else {
        return None;
    };
    let code = ["42939", "42601", "0A000", "22023", "42501", "42P01"]
        .into_iter()
        .find(|c| *c == code)?;
    Some(ParseFailure {
        code,
        message: message.to_owned(),
        hint: (!hint.is_empty()).then(|| hint.to_owned()),
        at: (line.parse().ok()?, column.parse().ok()?),
    })
}

struct Parser<'a> {
    tokens: &'a [&'a TokenWithSpan],
    i: usize,
}

impl<'a> Parser<'a> {
    fn new(tokens: &'a [&'a TokenWithSpan]) -> Self {
        Self { tokens, i: 0 }
    }

    fn peek(&self) -> Option<&'a TokenWithSpan> {
        self.tokens.get(self.i).copied()
    }

    fn at(&self) -> Location {
        self.peek()
            .map_or(Location { line: 0, column: 0 }, |t| t.span.start)
    }

    fn expected<T>(&self, what: &str) -> Result<T, ParserError> {
        Err(ParserError::ParserError(match self.peek() {
            Some(t) => format!("Expected: {what}, found: {}{}", t.token, t.span.start),
            None => format!("Expected: {what}, found: EOF"),
        }))
    }

    /// Takes the unquoted word `word`, if it comes next.
    fn word(&mut self, word: &str) -> bool {
        let found = self.peek().is_some_and(|t| unquoted(t, word));
        if found {
            self.i += 1;
        }
        found
    }

    fn expect(&mut self, word: &str) -> Result<(), ParserError> {
        if self.word(word) {
            return Ok(());
        }
        self.expected(&word.to_ascii_uppercase())
    }

    /// Whether the unquoted `words` come next.
    fn next_are(&self, words: &[&str]) -> bool {
        (words.iter().enumerate())
            .all(|(k, w)| (self.tokens.get(self.i + k)).is_some_and(|t| unquoted(t, w)))
    }

    fn token(&mut self, token: &Token) -> bool {
        let found = self.peek().is_some_and(|t| t.token == *token);
        if found {
            self.i += 1;
        }
        found
    }

    fn end(&self) -> Result<(), ParserError> {
        match self.peek() {
            None => Ok(()),
            Some(_) => self.expected("end of statement"),
        }
    }

    fn statement(&mut self) -> Result<Command, ParserError> {
        let command = if self.word("create") {
            let kind = self.kind()?;
            let name = self.role_id()?;
            self.word("with");
            let options = self.options(true)?;
            Command::Create {
                kind,
                name,
                options,
            }
        } else if self.word("alter") {
            if self.word("default") {
                return self.default_privileges();
            }
            match self.word("database") {
                true => self.alter_database()?,
                false => self.alter()?,
            }
        } else if self.word("reassign") {
            self.expect("owned")?;
            self.expect("by")?;
            let roles = self.role_list()?;
            self.expect("to")?;
            Command::Reassign {
                roles,
                to: self.role_spec()?,
            }
        } else if self.word("drop") {
            if self.word("owned") {
                self.expect("by")?;
                let roles = self.role_list()?;
                let cascade = self.word("cascade");
                if !cascade {
                    self.word("restrict");
                }
                self.end()?;
                return Ok(Command::DropOwned { roles, cascade });
            }
            self.kind()?;
            let if_exists = self.word("if");
            if if_exists {
                self.expect("exists")?;
            }
            Command::Drop {
                if_exists,
                roles: self.role_list()?,
            }
        } else if self.word("grant") {
            if self.names_object() {
                return self.objects(true, false).map(Command::Objects);
            }
            let roles = self.granted()?;
            self.expect("to")?;
            let members = self.role_list()?;
            let mut options = GrantOptions::default();
            if self.word("with") {
                loop {
                    let (name, at) = self.option_name()?;
                    let value = if self.word("option") || self.word("true") {
                        true
                    } else if self.word("false") {
                        false
                    } else {
                        return self.expected("OPTION, TRUE or FALSE");
                    };
                    match name.as_str() {
                        "admin" => options.admin = Some(value),
                        "inherit" => options.inherit = Some(value),
                        "set" => options.set = Some(value),
                        _ => return Err(unrecognized(&name, at)),
                    }
                    if !self.token(&Token::Comma) {
                        break;
                    }
                }
            }
            Command::Grant {
                roles,
                members,
                options,
                granted_by: self.granted_by()?,
            }
        } else if self.word("revoke") {
            if self.names_object() {
                return self.objects(false, false).map(Command::Objects);
            }
            let mut option = GrantOptions::default();
            // REVOKE ColId OPTION FOR …: a role named `x` then `OPTION` cannot be a role list.
            if let (Some(_), Some(next)) = (self.peek(), self.tokens.get(self.i + 1))
                && unquoted(next, "option")
            {
                let (name, at) = self.option_name()?;
                self.expect("option")?;
                self.expect("for")?;
                match name.as_str() {
                    "admin" => option.admin = Some(false),
                    "inherit" => option.inherit = Some(false),
                    "set" => option.set = Some(false),
                    _ => return Err(unrecognized(&name, at)),
                }
            }
            let roles = self.granted()?;
            self.expect("from")?;
            let members = self.role_list()?;
            let granted_by = self.granted_by()?;
            let cascade = self.word("cascade");
            if !cascade {
                self.word("restrict");
            }
            Command::Revoke {
                roles,
                members,
                option,
                granted_by,
                cascade,
            }
        } else {
            return self.expected("a role statement");
        };
        self.end()?;
        Ok(command)
    }

    /// Whether the GRANT or REVOKE ahead names objects ON, which one of roles does not.
    fn names_object(&self) -> bool {
        let mut depth = 0;
        for t in &self.tokens[self.i..] {
            match &t.token {
                Token::LParen => depth += 1,
                Token::RParen => depth -= 1,
                _ if depth > 0 => {}
                _ if unquoted(t, "on") => return true,
                _ if unquoted(t, "to") || unquoted(t, "from") => return false,
                _ => {}
            }
        }
        false
    }

    /// ALTER DEFAULT PRIVILEGES [IN SCHEMA names | FOR {ROLE | USER} roles]... then a GRANT or
    /// REVOKE ON TABLES, FUNCTIONS, ROUTINES, SEQUENCES, TYPES or SCHEMAS, without GRANTED BY;
    /// ALTER DEFAULT taken. An option given twice is an error once the statement parses, at its
    /// second time, as ExecAlterDefaultPrivilegesStmt raises it.
    fn default_privileges(&mut self) -> Result<Command, ParserError> {
        self.expect("privileges")?;
        let (mut roles, mut schemas, mut conflict) = (None, None, None);
        loop {
            let at = self.at();
            let given = if self.word("in") {
                self.expect("schema")?;
                schemas.replace(self.names()?).is_some()
            } else if self.word("for") {
                if !self.word("role") {
                    self.expect("user")?;
                }
                roles.replace(self.role_list()?).is_some()
            } else {
                break;
            };
            if given {
                conflict.get_or_insert(at);
            }
        }
        let grant = match () {
            _ if self.word("grant") => true,
            _ if self.word("revoke") => false,
            _ => return self.expected("GRANT or REVOKE"),
        };
        let grant = self.objects(grant, true)?;
        if let Some(at) = conflict {
            return Err(positioned_error(
                "42601",
                "conflicting or redundant options",
                None,
                at,
            ));
        }
        Ok(Command::DefaultPrivileges(
            crate::privileges::DefaultPrivileges {
                roles: roles.unwrap_or_default(),
                schemas: schemas.unwrap_or_default(),
                grant,
            },
        ))
    }

    /// GRANT privileges ON objects TO grantees [WITH GRANT OPTION] [GRANTED BY role], or REVOKE
    /// [GRANT OPTION FOR] privileges ON objects FROM grantees [GRANTED BY role] [CASCADE |
    /// RESTRICT], as Postgres's GrantStmt; the GRANT or REVOKE taken. `defaults`: ALTER DEFAULT
    /// PRIVILEGES' (DefACLAction).
    fn objects(
        &mut self,
        grant: bool,
        defaults: bool,
    ) -> Result<crate::privileges::Grant, ParserError> {
        use crate::privileges::{Grant, Target};
        let grant_option = !grant && self.word("grant") && {
            self.expect("option")?;
            self.expect("for")?;
            true
        };
        let privileges = if self.word("all") {
            self.word("privileges");
            (self.column_list()?).map(|columns| vec![(None, Some(columns))])
        } else {
            let mut list = Vec::new();
            loop {
                let name = if self.word("alter") {
                    self.expect("system")?;
                    "alter system".to_owned()
                } else {
                    self.identifier()?
                };
                list.push((Some(name), self.column_list()?));
                if !self.token(&Token::Comma) {
                    break;
                }
            }
            Some(list)
        };
        self.expect("on")?;
        let at = self.at();
        let unsupported = |what: &str| {
            Err(positioned_error(
                "0A000",
                format!("privileges on {what} are not supported"),
                None,
                at,
            ))
        };
        let target = if defaults {
            use crate::privileges::DefaultKind;
            Target::Defaults(match () {
                _ if self.word("tables") => DefaultKind::Relations,
                _ if self.word("functions") || self.word("routines") => DefaultKind::Functions,
                _ if self.word("sequences") => DefaultKind::Sequences,
                _ if self.word("types") => DefaultKind::Types,
                _ if self.word("schemas") => DefaultKind::Schemas,
                _ => {
                    return self
                        .expected("TABLES, FUNCTIONS, ROUTINES, SEQUENCES, TYPES or SCHEMAS");
                }
            })
        } else if self.word("all") {
            if !self.word("tables") {
                return unsupported("all objects of a kind but tables");
            }
            self.expect("in")?;
            self.expect("schema")?;
            Target::AllTables(self.names()?)
        } else if self.word("schema") {
            Target::Schemas(self.names()?)
        } else if self.word("database") {
            Target::Databases(self.names()?)
        } else if let Some(domain) =
            (self.word("type").then_some(false)).or_else(|| self.word("domain").then_some(true))
        {
            let mut names = Vec::new();
            loop {
                let mut parts = vec![self.identifier()?];
                while self.token(&Token::Period) {
                    parts.push(self.identifier()?);
                }
                names.push(crate::udt::qualified_name(&parts));
                if !self.token(&Token::Comma) {
                    break;
                }
            }
            Target::Types { names, domain }
        } else {
            let kinds = [
                "sequence",
                "foreign",
                "function",
                "procedure",
                "routine",
                "language",
                "large",
                "tablespace",
                "parameter",
            ];
            if let Some(kind) = kinds
                .iter()
                .find(|k| self.peek().is_some_and(|t| unquoted(t, k)))
            {
                return unsupported(&format!("{kind} objects"));
            }
            self.word("table");
            let mut tables = Vec::new();
            loop {
                let first = self.identifier()?;
                tables.push(match self.token(&Token::Period) {
                    true => (Some(first), self.identifier()?),
                    false => (None, first),
                });
                if !self.token(&Token::Comma) {
                    break;
                }
            }
            Target::Tables(tables)
        };
        self.expect(if grant { "to" } else { "from" })?;
        let mut grantees = Vec::new();
        loop {
            self.word("group");
            grantees.push(self.role_spec()?);
            if !self.token(&Token::Comma) {
                break;
            }
        }
        let grant_option = if grant && self.word("with") {
            self.expect("grant")?;
            self.expect("option")?;
            true
        } else {
            grant_option
        };
        let granted_by = match defaults {
            true => None,
            false => self.granted_by()?,
        };
        let cascade = !grant && self.word("cascade");
        if !grant && !cascade {
            self.word("restrict");
        }
        self.end()?;
        Ok(Grant {
            grant,
            privileges,
            target,
            grantees,
            grant_option,
            granted_by,
            cascade,
        })
    }

    /// An optional list of columns in parentheses.
    fn column_list(&mut self) -> Result<Option<Vec<String>>, ParserError> {
        if !self.token(&Token::LParen) {
            return Ok(None);
        }
        let columns = self.names()?;
        if !self.token(&Token::RParen) {
            return self.expected(")");
        }
        Ok(Some(columns))
    }

    /// Names, separated by commas.
    fn names(&mut self) -> Result<Vec<String>, ParserError> {
        let mut names = vec![self.identifier()?];
        while self.token(&Token::Comma) {
            names.push(self.identifier()?);
        }
        Ok(names)
    }

    fn kind(&mut self) -> Result<Kind, ParserError> {
        Ok(if self.word("role") {
            Kind::Role
        } else if self.word("user") {
            Kind::User
        } else if self.word("group") {
            Kind::Group
        } else {
            return self.expected("ROLE, USER or GROUP");
        })
    }

    fn alter(&mut self) -> Result<Command, ParserError> {
        let kind = self.kind()?;
        if kind != Kind::Group && self.word("all") {
            let (database, setting) = self.setting()?;
            return Ok(Command::Setting {
                role: None,
                database,
                setting,
            });
        }
        let at = self.at();
        let role = self.role_spec()?;
        if self.word("rename") {
            self.expect("to")?;
            let name = role_name(role, at)?;
            return Ok(Command::Rename {
                name,
                to: self.role_id()?,
            });
        }
        if kind == Kind::Group {
            let add = self.word("add");
            if !add && !self.word("drop") {
                return self.expected("ADD or DROP");
            }
            self.expect("user")?;
            let members = self.role_list()?;
            return Ok(Command::Alter {
                role,
                options: Options {
                    members: Some(members),
                    ..Options::default()
                },
                drop_members: !add,
            });
        }
        if self
            .peek()
            .is_some_and(|t| unquoted(t, "in") || unquoted(t, "set") || unquoted(t, "reset"))
        {
            let (database, setting) = self.setting()?;
            return Ok(Command::Setting {
                role: Some(role),
                database,
                setting,
            });
        }
        self.word("with");
        Ok(Command::Alter {
            role,
            options: self.options(false)?,
            drop_members: false,
        })
    }

    /// ALTER DATABASE name OWNER TO role, RENAME TO name, SET … or RESET …, SET TABLESPACE name,
    /// REFRESH COLLATION VERSION, or [WITH] options (createdb_opt_list), whose names AlterDatabase
    /// checks before anything else.
    fn alter_database(&mut self) -> Result<Command, ParserError> {
        use crate::privileges::{DatabaseAction, DatabaseChange, DatabaseOptions, OptionValue};
        let database = self.identifier()?;
        let action = if self.next_are(&["owner", "to"]) {
            self.i += 2;
            DatabaseAction::Owner(self.role_spec()?)
        } else if self.word("rename") {
            self.expect("to")?;
            DatabaseAction::Rename(self.identifier()?)
        } else if self.next_are(&["set", "tablespace"]) {
            self.i += 2;
            if (self.peek()).is_some_and(|t| RESERVED.iter().any(|w| unquoted(t, w))) {
                return self.expected("a tablespace name");
            }
            DatabaseAction::Tablespace(Some(self.identifier()?))
        } else if (self.peek()).is_some_and(|t| unquoted(t, "set") || unquoted(t, "reset")) {
            let (_, setting) = self.setting()?;
            return Ok(Command::DatabaseSetting { database, setting });
        } else if self.word("refresh") {
            self.expect("collation")?;
            self.expect("version")?;
            DatabaseAction::RefreshCollation
        } else {
            self.word("with");
            // The grammar's, all of them, before AlterDatabase looks at any.
            let mut items = Vec::new();
            while let Some(t) = self.peek() {
                let at = t.span.start;
                let name = if self.word("connection") {
                    self.expect("limit")?;
                    "connection_limit".to_owned()
                } else {
                    match &t.token {
                        Token::Word(w)
                            if w.quote_style.is_some()
                                || !RESERVED.contains(&w.value.to_ascii_lowercase().as_str()) =>
                        {
                            self.i += 1;
                            folded(&w.value, w.quote_style)
                        }
                        _ => return self.expected("an option"),
                    }
                };
                items.push((name, self.option_value()?, at));
            }
            let mut options = DatabaseOptions::default();
            let mut seen: Vec<String> = Vec::new();
            let mut tablespace = None;
            for (name, value, at) in items {
                if seen.contains(&name) {
                    return Err(positioned_error(
                        "42601",
                        "conflicting or redundant options",
                        None,
                        at,
                    ));
                }
                seen.push(name.clone());
                let slot = match name.as_str() {
                    "allow_connections" => &mut options.allow_connections,
                    "connection_limit" => &mut options.connection_limit,
                    "is_template" => &mut options.is_template,
                    "tablespace" => {
                        tablespace = Some((value, at));
                        continue;
                    }
                    _ => {
                        return Err(positioned_error(
                            "42601",
                            format!("option \"{name}\" not recognized"),
                            None,
                            at,
                        ));
                    }
                };
                *slot = Some(value);
            }
            match tablespace {
                Some((_, at)) if seen.len() > 1 => {
                    return Err(positioned_error(
                        "0A000",
                        "option \"tablespace\" cannot be specified with other options",
                        None,
                        at,
                    ));
                }
                Some((value, _)) => DatabaseAction::Tablespace(match value {
                    OptionValue::Default => None,
                    OptionValue::Integer(n) => Some(n.to_string()),
                    OptionValue::Text(text) => Some(text),
                }),
                None => DatabaseAction::Options(options),
            }
        };
        Ok(Command::Database(DatabaseChange { database, action }))
    }

    /// A createdb_opt_item's value, after an optional `=`: DEFAULT, a number, perhaps signed
    /// (NumericOnly), or TRUE, FALSE, ON, a string or a word no reserved keyword.
    fn option_value(&mut self) -> Result<crate::privileges::OptionValue, ParserError> {
        use crate::privileges::OptionValue;
        self.token(&Token::Eq);
        if self.word("default") {
            return Ok(OptionValue::Default);
        }
        if let Some(s) = self.string() {
            return Ok(OptionValue::Text(s));
        }
        let sign = if self.token(&Token::Minus) {
            "-"
        } else if self.token(&Token::Plus) {
            "+"
        } else {
            ""
        };
        match self.peek().map(|t| &t.token) {
            Some(Token::Number(n, _)) => {
                self.i += 1;
                let text = format!("{}{n}", sign.trim_start_matches('+'));
                Ok(text
                    .parse()
                    .map_or(OptionValue::Text(text), OptionValue::Integer))
            }
            Some(Token::Word(w))
                if sign.is_empty()
                    && (w.quote_style.is_some()
                        || ["true", "false", "on"]
                            .iter()
                            .any(|b| w.value.eq_ignore_ascii_case(b))
                        || !RESERVED.contains(&w.value.to_ascii_lowercase().as_str())) =>
            {
                self.i += 1;
                Ok(OptionValue::Text(folded(&w.value, w.quote_style)))
            }
            _ => self.expected("a value"),
        }
    }

    /// [IN DATABASE name] SET … | RESET …
    fn setting(&mut self) -> Result<(Option<String>, Setting), ParserError> {
        let database = if self.word("in") {
            self.expect("database")?;
            Some(self.identifier()?)
        } else {
            None
        };
        let setting = if self.word("set") {
            if self.word("time") {
                self.expect("zone")?;
                let value = if self.word("local") || self.word("default") {
                    None
                } else {
                    Some(vec![self.set_value()?])
                };
                Setting::Set("timezone".to_owned(), SetValue::To(value))
            } else {
                let name = self.parameter()?;
                if self.word("from") {
                    self.expect("current")?;
                    Setting::Set(name, SetValue::Current)
                } else {
                    if !self.word("to") && !self.token(&Token::Eq) {
                        return self.expected("TO or =");
                    }
                    if self.word("default") {
                        Setting::Set(name, SetValue::To(None))
                    } else {
                        let mut values = vec![self.set_value()?];
                        while self.token(&Token::Comma) {
                            values.push(self.set_value()?);
                        }
                        Setting::Set(name, SetValue::To(Some(values)))
                    }
                }
            }
        } else if self.word("reset") {
            if self.word("all") {
                Setting::ResetAll
            } else if self.word("time") {
                self.expect("zone")?;
                Setting::Reset("timezone".to_owned())
            } else {
                Setting::Reset(self.parameter()?)
            }
        } else {
            return self.expected("SET or RESET");
        };
        Ok((database, setting))
    }

    /// A parameter's name, perhaps dotted (`myapp.x`), as Postgres folds it.
    fn parameter(&mut self) -> Result<String, ParserError> {
        let mut name = self.identifier()?;
        while self.token(&Token::Period) {
            name.push('.');
            name.push_str(&self.identifier()?);
        }
        Ok(name)
    }

    fn identifier(&mut self) -> Result<String, ParserError> {
        match self.peek().map(|t| &t.token) {
            Some(Token::Word(w)) => {
                self.i += 1;
                Ok(folded(w.value.as_str(), w.quote_style))
            }
            _ => self.expected("an identifier"),
        }
    }

    /// A value of SET's list: a string, a word, or a number, perhaps negative.
    fn set_value(&mut self) -> Result<String, ParserError> {
        if let Some(s) = self.string() {
            return Ok(s);
        }
        let sign = if self.token(&Token::Minus) {
            "-"
        } else {
            self.token(&Token::Plus);
            ""
        };
        match self.peek().map(|t| &t.token) {
            Some(Token::Number(n, _)) => {
                self.i += 1;
                Ok(format!("{sign}{n}"))
            }
            Some(Token::Word(w)) if sign.is_empty() => {
                self.i += 1;
                Ok(folded(w.value.as_str(), w.quote_style))
            }
            _ => self.expected("a value"),
        }
    }

    fn string(&mut self) -> Option<String> {
        let s = match &self.peek()?.token {
            Token::SingleQuotedString(s)
            | Token::EscapedStringLiteral(s)
            | Token::UnicodeStringLiteral(s)
            | Token::NationalStringLiteral(s) => s.clone(),
            Token::DollarQuotedString(s) => s.value.clone(),
            _ => return None,
        };
        self.i += 1;
        Some(s)
    }

    fn expect_string(&mut self) -> Result<String, ParserError> {
        match self.string() {
            Some(s) => Ok(s),
            None => self.expected("a string"),
        }
    }

    fn integer(&mut self, signed: bool) -> Result<i32, ParserError> {
        let negative = signed && self.token(&Token::Minus);
        if signed && !negative {
            self.token(&Token::Plus);
        }
        match self.peek().map(|t| &t.token) {
            Some(Token::Number(n, _)) => match n.parse::<i32>() {
                Ok(n) => {
                    self.i += 1;
                    Ok(if negative { -n } else { n })
                }
                Err(_) => self.expected("an integer"),
            },
            _ => self.expected("an integer"),
        }
    }

    /// A grant option's name: any word, keywords included (ColLabel).
    fn option_name(&mut self) -> Result<(String, Location), ParserError> {
        let at = self.at();
        match self.peek().map(|t| &t.token) {
            Some(Token::Word(w)) => {
                self.i += 1;
                Ok((folded(w.value.as_str(), w.quote_style), at))
            }
            _ => self.expected("an option"),
        }
    }

    fn granted(&mut self) -> Result<Vec<Granted>, ParserError> {
        let mut roles = Vec::new();
        loop {
            let name = self.identifier()?;
            let columns = self.token(&Token::LParen);
            if columns {
                loop {
                    self.identifier()?;
                    if !self.token(&Token::Comma) {
                        break;
                    }
                }
                if !self.token(&Token::RParen) {
                    return self.expected(")");
                }
            }
            roles.push(Granted { name, columns });
            if !self.token(&Token::Comma) {
                return Ok(roles);
            }
        }
    }

    fn granted_by(&mut self) -> Result<Option<Spec>, ParserError> {
        if !self.word("granted") {
            return Ok(None);
        }
        self.expect("by")?;
        Ok(Some(self.role_spec()?))
    }

    fn role_list(&mut self) -> Result<Vec<Spec>, ParserError> {
        let mut roles = vec![self.role_spec()?];
        while self.token(&Token::Comma) {
            roles.push(self.role_spec()?);
        }
        Ok(roles)
    }

    /// Postgres's RoleSpec: a name, CURRENT_ROLE, CURRENT_USER, SESSION_USER or PUBLIC.
    fn role_spec(&mut self) -> Result<Spec, ParserError> {
        let Some(t) = self.peek() else {
            return self.expected("a role name");
        };
        let Token::Word(w) = &t.token else {
            return self.expected("a role name");
        };
        if w.quote_style.is_none() {
            let lower = w.value.to_ascii_lowercase();
            let special = match lower.as_str() {
                "current_role" => Some(Spec::CurrentRole),
                "current_user" => Some(Spec::CurrentUser),
                "session_user" => Some(Spec::SessionUser),
                _ => None,
            };
            if let Some(special) = special {
                self.i += 1;
                return Ok(special);
            }
            if RESERVED.contains(&lower.as_str()) {
                return self.expected("a role name");
            }
        }
        let name = folded(&w.value, w.quote_style);
        match name.as_str() {
            "public" => {
                self.i += 1;
                Ok(Spec::Public)
            }
            "none" => Err(positioned_error(
                "42939",
                "role name \"none\" is reserved",
                None,
                t.span.start,
            )),
            _ => {
                self.i += 1;
                Ok(Spec::Name(name))
            }
        }
    }

    /// Postgres's RoleId: a RoleSpec that names a role.
    fn role_id(&mut self) -> Result<String, ParserError> {
        let at = self.at();
        let spec = self.role_spec()?;
        role_name(spec, at)
    }

    fn options(&mut self, create: bool) -> Result<Options, ParserError> {
        let mut o = Options::default();
        while let Some(t) = self.peek() {
            let at = t.span.start;
            let conflict =
                || positioned_error("42601", "conflicting or redundant options", None, at);
            /// Sets an option given once.
            fn once<T>(
                slot: &mut Option<T>,
                value: T,
                conflict: ParserError,
            ) -> Result<(), ParserError> {
                if slot.is_some() {
                    return Err(conflict);
                }
                *slot = Some(value);
                Ok(())
            }
            if self.word("password") {
                let password = if self.word("null") {
                    None
                } else {
                    Some(self.expect_string()?)
                };
                once(&mut o.password, password, conflict())?;
            } else if self.word("encrypted") {
                self.expect("password")?;
                let password = self.expect_string()?;
                once(&mut o.password, Some(password), conflict())?;
            } else if self.word("unencrypted") {
                return Err(positioned_error(
                    "0A000",
                    "UNENCRYPTED PASSWORD is no longer supported",
                    Some("Remove UNENCRYPTED to store the password in encrypted form instead."),
                    at,
                ));
            } else if self.word("inherit") {
                once(&mut o.inherit, true, conflict())?;
            } else if self.word("connection") {
                self.expect("limit")?;
                let limit = self.integer(true)?;
                once(&mut o.connlimit, limit, conflict())?;
            } else if self.word("valid") {
                self.expect("until")?;
                let until = self.expect_string()?;
                once(&mut o.valid_until, until, conflict())?;
            } else if self.word("user") {
                let members = self.role_list()?;
                once(&mut o.members, members, conflict())?;
            } else if create && self.word("sysid") {
                self.integer(false)?;
                o.sysid = true;
            } else if create && self.word("admin") {
                let admins = self.role_list()?;
                once(&mut o.admins, admins, conflict())?;
            } else if create && self.word("role") {
                let members = self.role_list()?;
                once(&mut o.members, members, conflict())?;
            } else if create && self.word("in") {
                if !self.word("role") && !self.word("group") {
                    return self.expected("ROLE or GROUP");
                }
                let roles = self.role_list()?;
                once(&mut o.add_to, roles, conflict())?;
            } else {
                let Token::Word(w) = &t.token else {
                    return self.expected("a role option");
                };
                let name = folded(&w.value, w.quote_style);
                let (slot, value) = match name.as_str() {
                    "superuser" => (&mut o.superuser, true),
                    "nosuperuser" => (&mut o.superuser, false),
                    // Postgres's old spelling of SUPERUSER.
                    "createuser" => (&mut o.superuser, true),
                    "nocreateuser" => (&mut o.superuser, false),
                    "createrole" => (&mut o.createrole, true),
                    "nocreaterole" => (&mut o.createrole, false),
                    "replication" => (&mut o.replication, true),
                    "noreplication" => (&mut o.replication, false),
                    "createdb" => (&mut o.createdb, true),
                    "nocreatedb" => (&mut o.createdb, false),
                    "login" => (&mut o.login, true),
                    "nologin" => (&mut o.login, false),
                    "bypassrls" => (&mut o.bypassrls, true),
                    "nobypassrls" => (&mut o.bypassrls, false),
                    "noinherit" => (&mut o.inherit, false),
                    // A keyword of Postgres's grammar is no option it reads as a word.
                    _ if w.quote_style.is_none() && w.keyword != Keyword::NoKeyword => {
                        return self.expected("a role option");
                    }
                    _ => return Err(unrecognized(&name, at)),
                };
                self.i += 1;
                once(slot, value, conflict())?;
            }
        }
        Ok(o)
    }
}

/// As Postgres's lexer folds an identifier: unquoted, to lower case.
fn folded(value: &str, quote: Option<char>) -> String {
    match quote {
        None => value.to_ascii_lowercase(),
        Some(_) => value.to_owned(),
    }
}

fn unrecognized(name: &str, at: Location) -> ParserError {
    positioned_error(
        "42601",
        format!("unrecognized role option \"{name}\""),
        None,
        at,
    )
}

/// A RoleSpec where Postgres wants a role's own name (RoleId).
fn role_name(spec: Spec, at: Location) -> Result<String, ParserError> {
    let special = match spec {
        Spec::Name(name) => return Ok(name),
        Spec::Public => {
            return Err(positioned_error(
                "42939",
                "role name \"public\" is reserved",
                None,
                at,
            ));
        }
        Spec::CurrentRole => "CURRENT_ROLE",
        Spec::CurrentUser => "CURRENT_USER",
        Spec::SessionUser => "SESSION_USER",
    };
    Err(positioned_error(
        "42939",
        format!("{special} cannot be used as a role name here"),
        None,
        at,
    ))
}

// --- The roles --------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
pub struct Role {
    pub name: String,
    pub oid: i64,
    pub superuser: bool,
    pub inherit: bool,
    pub createrole: bool,
    pub createdb: bool,
    pub login: bool,
    pub replication: bool,
    pub bypassrls: bool,
    pub connlimit: i32,
    /// Postgres's verifier: `SCRAM-SHA-256$…`, or an `md5…` given as such.
    pub password: Option<String>,
    /// Microseconds since 1970 UTC; i64::MAX and MIN: infinity and -infinity.
    pub valid_until: Option<i64>,
}

/// A row of pg_auth_members: `member` is a member of `role`, as `grantor` granted.
#[derive(Clone, Debug, PartialEq)]
pub struct Member {
    pub oid: i64,
    pub role: i64,
    pub member: i64,
    pub grantor: i64,
    pub admin: bool,
    pub inherit: bool,
    pub set: bool,
}

/// A row of pg_db_role_setting: the defaults of `role` (0: every role) in `database` (0: every
/// database), as `name=value`.
#[derive(Clone, Debug, PartialEq)]
pub struct RoleSettings {
    pub database: i32,
    pub role: i64,
    pub config: Vec<String>,
}

/// The roles as meta holds them, and the owners and ACLs of objects (privileges.rs).
#[derive(Clone, Debug, Default)]
pub struct Auth {
    /// By oid.
    roles: Vec<Role>,
    /// By role, member, grantor, as Postgres's index orders them.
    members: Vec<Member>,
    settings: Vec<RoleSettings>,
    objects: HashMap<(Class, i64), Object>,
    /// pg_default_acl, by id.
    defaults: Vec<crate::privileges::DefaultAcl>,
    database: crate::privileges::DatabaseFlags,
    /// The user-defined types (udt.rs), which change with the roles' snapshot: a type's owner
    /// and ACL are here too.
    pub types: Arc<crate::udt::Types>,
}

#[derive(Clone, Copy, PartialEq)]
enum Recurse {
    /// Every grant.
    Members,
    /// Grants with INHERIT.
    Privs,
    /// Grants with SET.
    SetRole,
}

static AUTH: LazyLock<RwLock<Arc<Auth>>> = LazyLock::new(Default::default);

tokio::task_local! {
    /// The roles as a block that changed them sees them, until it commits (D58).
    static BLOCK_AUTH: Arc<Auth>;
    /// current_user of the client's statement running, whom the relations it creates belong to.
    static USER: String;
}

/// The roles as the running statement sees them.
pub fn current() -> Arc<Auth> {
    BLOCK_AUTH
        .try_with(Arc::clone)
        .unwrap_or_else(|_| AUTH.read().expect("auth is never poisoned").clone())
}

/// The roles as `block` sees them: those its role statements left, or every session's.
pub fn of_block(block: Option<&TxBlock>) -> Arc<Auth> {
    block
        .and_then(|b| {
            b.changed().into_iter().rev().find_map(|c| match c {
                crate::ddl::Change::Auth(auth) => Some(auth),
                _ => None,
            })
        })
        .unwrap_or_else(|| AUTH.read().expect("auth is never poisoned").clone())
}

/// Runs `f` seeing the roles `auth` (`of_block`), as current_user `user`.
pub async fn scoped<F: std::future::Future>(auth: Arc<Auth>, user: String, f: F) -> F::Output {
    BLOCK_AUTH.scope(auth, USER.scope(user, f)).await
}

/// The oid of current_user, by `auth`; outside a client's statement (a rebalance's DDL), the
/// bootstrap superuser's.
pub fn current_user_oid(auth: &Auth) -> Result<i64> {
    let Ok(user) = USER.try_with(Clone::clone) else {
        return Ok(BOOTSTRAP);
    };
    auth.role(&user).map(|r| r.oid).ok_or_else(|| {
        anyhow!(Refusal::new(
            "42704",
            format!("role \"{user}\" does not exist")
        ))
    })
}

static VERSION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Counts the reloads that changed the roles: plans that read pg_roles hold them (State's
/// catalog_version adds it).
pub fn version() -> u64 {
    VERSION.load(std::sync::atomic::Ordering::Acquire)
}

/// Reads the roles from meta again.
pub async fn reload(meta: &NodePool) -> Result<()> {
    let client = meta.get().await?;
    let auth = Auth::load(&**client).await?;
    let mut current = AUTH.write().expect("auth is never poisoned");
    if **current != auth {
        *current = Arc::new(auth);
        VERSION.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    }
    Ok(())
}

impl PartialEq for Auth {
    fn eq(&self, other: &Self) -> bool {
        self.roles == other.roles
            && self.members == other.members
            && self.settings == other.settings
            && self.objects == other.objects
            && self.defaults == other.defaults
            && self.database == other.database
            && self.types == other.types
    }
}

/// valid_until in microseconds since 1970, infinities as i64's ends.
const VALID_UNTIL: &str = "CASE WHEN valid_until IS NULL THEN NULL \
     WHEN isfinite(valid_until) THEN (extract(epoch FROM valid_until) * 1000000)::bigint \
     WHEN valid_until > 'epoch' THEN 9223372036854775807 ELSE -9223372036854775808 END";

impl Auth {
    pub async fn load(client: &impl GenericClient) -> Result<Self> {
        let roles = client
            .query(
                &format!(
                    "SELECT name, oid, superuser, inherit, createrole, createdb, login, \
                     replication, bypassrls, connlimit, password, {VALID_UNTIL} \
                     FROM strata_roles ORDER BY oid"
                ),
                &[],
            )
            .await?
            .iter()
            .map(|r| Role {
                name: r.get(0),
                oid: r.get(1),
                superuser: r.get(2),
                inherit: r.get(3),
                createrole: r.get(4),
                createdb: r.get(5),
                login: r.get(6),
                replication: r.get(7),
                bypassrls: r.get(8),
                connlimit: r.get(9),
                password: r.get(10),
                valid_until: r.get(11),
            })
            .collect();
        let members = client
            .query(
                "SELECT oid, role, member, grantor, admin, inherit, \"set\" \
                 FROM strata_role_members ORDER BY role, member, grantor",
                &[],
            )
            .await?
            .iter()
            .map(|r| Member {
                oid: r.get(0),
                role: r.get(1),
                member: r.get(2),
                grantor: r.get(3),
                admin: r.get(4),
                inherit: r.get(5),
                set: r.get(6),
            })
            .collect();
        let settings = client
            .query(
                "SELECT database, role, config FROM strata_role_settings \
                 ORDER BY database, role",
                &[],
            )
            .await?
            .iter()
            .map(|r| RoleSettings {
                database: r.get(0),
                role: r.get(1),
                config: r.get(2),
            })
            .collect();
        Ok(Self {
            roles,
            members,
            settings,
            objects: crate::privileges::load(client).await?,
            defaults: crate::privileges::load_defaults(client).await?,
            database: crate::privileges::load_database(client).await?,
            types: Arc::new(crate::udt::load(client).await?),
        })
    }

    /// The owner and ACL of an object: as strata_privileges records them, or as they are for what
    /// it has no row for.
    pub fn object(&self, class: Class, id: i64) -> Object {
        self.objects
            .get(&(class, id))
            .cloned()
            .unwrap_or_else(|| crate::privileges::unrecorded(class))
    }

    pub(crate) fn put_object(&mut self, class: Class, id: i64, object: Object) {
        self.objects.insert((class, id), object);
    }

    pub fn default_acls(&self) -> &[crate::privileges::DefaultAcl] {
        &self.defaults
    }

    /// An entry of pg_default_acl, new or changed, kept in the order of the ids.
    pub(crate) fn put_default(&mut self, entry: crate::privileges::DefaultAcl) {
        match self.defaults.binary_search_by_key(&entry.id, |d| d.id) {
            Ok(at) => self.defaults[at] = entry,
            Err(at) => self.defaults.insert(at, entry),
        }
    }

    pub(crate) fn remove_default(&mut self, id: i64) {
        self.defaults.retain(|d| d.id != id);
    }

    /// ALTER DATABASE's options.
    pub fn database(&self) -> crate::privileges::DatabaseFlags {
        self.database
    }

    pub(crate) fn put_database(&mut self, flags: crate::privileges::DatabaseFlags) {
        self.database = flags;
    }

    /// By oid.
    pub fn roles(&self) -> &[Role] {
        &self.roles
    }

    pub fn members(&self) -> &[Member] {
        &self.members
    }

    pub fn role(&self, name: &str) -> Option<&Role> {
        self.roles.iter().find(|r| r.name == name)
    }

    pub(crate) fn by_oid(&self, oid: i64) -> Option<&Role> {
        self.roles.iter().find(|r| r.oid == oid)
    }

    /// A role's name, for messages; Postgres's for a role gone meanwhile.
    pub(crate) fn name_of(&self, oid: i64) -> String {
        self.by_oid(oid)
            .map_or_else(|| format!("unknown (OID={oid})"), |r| r.name.clone())
    }

    pub(crate) fn superuser(&self, oid: i64) -> bool {
        self.by_oid(oid).is_some_and(|r| r.superuser)
    }

    /// The defaults a login of `role` starts with, the weakest first: every role's in every
    /// database, every role's in this one, the role's, the role's in this one.
    pub fn defaults(&self, role: i64) -> Vec<(String, String)> {
        let mut defaults = Vec::new();
        for (database, of) in [(0, 0), (DATABASE, 0), (0, role), (DATABASE, role)] {
            let found = self
                .settings
                .iter()
                .find(|s| s.database == database && s.role == of);
            for entry in found.iter().flat_map(|s| &s.config) {
                if let Some((name, value)) = entry.split_once('=') {
                    defaults.push((name.to_owned(), value.to_owned()));
                }
            }
        }
        defaults
    }

    /// Postgres's roles_is_member_of: `role`, then the roles it is a member of through grants of
    /// `recurse`'s kind, nearest first; and of them the first that holds ADMIN on `admin_of`.
    fn member_of(
        &self,
        role: i64,
        recurse: Recurse,
        admin_of: Option<i64>,
    ) -> (Vec<i64>, Option<i64>) {
        let mut list = vec![role];
        let mut admin = None;
        let database_owner = self
            .object(Class::Database, crate::privileges::DATABASE)
            .owner;
        let mut i = 0;
        while i < list.len() {
            let member = list[i];
            for m in self.members.iter().filter(|m| m.member == member) {
                if Some(m.role) == admin_of && m.admin && admin.is_none() {
                    admin = Some(member);
                }
                if (recurse == Recurse::Privs && !m.inherit)
                    || (recurse == Recurse::SetRole && !m.set)
                {
                    continue;
                }
                if !list.contains(&m.role) {
                    list.push(m.role);
                }
            }
            // The database's owner is pg_database_owner's implicit member.
            if member == database_owner && !list.contains(&DATABASE_OWNER) {
                list.push(DATABASE_OWNER);
            }
            i += 1;
        }
        (list, admin)
    }

    /// Postgres's roles_is_member_of(ROLERECURSE_PRIVS): `role`, then the roles whose privileges
    /// it has.
    pub(crate) fn privileges_of(&self, role: i64) -> Vec<i64> {
        self.member_of(role, Recurse::Privs, None).0
    }

    pub fn has_privs_of_role(&self, member: i64, role: i64) -> bool {
        member == role
            || self.superuser(member)
            || self
                .member_of(member, Recurse::Privs, None)
                .0
                .contains(&role)
    }

    pub fn member_can_set_role(&self, member: i64, role: i64) -> bool {
        member == role
            || self.superuser(member)
            || self
                .member_of(member, Recurse::SetRole, None)
                .0
                .contains(&role)
    }

    fn is_member_of_role_nosuper(&self, member: i64, role: i64) -> bool {
        member == role
            || self
                .member_of(member, Recurse::Members, None)
                .0
                .contains(&role)
    }

    pub(crate) fn is_member_of_role(&self, member: i64, role: i64) -> bool {
        self.superuser(member) || self.is_member_of_role_nosuper(member, role)
    }

    pub(crate) fn is_admin_of_role(&self, member: i64, role: i64) -> bool {
        if self.superuser(member) {
            return true;
        }
        member != role
            && self
                .member_of(member, Recurse::Members, Some(role))
                .1
                .is_some()
    }

    fn has_admin_privs_of_role(&self, member: i64, role: i64) -> bool {
        if self.superuser(member) {
            return true;
        }
        member != role
            && self
                .member_of(member, Recurse::Privs, Some(role))
                .1
                .is_some()
    }

    fn select_best_admin(&self, member: i64, role: i64) -> Option<i64> {
        if member == role {
            return None;
        }
        self.member_of(member, Recurse::Privs, Some(role)).1
    }

    fn has_createrole(&self, oid: i64) -> bool {
        self.by_oid(oid)
            .is_some_and(|r| r.superuser || r.createrole)
    }
}

// --- Identity -----------------------------------------------------------------------------------

/// The role `user` logs in as, if it may.
pub fn login(auth: &Auth, user: &str) -> Result<Role> {
    let role = auth.role(user).ok_or_else(|| {
        anyhow!(Refusal::new(
            "28000",
            format!("role \"{user}\" does not exist")
        ))
    })?;
    ensure!(
        role.login,
        Refusal::new(
            "28000",
            format!("role \"{user}\" is not permitted to log in")
        )
    );
    Ok(role.clone())
}

/// What `identity` makes of the session of `login`, now `session` (session_user): its new
/// session_user, if it changes, its role (`none`), and whether current_user is then a superuser.
/// As Postgres's check_role and check_session_authorization.
pub fn switch(
    auth: &Auth,
    identity: Identity,
    login: &str,
    session: &str,
) -> Result<(Option<String>, String, bool)> {
    let find = |name: &str| {
        auth.role(name).ok_or_else(|| {
            anyhow!(Refusal::new(
                "22023",
                format!("role \"{name}\" does not exist")
            ))
        })
    };
    match identity {
        Identity::Role(None) => {
            let superuser = auth.role(session).is_some_and(|r| r.superuser);
            Ok((None, "none".to_owned(), superuser))
        }
        Identity::Role(Some(name)) => {
            let target = find(&name)?;
            let member = auth.role(session).map_or(-1, |r| r.oid);
            ensure!(
                auth.member_can_set_role(member, target.oid),
                Refusal::new("42501", format!("permission denied to set role \"{name}\""))
            );
            Ok((None, name, target.superuser))
        }
        Identity::Session(name) => {
            let name = name.unwrap_or_else(|| login.to_owned());
            let target = find(&name)?;
            let login_superuser = auth.role(login).is_some_and(|r| r.superuser);
            ensure!(
                name == login || login_superuser,
                Refusal::new(
                    "42501",
                    format!("permission denied to set session authorization \"{name}\"")
                )
            );
            let superuser = target.superuser;
            Ok((Some(name), "none".to_owned(), superuser))
        }
    }
}

/// SET ROLE and SET SESSION AUTHORIZATION, in all their spellings; None: NONE, DEFAULT.
pub enum Identity {
    Role(Option<String>),
    Session(Option<String>),
}

/// What `set` changes of the session's identity, and whether LOCAL.
pub fn identity(set: &Set) -> Option<(Identity, bool)> {
    match set {
        Set::SetRole {
            context_modifier,
            role_name,
        } => {
            let role = role_name.as_ref().map(ident_name).filter(|n| n != "none");
            let local = matches!(context_modifier, Some(ContextModifier::Local));
            Some((Identity::Role(role), local))
        }
        Set::SetSessionAuthorization(param) => {
            let name = match &param.kind {
                SetSessionAuthorizationParamKind::Default => None,
                SetSessionAuthorizationParamKind::User(ident) => Some(ident_name(ident)),
            };
            let local = matches!(param.scope, ContextModifier::Local);
            Some((Identity::Session(name), local))
        }
        Set::SingleAssignment {
            scope,
            variable,
            values,
            ..
        } => {
            let name = variable.to_string().to_ascii_lowercase();
            let value = match values.as_slice() {
                [Expr::Identifier(i)]
                    if i.quote_style.is_none() && i.value.eq_ignore_ascii_case("default") =>
                {
                    None
                }
                [Expr::Identifier(i)] => Some(ident_name(i)),
                [Expr::Value(v)] => match &v.value {
                    Value::SingleQuotedString(s) => Some(s.clone()),
                    other => Some(other.to_string()),
                },
                _ => return None,
            };
            let local = matches!(scope, Some(ContextModifier::Local));
            match name.as_str() {
                "role" => Some((Identity::Role(value.filter(|v| v != "none")), local)),
                "session_authorization" => Some((Identity::Session(value), local)),
                _ => None,
            }
        }
        _ => None,
    }
}

/// RESET ROLE and RESET SESSION AUTHORIZATION.
pub fn identity_reset(reset: &Reset) -> Option<Identity> {
    let Reset::ConfigurationParameter(name) = reset else {
        return None;
    };
    match name.to_string().to_ascii_lowercase().as_str() {
        "role" => Some(Identity::Role(None)),
        "session_authorization" => Some(Identity::Session(None)),
        _ => None,
    }
}

/// set_config('role' | 'session_authorization', value, …).
pub fn identity_config(name: &str, value: &str) -> Option<Identity> {
    match name {
        "role" => Some(Identity::Role(
            Some(value.to_owned()).filter(|v| v != "none"),
        )),
        "session_authorization" => Some(Identity::Session(Some(value.to_owned()))),
        _ => None,
    }
}

pub(crate) fn ident_name(ident: &Ident) -> String {
    folded(&ident.value, ident.quote_style)
}

// --- Running role statements ----------------------------------------------------------------------

/// Who runs a role statement: current_user and session_user, and the session's TimeZone and
/// DateStyle, which VALID UNTIL is read in.
pub struct Who {
    pub current: String,
    pub session: String,
    pub zone: String,
    pub date_style: String,
    /// What SET … FROM CURRENT takes: the session's value of a parameter, by its name in lower
    /// case.
    pub values: Arc<HashMap<String, String>>,
    /// The one database there is (STRATA_DATABASE).
    pub database: String,
}

/// Runs the role statement `text` in its own meta transaction, or in `block`'s. Returns its
/// command tag.
pub async fn run(
    state: &crate::State,
    block: Option<&TxBlock>,
    who: &Who,
    text: &str,
) -> Result<&'static str> {
    execute(state, block, who, parse_text(text)?).await
}

/// ALTER TABLE or VIEW … OWNER TO, which sqlparser parses: a role statement's transaction, as
/// Postgres's changes of pg_class serialize with those of pg_authid.
pub async fn alter_owner(
    state: &crate::State,
    block: Option<&TxBlock>,
    who: &Who,
    change: crate::privileges::OwnerChange,
) -> Result<&'static str> {
    execute(state, block, who, Command::Owner(change)).await
}

/// ALTER TYPE … OWNER TO, in a role statement's transaction, as `alter_owner`.
pub async fn alter_type_owner(
    state: &crate::State,
    block: Option<&TxBlock>,
    who: &Who,
    name: datafusion::sql::sqlparser::ast::ObjectName,
    owner: Spec,
) -> Result<&'static str> {
    execute(state, block, who, Command::TypeOwner { name, owner }).await
}

/// DROP OWNED's work in meta, in the DDL's meta transaction `tx`: the roles' snapshot after it,
/// and the relations and types (oids) the roles own, which the DDL drops.
pub(crate) async fn revoke_owned(
    tx: &Client,
    state: &crate::State,
    who: &Who,
    roles: Vec<Spec>,
) -> Result<(Auth, Vec<Relation>, Vec<i64>)> {
    let mut writer = Writer::begin(tx, state).await?;
    let me = writer.me(who);
    let (owned, types) = writer.drop_owned(&me, roles).await?;
    Ok((writer.auth, owned, types))
}

async fn execute(
    state: &crate::State,
    block: Option<&TxBlock>,
    who: &Who,
    command: Command,
) -> Result<&'static str> {
    let tag = command.tag();
    // PreventInTransactionBlock, before the database is looked up.
    if let Command::Database(crate::privileges::DatabaseChange {
        action: crate::privileges::DatabaseAction::Tablespace(_),
        ..
    }) = &command
    {
        ensure!(
            block.is_none(),
            Refusal::new(
                "25001",
                "ALTER DATABASE SET TABLESPACE cannot run inside a transaction block"
            )
        );
    }
    if let Command::DropOwned { roles, cascade } = command {
        crate::ddl::drop_owned(state, block, who, roles, cascade).await?;
        return Ok(tag);
    }
    match block {
        None => {
            let tx = Tx::begin(&state.meta.pool).await?;
            let applied = async {
                let mut writer = Writer::begin(tx.client(), state).await?;
                writer.apply(who, command).await
            }
            .await;
            match applied {
                Ok(()) => tx.commit().await?,
                Err(e) => {
                    let _ = tx.rollback().await;
                    return Err(e);
                }
            }
            state.sessions.auth_changed().await;
        }
        Some(block) => {
            let meta = block.meta(crate::ddl::begin_meta(state)).await?;
            let mut writer = Writer::begin(meta.client(), state).await?;
            writer.apply(who, command).await?;
            block.change(crate::ddl::Change::Auth(Arc::new(writer.auth)));
        }
    }
    Ok(tag)
}

/// Applies role statements to meta and to its own copy of the roles, which the statement's later
/// steps read, as Postgres's CommandCounterIncrement lets them.
pub(crate) struct Writer<'a> {
    pub(crate) tx: &'a Client,
    pub(crate) state: &'a crate::State,
    pub(crate) auth: Auth,
}

/// What REVOKE does to a grant (Postgres's RevokeRoleGrantAction).
#[derive(Clone, Copy, PartialEq)]
enum Action {
    Noop,
    Delete,
    RemoveAdmin,
    RemoveInherit,
    RemoveSet,
}

pub(crate) fn denied(message: impl Into<String>, detail: impl Into<String>) -> anyhow::Error {
    anyhow!(Refusal::new("42501", message).detail(detail))
}

fn reserved(name: &str) -> bool {
    name.starts_with("pg_")
}

impl<'a> Writer<'a> {
    async fn begin(tx: &'a Client, state: &'a crate::State) -> Result<Self> {
        // One role statement at a time, as Postgres's locks on pg_authid serialize them; reads
        // (Auth::load, ACCESS SHARE) go on.
        tx.batch_execute("LOCK TABLE strata_roles IN EXCLUSIVE MODE")
            .await?;
        let auth = Auth::load(tx).await?;
        Ok(Self { tx, state, auth })
    }

    fn me(&self, who: &Who) -> Me {
        // A role dropped meanwhile by another session: no attributes, as Postgres finds none.
        let current = self.auth.role(&who.current).map_or(-1, |r| r.oid);
        let session = self.auth.role(&who.session).map_or(-1, |r| r.oid);
        Me { current, session }
    }

    async fn apply(&mut self, who: &Who, command: Command) -> Result<()> {
        let me = self.me(who);
        match command {
            Command::Create {
                kind,
                name,
                options,
            } => self.create(&me, kind, name, options, who).await,
            Command::Alter {
                role,
                options,
                drop_members,
            } => self.alter(&me, role, options, drop_members, who).await,
            Command::Rename { name, to } => self.rename(&me, &name, to).await,
            Command::Setting {
                role,
                database,
                setting,
            } => self.setting(&me, role, database, setting, who).await,
            Command::Drop { if_exists, roles } => self.drop(&me, if_exists, roles).await,
            Command::Grant {
                roles,
                members,
                options,
                granted_by,
            } => {
                self.grant_or_revoke(&me, true, roles, members, options, granted_by, false)
                    .await
            }
            Command::Revoke {
                roles,
                members,
                option,
                granted_by,
                cascade,
            } => {
                self.grant_or_revoke(&me, false, roles, members, option, granted_by, cascade)
                    .await
            }
            Command::Objects(grant) => self.grant_objects(&me, grant).await,
            Command::Owner(change) => self.change_owner(&me, change).await,
            Command::TypeOwner { name, owner } => {
                self.change_type_owner(&me, &name, owner, &who.database)
                    .await
            }
            Command::DatabaseSetting { database, setting } => {
                self.setting(&me, None, Some(database), setting, who).await
            }
            Command::Database(change) => self.alter_database(&me, &who.database, change).await,
            Command::Reassign { roles, to } => self.reassign_owned(&me, roles, to).await,
            Command::DefaultPrivileges(stmt) => self.alter_default_privileges(&me, stmt).await,
            Command::DropOwned { .. } => unreachable!("execute runs DROP OWNED through ddl.rs"),
        }
    }

    /// Postgres's DropOwnedObjects and shdepDropOwned, but for the relations, which it returns
    /// for the caller to drop: each role's privileges are revoked from it (RemoveRoleFromObjectACL)
    /// and the memberships it granted go. Built-in roles are pinned: nothing records what depends
    /// on them.
    async fn drop_owned(&mut self, me: &Me, specs: Vec<Spec>) -> Result<(Vec<Relation>, Vec<i64>)> {
        let oids = self.spec_oids(me, &specs)?;
        for &oid in &oids {
            if !self.auth.has_privs_of_role(me.current, oid) {
                return Err(denied(
                    "permission denied to drop objects",
                    format!(
                        "Only roles with privileges of role \"{}\" may drop objects owned by it.",
                        self.auth.name_of(oid)
                    ),
                ));
            }
        }
        let (mut owned, mut types): (Vec<Relation>, Vec<i64>) = (Vec::new(), Vec::new());
        for oid in oids {
            let name = self.auth.name_of(oid);
            ensure!(
                oid >= FIRST_NORMAL,
                Refusal::new(
                    "2BP01",
                    format!(
                        "cannot drop objects owned by role {name} because they are required by \
                         the database system"
                    )
                )
            );
            self.revoke_from(me, oid, &name).await?;
            self.drop_defaults(oid).await?;
            let granted: Vec<i64> = (self.auth.members.iter())
                .filter(|m| m.grantor == oid)
                .map(|m| m.oid)
                .collect();
            for member in granted {
                self.delete_member(member).await?;
            }
            for r in crate::privileges::relations(self.tx).await? {
                if self.auth.object(Class::Relation, r.created).owner == oid
                    && !owned.iter().any(|o| o.created == r.created)
                {
                    owned.push(r);
                }
            }
            for t in self.auth.types.iter() {
                if self.auth.object(Class::Type, t.oid).owner == oid && !types.contains(&t.oid) {
                    types.push(t.oid);
                }
            }
        }
        Ok((owned, types))
    }

    /// Postgres's get_rolespec_oid.
    pub(crate) fn spec_oid(&self, me: &Me, spec: &Spec) -> Result<i64> {
        let oid = match spec {
            Spec::Name(name) => {
                return self.auth.role(name).map(|r| r.oid).ok_or_else(|| {
                    anyhow!(Refusal::new(
                        "42704",
                        format!("role \"{name}\" does not exist")
                    ))
                });
            }
            Spec::CurrentRole | Spec::CurrentUser => me.current,
            Spec::SessionUser => me.session,
            Spec::Public => bail!(Refusal::new("42704", "role \"public\" does not exist")),
        };
        ensure!(
            self.auth.by_oid(oid).is_some(),
            "cache lookup failed for role {oid}"
        );
        Ok(oid)
    }

    fn spec_oids(&self, me: &Me, specs: &[Spec]) -> Result<Vec<i64>> {
        specs.iter().map(|s| self.spec_oid(me, s)).collect()
    }

    fn role_of(&self, oid: i64) -> Result<Role> {
        self.auth
            .by_oid(oid)
            .cloned()
            .with_context(|| format!("cache lookup failed for role {oid}"))
    }

    async fn create(
        &mut self,
        me: &Me,
        kind: Kind,
        name: String,
        o: Options,
        who: &Who,
    ) -> Result<()> {
        if o.sysid {
            raise_notice("SYSID can no longer be specified", None);
        }
        if let Some(limit) = o.connlimit {
            ensure!(
                limit >= -1,
                Refusal::new("22023", format!("invalid connection limit: {limit}"))
            );
        }
        let cur = self.auth.by_oid(me.current).cloned();
        let cur_super = cur.as_ref().is_some_and(|r| r.superuser);
        if !cur_super {
            let has = |f: fn(&Role) -> bool| cur.as_ref().is_some_and(f);
            let refuse = |attribute: &str| {
                denied(
                    "permission denied to create role",
                    format!(
                        "Only roles with the {attribute} attribute may create roles with the \
                         {attribute} attribute."
                    ),
                )
            };
            if !has(|r| r.createrole) {
                return Err(denied(
                    "permission denied to create role",
                    "Only roles with the CREATEROLE attribute may create roles.",
                ));
            }
            if o.superuser == Some(true) {
                return Err(refuse("SUPERUSER"));
            }
            if o.createdb == Some(true) && !has(|r| r.createdb) {
                return Err(refuse("CREATEDB"));
            }
            if o.replication == Some(true) && !has(|r| r.replication) {
                return Err(refuse("REPLICATION"));
            }
            if o.bypassrls == Some(true) && !has(|r| r.bypassrls) {
                return Err(refuse("BYPASSRLS"));
            }
        }
        ensure!(
            !reserved(&name),
            Refusal::new("42939", format!("role name \"{name}\" is reserved"))
                .detail("Role names starting with \"pg_\" are reserved.")
        );
        ensure!(
            self.auth.role(&name).is_none(),
            Refusal::new("42710", format!("role \"{name}\" already exists"))
        );
        let valid_until = match &o.valid_until {
            Some(text) => Some(self.timestamp(text, who).await?),
            None => None,
        };
        let oid = self.new_oid().await?;
        let role = Role {
            name: name.clone(),
            oid,
            superuser: o.superuser.unwrap_or(false),
            inherit: o.inherit.unwrap_or(true),
            createrole: o.createrole.unwrap_or(false),
            createdb: o.createdb.unwrap_or(false),
            login: o.login.unwrap_or(kind == Kind::User),
            replication: o.replication.unwrap_or(false),
            bypassrls: o.bypassrls.unwrap_or(false),
            connlimit: o.connlimit.unwrap_or(-1),
            password: password(o.password.flatten()),
            valid_until,
        };
        self.insert_role(&role).await?;
        let defaults = GrantOptions::default();
        let this = vec![Spec::Name(name.clone())];
        for spec in o.add_to.iter().flatten() {
            let old = self.spec_oid(me, spec)?;
            let old_name = self.auth.name_of(old);
            self.check_membership_authorization(me.current, old, true)?;
            self.add_members(me.current, &old_name, old, &this, &[oid], None, defaults)
                .await?;
        }
        // A CREATEROLE user administers the roles it creates; the bootstrap superuser granted
        // that, so the user cannot revoke it.
        if !cur_super {
            let admin = GrantOptions {
                admin: Some(true),
                inherit: Some(false),
                set: Some(false),
            };
            self.add_members(
                BOOTSTRAP,
                &name,
                oid,
                &[Spec::CurrentRole],
                &[me.current],
                Some(BOOTSTRAP),
                admin,
            )
            .await?;
        }
        let members = o.members.unwrap_or_default();
        let ids = self.spec_oids(me, &members)?;
        self.add_members(me.current, &name, oid, &members, &ids, None, defaults)
            .await?;
        let admins = o.admins.unwrap_or_default();
        let ids = self.spec_oids(me, &admins)?;
        let admin = GrantOptions {
            admin: Some(true),
            ..defaults
        };
        self.add_members(me.current, &name, oid, &admins, &ids, None, admin)
            .await
    }

    async fn alter(
        &mut self,
        me: &Me,
        spec: Spec,
        o: Options,
        drop_members: bool,
        who: &Who,
    ) -> Result<()> {
        check_name(&spec)?;
        if let Some(limit) = o.connlimit {
            ensure!(
                limit >= -1,
                Refusal::new("22023", format!("invalid connection limit: {limit}"))
            );
        }
        let oid = self.spec_oid(me, &spec)?;
        let mut role = self.role_of(oid)?;
        let cur = self.auth.by_oid(me.current).cloned();
        let cur_super = cur.as_ref().is_some_and(|r| r.superuser);
        if !cur_super && role.superuser {
            return Err(denied(
                "permission denied to alter role",
                "Only roles with the SUPERUSER attribute may alter roles with the SUPERUSER \
                 attribute.",
            ));
        }
        if !cur_super && o.superuser.is_some() {
            return Err(denied(
                "permission denied to alter role",
                "Only roles with the SUPERUSER attribute may change the SUPERUSER attribute.",
            ));
        }
        if !self.auth.has_createrole(me.current) || !self.auth.is_admin_of_role(me.current, oid) {
            if o.inherit.is_some()
                || o.createrole.is_some()
                || o.createdb.is_some()
                || o.login.is_some()
                || o.connlimit.is_some()
                || o.valid_until.is_some()
                || o.replication.is_some()
                || o.bypassrls.is_some()
            {
                return Err(denied(
                    "permission denied to alter role",
                    format!(
                        "Only roles with the CREATEROLE attribute and the ADMIN option on role \
                         \"{}\" may alter this role.",
                        role.name
                    ),
                ));
            }
            if o.password.is_some() && oid != me.current {
                return Err(denied(
                    "permission denied to alter role",
                    "To change another role's password, the current user must have the \
                     CREATEROLE attribute and the ADMIN option on the role.",
                ));
            }
        } else if !cur_super {
            let has = |f: fn(&Role) -> bool| cur.as_ref().is_some_and(f);
            for (given, held, attribute) in [
                (o.createdb.is_some(), has(|r| r.createdb), "CREATEDB"),
                (
                    o.replication.is_some(),
                    has(|r| r.replication),
                    "REPLICATION",
                ),
                (o.bypassrls.is_some(), has(|r| r.bypassrls), "BYPASSRLS"),
            ] {
                if given && !held {
                    return Err(denied(
                        "permission denied to alter role",
                        format!(
                            "Only roles with the {attribute} attribute may change the {attribute} \
                             attribute."
                        ),
                    ));
                }
            }
        }
        if o.members.is_some() && !self.auth.has_admin_privs_of_role(me.current, oid) {
            return Err(denied(
                "permission denied to alter role",
                format!(
                    "Only roles with the ADMIN option on role \"{}\" may add or drop members.",
                    role.name
                ),
            ));
        }
        if let Some(text) = &o.valid_until {
            role.valid_until = Some(self.timestamp(text, who).await?);
        }
        if let Some(superuser) = o.superuser {
            ensure!(
                superuser || oid != BOOTSTRAP,
                Refusal::unsupported("permission denied to alter role")
                    .detail("The bootstrap superuser must have the SUPERUSER attribute.")
            );
            role.superuser = superuser;
        }
        let set = |slot: &mut bool, value: Option<bool>| {
            if let Some(value) = value {
                *slot = value;
            }
        };
        set(&mut role.inherit, o.inherit);
        set(&mut role.createrole, o.createrole);
        set(&mut role.createdb, o.createdb);
        set(&mut role.login, o.login);
        set(&mut role.replication, o.replication);
        set(&mut role.bypassrls, o.bypassrls);
        if let Some(limit) = o.connlimit {
            role.connlimit = limit;
        }
        if let Some(given) = o.password {
            role.password = password(given);
        }
        let name = role.name.clone();
        self.update_role(&role).await?;
        if let Some(members) = o.members {
            let ids = self.spec_oids(me, &members)?;
            let defaults = GrantOptions::default();
            if drop_members {
                self.remove_members(
                    me.current, &name, oid, &members, &ids, None, defaults, false,
                )
                .await?;
            } else {
                self.add_members(me.current, &name, oid, &members, &ids, None, defaults)
                    .await?;
            }
        }
        Ok(())
    }

    async fn rename(&mut self, me: &Me, name: &str, to: String) -> Result<()> {
        let mut role = self.auth.role(name).cloned().ok_or_else(|| {
            anyhow!(Refusal::new(
                "42704",
                format!("role \"{name}\" does not exist")
            ))
        })?;
        ensure!(
            role.oid != me.session,
            Refusal::unsupported("session user cannot be renamed")
        );
        ensure!(
            role.oid != me.current,
            Refusal::unsupported("current user cannot be renamed")
        );
        for name in [name, to.as_str()] {
            ensure!(
                !reserved(name),
                Refusal::new("42939", format!("role name \"{name}\" is reserved"))
                    .detail("Role names starting with \"pg_\" are reserved.")
            );
        }
        ensure!(
            self.auth.role(&to).is_none(),
            Refusal::new("42710", format!("role \"{to}\" already exists"))
        );
        if role.superuser {
            if !self.auth.superuser(me.current) {
                return Err(denied(
                    "permission denied to rename role",
                    "Only roles with the SUPERUSER attribute may rename roles with the SUPERUSER \
                     attribute.",
                ));
            }
        } else if !self.auth.has_createrole(me.current)
            || !self.auth.is_admin_of_role(me.current, role.oid)
        {
            return Err(denied(
                "permission denied to rename role",
                format!(
                    "Only roles with the CREATEROLE attribute and the ADMIN option on role \
                     \"{name}\" may rename this role."
                ),
            ));
        }
        // MD5 salts with the role's name.
        if role.password.as_deref().is_some_and(is_md5) {
            role.password = None;
            raise_notice("MD5 password cleared because of role rename", None);
        }
        role.name = to;
        self.update_role(&role).await
    }

    async fn setting(
        &mut self,
        me: &Me,
        spec: Option<Spec>,
        database: Option<String>,
        setting: Setting,
        who: &Who,
    ) -> Result<()> {
        let mut role = 0;
        if let Some(spec) = &spec {
            check_name(spec)?;
            let target = self.role_of(self.spec_oid(me, spec)?)?;
            if target.superuser {
                if !self.auth.superuser(me.current) {
                    return Err(denied(
                        "permission denied to alter role",
                        "Only roles with the SUPERUSER attribute may alter roles with the \
                         SUPERUSER attribute.",
                    ));
                }
            } else if (!self.auth.has_createrole(me.current)
                || !self.auth.is_admin_of_role(me.current, target.oid))
                && target.oid != me.current
            {
                return Err(denied(
                    "permission denied to alter role",
                    format!(
                        "Only roles with the CREATEROLE attribute and the ADMIN option on role \
                         \"{}\" may alter this role.",
                        target.name
                    ),
                ));
            }
            role = target.oid;
        }
        let mut db = 0;
        if let Some(database) = &database {
            ensure!(
                *database == who.database,
                Refusal::new("3D000", format!("database \"{database}\" does not exist"))
            );
            // As ALTER DATABASE … SET, which ALTER ROLE ALL IN DATABASE is.
            let owner = (self.auth)
                .object(Class::Database, crate::privileges::DATABASE)
                .owner;
            ensure!(
                spec.is_some() || self.auth.has_privs_of_role(me.current, owner),
                Refusal::new("42501", format!("must be owner of database {database}"))
            );
            db = DATABASE;
        }
        if spec.is_none() && database.is_none() && !self.auth.superuser(me.current) {
            return Err(denied(
                "permission denied to alter setting",
                "Only roles with the SUPERUSER attribute may alter settings globally.",
            ));
        }
        let mut config = self
            .auth
            .settings
            .iter()
            .find(|s| s.database == db && s.role == role)
            .map(|s| s.config.clone())
            .unwrap_or_default();
        let entry_name = |entry: &String| {
            entry
                .split_once('=')
                .map_or(entry.clone(), |(n, _)| n.to_owned())
        };
        let superuser = self.auth.superuser(me.current);
        match setting {
            Setting::ResetAll => config.clear(),
            Setting::Reset(name) | Setting::Set(name, SetValue::To(None)) => {
                // As Postgres's AlterSetting, a RESET of what is not stored checks nothing.
                let stored = config
                    .iter()
                    .any(|e| entry_name(e).eq_ignore_ascii_case(&name));
                let name = crate::settings::validate(&name, None, superuser || !stored)?;
                config.retain(|e| !entry_name(e).eq_ignore_ascii_case(&name));
            }
            Setting::Set(name, value) => {
                let value = match value {
                    SetValue::To(Some(values)) => flatten(&name, &values),
                    SetValue::Current => who
                        .values
                        .get(&name.to_ascii_lowercase())
                        .cloned()
                        .ok_or_else(|| {
                            anyhow!(Refusal::new(
                                "42704",
                                format!("unrecognized configuration parameter \"{name}\"")
                            ))
                        })?,
                    SetValue::To(None) => unreachable!("matched above"),
                };
                let name = crate::settings::validate(&name, Some(&value), superuser)?;
                let entry = format!("{name}={value}");
                match config
                    .iter_mut()
                    .find(|e| entry_name(e).eq_ignore_ascii_case(&name))
                {
                    Some(old) => *old = entry,
                    None => config.push(entry),
                }
            }
        }
        self.put_settings(db, role, config).await
    }

    async fn drop(&mut self, me: &Me, if_exists: bool, specs: Vec<Spec>) -> Result<()> {
        if !self.auth.has_createrole(me.current) {
            return Err(denied(
                "permission denied to drop role",
                "Only roles with the CREATEROLE attribute and the ADMIN option on the target roles \
                 may drop roles.",
            ));
        }
        let mut dropped = Vec::new();
        for spec in specs {
            let Spec::Name(name) = spec else {
                bail!(Refusal::new(
                    "22023",
                    "cannot use special role specifier in DROP ROLE"
                ));
            };
            let Some(role) = self.auth.role(&name).cloned() else {
                ensure!(
                    if_exists,
                    Refusal::new("42704", format!("role \"{name}\" does not exist"))
                );
                raise_notice(format!("role \"{name}\" does not exist, skipping"), None);
                continue;
            };
            ensure!(
                role.oid != me.current,
                Refusal::new("55006", "current user cannot be dropped")
            );
            ensure!(
                role.oid != me.session,
                Refusal::new("55006", "session user cannot be dropped")
            );
            if role.superuser && !self.auth.superuser(me.current) {
                return Err(denied(
                    "permission denied to drop role",
                    "Only roles with the SUPERUSER attribute may drop roles with the SUPERUSER \
                     attribute.",
                ));
            }
            if !self.auth.is_admin_of_role(me.current, role.oid) {
                return Err(denied(
                    "permission denied to drop role",
                    format!(
                        "Only roles with the CREATEROLE attribute and the ADMIN option on role \
                         \"{name}\" may drop this role."
                    ),
                ));
            }
            // Its memberships, either way, go with it; grants it made stop the drop below.
            let gone: Vec<i64> = (self.auth.members.iter())
                .filter(|m| m.role == role.oid || m.member == role.oid)
                .map(|m| m.oid)
                .collect();
            for oid in gone {
                self.delete_member(oid).await?;
            }
            if !dropped.contains(&role.oid) {
                dropped.push(role.oid);
            }
        }
        for oid in dropped {
            let role = self.role_of(oid)?;
            ensure!(
                oid >= FIRST_NORMAL,
                Refusal::new(
                    "2BP01",
                    format!(
                        "cannot drop role {} because it is required by the database system",
                        role.name
                    )
                )
            );
            // Postgres's checkSharedDependencies: by the oid of what depends on the role.
            let mut depending: Vec<((i64, u32), String)> = (self.auth.members.iter())
                .filter(|m| m.grantor == oid)
                .map(|m| {
                    let line = format!(
                        "privileges for membership of role {} in role {}",
                        self.auth.name_of(m.member),
                        self.auth.name_of(m.role)
                    );
                    ((m.oid, 0), line)
                })
                .collect();
            let relations = crate::privileges::relations(self.tx).await?;
            depending.extend(crate::privileges::dependencies(
                &self.auth,
                &self.state.database(),
                &relations,
                oid,
            ));
            depending.sort_by_key(|(oid, _)| *oid);
            let depending: Vec<String> = depending.into_iter().map(|(_, line)| line).collect();
            ensure!(
                depending.is_empty(),
                Refusal::new(
                    "2BP01",
                    format!(
                        "role \"{}\" cannot be dropped because some objects depend on it",
                        role.name
                    )
                )
                .detail(depending.join("\n"))
            );
            self.delete_role(oid).await?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn grant_or_revoke(
        &mut self,
        me: &Me,
        grant: bool,
        roles: Vec<Granted>,
        members: Vec<Spec>,
        options: GrantOptions,
        granted_by: Option<Spec>,
        cascade: bool,
    ) -> Result<()> {
        let grantor = granted_by
            .map(|spec| self.spec_oid(me, &spec))
            .transpose()?;
        let ids = self.spec_oids(me, &members)?;
        for granted in roles {
            ensure!(
                !granted.columns,
                Refusal::new(
                    "0LP01",
                    "column names cannot be included in GRANT/REVOKE ROLE"
                )
            );
            let role = self
                .auth
                .role(&granted.name)
                .map(|r| r.oid)
                .ok_or_else(|| {
                    anyhow!(Refusal::new(
                        "42704",
                        format!("role \"{}\" does not exist", granted.name)
                    ))
                })?;
            self.check_membership_authorization(me.current, role, grant)?;
            let name = self.auth.name_of(role);
            if grant {
                self.add_members(me.current, &name, role, &members, &ids, grantor, options)
                    .await?;
            } else {
                self.remove_members(
                    me.current, &name, role, &members, &ids, grantor, options, cascade,
                )
                .await?;
            }
        }
        Ok(())
    }

    /// Postgres's check_role_membership_authorization.
    fn check_membership_authorization(&self, current: i64, role: i64, grant: bool) -> Result<()> {
        let name = self.auth.name_of(role);
        if grant && role == DATABASE_OWNER {
            bail!(Refusal::new(
                "XX000",
                format!("role \"{name}\" cannot have explicit members")
            ));
        }
        let verb = if grant { "grant" } else { "revoke" };
        if self.auth.superuser(role) {
            if !self.auth.superuser(current) {
                return Err(denied(
                    format!("permission denied to {verb} role \"{name}\""),
                    format!(
                        "Only roles with the SUPERUSER attribute may {verb} roles with the \
                         SUPERUSER attribute."
                    ),
                ));
            }
        } else if !self.auth.has_admin_privs_of_role(current, role) {
            return Err(denied(
                format!("permission denied to {verb} role \"{name}\""),
                format!(
                    "Only roles with the ADMIN option on role \"{name}\" may {verb} this role."
                ),
            ));
        }
        Ok(())
    }

    /// Postgres's check_role_grantor: the grantor a grant is recorded with.
    fn check_grantor(
        &self,
        current: i64,
        role: i64,
        grantor: Option<i64>,
        grant: bool,
    ) -> Result<i64> {
        let Some(grantor) = grantor else {
            if self.auth.superuser(current) {
                return Ok(BOOTSTRAP);
            }
            return self
                .auth
                .select_best_admin(current, role)
                .context("no possible grantors");
        };
        let name = self.auth.name_of(grantor);
        if grant {
            if !self.auth.has_privs_of_role(current, grantor) {
                return Err(denied(
                    format!("permission denied to grant privileges as role \"{name}\""),
                    format!(
                        "Only roles with privileges of role \"{name}\" may grant privileges as \
                         this role."
                    ),
                ));
            }
            if grantor != BOOTSTRAP && self.auth.select_best_admin(grantor, role) != Some(grantor) {
                return Err(denied(
                    format!("permission denied to grant privileges as role \"{name}\""),
                    format!(
                        "The grantor must have the ADMIN option on role \"{}\".",
                        self.auth.name_of(role)
                    ),
                ));
            }
        } else if !self.auth.has_privs_of_role(current, grantor) {
            return Err(denied(
                format!("permission denied to revoke privileges granted by role \"{name}\""),
                format!(
                    "Only roles with privileges of role \"{name}\" may revoke privileges granted \
                     by this role."
                ),
            ));
        }
        Ok(grantor)
    }

    /// Postgres's AddRoleMems.
    #[allow(clippy::too_many_arguments)]
    async fn add_members(
        &mut self,
        current: i64,
        role_name: &str,
        role: i64,
        specs: &[Spec],
        ids: &[i64],
        grantor: Option<i64>,
        options: GrantOptions,
    ) -> Result<()> {
        let grantor = self.check_grantor(current, role, grantor, true)?;
        for (spec, &member) in specs.iter().zip(ids) {
            ensure!(
                member != DATABASE_OWNER,
                Refusal::new(
                    "XX000",
                    format!(
                        "role \"{}\" cannot be a member of any role",
                        self.spec_name(spec, member)
                    )
                )
            );
            ensure!(
                !self.auth.is_member_of_role_nosuper(role, member),
                Refusal::new(
                    "0LP01",
                    format!(
                        "role \"{role_name}\" is a member of role \"{}\"",
                        self.spec_name(spec, member)
                    )
                )
            );
        }
        // Granting ADMIN back to one's own grantor would make a cycle REVOKE … CASCADE cannot
        // undo.
        if options.admin == Some(true) && grantor != BOOTSTRAP {
            let grants: Vec<Member> = self.grants_of(role);
            let mut actions = vec![Action::Noop; grants.len()];
            for &member in ids {
                ensure!(
                    member != BOOTSTRAP,
                    Refusal::new(
                        "0LP01",
                        "ADMIN option cannot be granted back to your own grantor"
                    )
                );
                for i in 0..grants.len() {
                    if grants[i].member == member {
                        plan_recursive_revoke(&grants, &mut actions, i, false, true)?;
                    }
                }
            }
            let kept = (0..grants.len()).any(|i| {
                actions[i] == Action::Noop && grants[i].member == grantor && grants[i].admin
            });
            ensure!(
                kept,
                Refusal::new(
                    "0LP01",
                    "ADMIN option cannot be granted back to your own grantor"
                )
            );
        }
        for (spec, &member) in specs.iter().zip(ids) {
            let found = self
                .auth
                .members
                .iter()
                .find(|m| m.role == role && m.member == member && m.grantor == grantor)
                .cloned();
            match found {
                Some(mut grant) => {
                    let mut changed = false;
                    for (given, held) in [
                        (options.admin, &mut grant.admin),
                        (options.inherit, &mut grant.inherit),
                        (options.set, &mut grant.set),
                    ] {
                        if let Some(given) = given
                            && *held != given
                        {
                            *held = given;
                            changed = true;
                        }
                    }
                    if !changed {
                        raise_notice(
                            format!(
                                "role \"{}\" has already been granted membership in role \
                                 \"{role_name}\" by role \"{}\"",
                                self.spec_name(spec, member),
                                self.auth.name_of(grantor)
                            ),
                            None,
                        );
                        continue;
                    }
                    self.update_member(&grant).await?;
                }
                None => {
                    let inherit = match options.inherit {
                        Some(inherit) => inherit,
                        None => self.role_of(member)?.inherit,
                    };
                    let grant = Member {
                        oid: self.new_oid().await?,
                        role,
                        member,
                        grantor,
                        admin: options.admin.unwrap_or(false),
                        inherit,
                        set: options.set.unwrap_or(true),
                    };
                    self.insert_member(grant).await?;
                }
            }
        }
        Ok(())
    }

    /// Postgres's DelRoleMems.
    #[allow(clippy::too_many_arguments)]
    async fn remove_members(
        &mut self,
        current: i64,
        role_name: &str,
        role: i64,
        specs: &[Spec],
        ids: &[i64],
        grantor: Option<i64>,
        option: GrantOptions,
        cascade: bool,
    ) -> Result<()> {
        let grantor = self.check_grantor(current, role, grantor, false)?;
        let grants = self.grants_of(role);
        let mut actions = vec![Action::Noop; grants.len()];
        for (spec, &member) in specs.iter().zip(ids) {
            let Some(i) = grants
                .iter()
                .position(|g| g.member == member && g.grantor == grantor)
            else {
                raise_warning(format!(
                    "role \"{}\" has not been granted membership in role \"{role_name}\" by role \
                     \"{}\"",
                    self.spec_name(spec, member),
                    self.auth.name_of(grantor)
                ));
                continue;
            };
            if option.inherit.is_some() {
                actions[i] = Action::RemoveInherit;
            } else if option.set.is_some() {
                actions[i] = Action::RemoveSet;
            } else {
                plan_recursive_revoke(&grants, &mut actions, i, option.admin.is_some(), cascade)?;
            }
        }
        for (grant, action) in grants.into_iter().zip(actions) {
            let mut grant = grant;
            match action {
                Action::Noop => continue,
                Action::Delete => {
                    self.delete_member(grant.oid).await?;
                    continue;
                }
                Action::RemoveAdmin => grant.admin = false,
                Action::RemoveInherit => grant.inherit = false,
                Action::RemoveSet => grant.set = false,
            }
            self.update_member(&grant).await?;
        }
        Ok(())
    }

    /// The grants of membership in `role`, as Postgres lists them.
    fn grants_of(&self, role: i64) -> Vec<Member> {
        (self.auth.members.iter())
            .filter(|m| m.role == role)
            .cloned()
            .collect()
    }

    /// Postgres's get_rolespec_name, of a spec already looked up.
    fn spec_name(&self, _spec: &Spec, oid: i64) -> String {
        self.auth.name_of(oid)
    }

    /// VALID UNTIL's text as a timestamp with time zone, read in the session's zone and DateStyle,
    /// as Postgres reads it: by meta, apart from the statement's transaction.
    async fn timestamp(&self, text: &str, who: &Who) -> Result<i64> {
        let tx = Tx::begin(&self.state.meta.pool).await?;
        let read = self.read_timestamp(tx.client(), text, who).await;
        let _ = tx.rollback().await;
        read
    }

    async fn read_timestamp(&self, tx: &Client, text: &str, who: &Who) -> Result<i64> {
        tx.execute(
            "SELECT set_config('TimeZone', $1, true), set_config('DateStyle', $2, true)",
            &[&who.zone, &who.date_style],
        )
        .await?;
        let row = tx
            .query_one(
                &format!(
                    "SELECT {} FROM (SELECT $1::text::timestamptz AS valid_until) t",
                    VALID_UNTIL
                ),
                &[&text],
            )
            .await?;
        Ok(row.get(0))
    }

    async fn new_oid(&self) -> Result<i64> {
        let row = self
            .tx
            .query_one(
                &format!("SELECT {FIRST_NORMAL} + nextval('strata_table_incarnation')"),
                &[],
            )
            .await?;
        Ok(row.get(0))
    }

    async fn insert_role(&mut self, r: &Role) -> Result<()> {
        self.tx
            .execute(
                "INSERT INTO strata_roles (name, oid, superuser, inherit, createrole, createdb, \
                 login, replication, bypassrls, connlimit, password) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
                &[
                    &r.name,
                    &r.oid,
                    &r.superuser,
                    &r.inherit,
                    &r.createrole,
                    &r.createdb,
                    &r.login,
                    &r.replication,
                    &r.bypassrls,
                    &r.connlimit,
                    &r.password,
                ],
            )
            .await?;
        self.write_valid_until(r).await?;
        self.auth.roles.push(r.clone());
        Ok(())
    }

    async fn update_role(&mut self, r: &Role) -> Result<()> {
        self.tx
            .execute(
                "UPDATE strata_roles SET name = $2, superuser = $3, inherit = $4, \
                 createrole = $5, createdb = $6, login = $7, replication = $8, bypassrls = $9, \
                 connlimit = $10, password = $11 WHERE oid = $1",
                &[
                    &r.oid,
                    &r.name,
                    &r.superuser,
                    &r.inherit,
                    &r.createrole,
                    &r.createdb,
                    &r.login,
                    &r.replication,
                    &r.bypassrls,
                    &r.connlimit,
                    &r.password,
                ],
            )
            .await?;
        self.write_valid_until(r).await?;
        if let Some(old) = self.auth.roles.iter_mut().find(|o| o.oid == r.oid) {
            *old = r.clone();
        }
        Ok(())
    }

    async fn write_valid_until(&self, r: &Role) -> Result<()> {
        self.tx
            .execute(
                "UPDATE strata_roles SET valid_until = CASE \
                 WHEN $2::bigint IS NULL THEN NULL \
                 WHEN $2 = 9223372036854775807 THEN 'infinity'::timestamptz \
                 WHEN $2 = -9223372036854775808 THEN '-infinity'::timestamptz \
                 ELSE 'epoch'::timestamptz + $2 * interval '1 microsecond' END WHERE oid = $1",
                &[&r.oid, &r.valid_until],
            )
            .await?;
        Ok(())
    }

    async fn delete_role(&mut self, oid: i64) -> Result<()> {
        self.tx
            .execute("DELETE FROM strata_role_settings WHERE role = $1", &[&oid])
            .await?;
        self.tx
            .execute("DELETE FROM strata_roles WHERE oid = $1", &[&oid])
            .await?;
        self.auth.roles.retain(|r| r.oid != oid);
        self.auth.settings.retain(|s| s.role != oid);
        Ok(())
    }

    async fn insert_member(&mut self, m: Member) -> Result<()> {
        self.tx
            .execute(
                "INSERT INTO strata_role_members (oid, role, member, grantor, admin, inherit, \
                 \"set\") VALUES ($1, $2, $3, $4, $5, $6, $7)",
                &[
                    &m.oid, &m.role, &m.member, &m.grantor, &m.admin, &m.inherit, &m.set,
                ],
            )
            .await?;
        let at = self
            .auth
            .members
            .partition_point(|o| (o.role, o.member, o.grantor) < (m.role, m.member, m.grantor));
        self.auth.members.insert(at, m);
        Ok(())
    }

    async fn update_member(&mut self, m: &Member) -> Result<()> {
        self.tx
            .execute(
                "UPDATE strata_role_members SET admin = $2, inherit = $3, \"set\" = $4 \
                 WHERE oid = $1",
                &[&m.oid, &m.admin, &m.inherit, &m.set],
            )
            .await?;
        if let Some(old) = self.auth.members.iter_mut().find(|o| o.oid == m.oid) {
            *old = m.clone();
        }
        Ok(())
    }

    async fn delete_member(&mut self, oid: i64) -> Result<()> {
        self.tx
            .execute("DELETE FROM strata_role_members WHERE oid = $1", &[&oid])
            .await?;
        self.auth.members.retain(|m| m.oid != oid);
        Ok(())
    }

    async fn put_settings(&mut self, database: i32, role: i64, config: Vec<String>) -> Result<()> {
        self.tx
            .execute(
                "DELETE FROM strata_role_settings WHERE database = $1 AND role = $2",
                &[&database, &role],
            )
            .await?;
        self.auth
            .settings
            .retain(|s| !(s.database == database && s.role == role));
        if config.is_empty() {
            return Ok(());
        }
        self.tx
            .execute(
                "INSERT INTO strata_role_settings (database, role, config) VALUES ($1, $2, $3)",
                &[&database, &role, &config],
            )
            .await?;
        self.auth.settings.push(RoleSettings {
            database,
            role,
            config,
        });
        Ok(())
    }
}

/// The oids of current_user and session_user.
pub(crate) struct Me {
    pub(crate) current: i64,
    session: i64,
}

/// Postgres's check_rolespec_name for ALTER ROLE: its own roles stay as they are.
fn check_name(spec: &Spec) -> Result<()> {
    if let Spec::Name(name) = spec {
        ensure!(
            !reserved(name),
            Refusal::new("42939", format!("role name \"{name}\" is reserved"))
                .detail("Cannot alter reserved roles.")
        );
    }
    Ok(())
}

/// Postgres's plan_recursive_revoke: what revoking grant `i` (or only its ADMIN) does to the
/// grants that depend on it, its member having granted them with that ADMIN.
fn plan_recursive_revoke(
    grants: &[Member],
    actions: &mut [Action],
    i: usize,
    admin_only: bool,
    cascade: bool,
) -> Result<()> {
    if actions[i] == Action::Delete || (actions[i] == Action::RemoveAdmin && admin_only) {
        return Ok(());
    }
    if !admin_only {
        actions[i] = Action::Delete;
        if !grants[i].admin {
            return Ok(());
        }
    } else {
        if !grants[i].admin {
            return Ok(());
        }
        actions[i] = Action::RemoveAdmin;
    }
    let member = grants[i].member;
    let still_admin = (0..grants.len())
        .any(|j| grants[j].member == member && grants[j].admin && actions[j] == Action::Noop);
    if still_admin {
        return Ok(());
    }
    for j in 0..grants.len() {
        if grants[j].grantor == member && actions[j] != Action::Delete {
            ensure!(
                cascade,
                Refusal::new("2BP01", "dependent privileges exist")
                    .hint("Use CASCADE to revoke them too.")
            );
            plan_recursive_revoke(grants, actions, j, false, cascade)?;
        }
    }
    Ok(())
}

/// SET's list of values as Postgres keeps it in a role's settings (flatten_set_variable_args):
/// search_path's names quoted where they need it.
fn flatten(name: &str, values: &[String]) -> String {
    if name.eq_ignore_ascii_case("search_path") {
        return values
            .iter()
            .map(|v| quote_identifier(v))
            .collect::<Vec<_>>()
            .join(", ");
    }
    values.join(", ")
}

pub(crate) fn quote_identifier(name: &str) -> String {
    let safe = name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        && !RESERVED.contains(&name)
        && !QUOTED.contains(&name);
    if safe {
        name.to_owned()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

// --- Passwords ------------------------------------------------------------------------------------

/// What a role's password is stored as: Postgres's SCRAM-SHA-256 verifier, or a verifier given
/// as such; an empty one is none, as Postgres clears it.
fn password(given: Option<String>) -> Option<String> {
    let given = given?;
    if given.is_empty() || scram_verifies(&given, "") {
        raise_notice(
            "empty string is not a valid password, clearing password",
            None,
        );
        return None;
    }
    if is_md5(&given) || parse_scram(&given).is_some() {
        return Some(given);
    }
    Some(scram_verifier(&given))
}

fn is_md5(password: &str) -> bool {
    password.len() == 35
        && password.starts_with("md5")
        && password[3..]
            .chars()
            .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c))
}

/// A SCRAM-SHA-256 verifier: `SCRAM-SHA-256$<iterations>:<salt>$<stored key>:<server key>`.
pub struct Scram {
    pub iterations: usize,
    pub salt: Vec<u8>,
    pub stored_key: Vec<u8>,
    pub server_key: Vec<u8>,
}

fn parse_scram(verifier: &str) -> Option<Scram> {
    let rest = verifier.strip_prefix("SCRAM-SHA-256$")?;
    let (head, keys) = rest.split_once('$')?;
    let (iterations, salt) = head.split_once(':')?;
    let (stored, server) = keys.split_once(':')?;
    let stored = BASE64.decode(stored).ok()?;
    let server = BASE64.decode(server).ok()?;
    (stored.len() == 32 && server.len() == 32).then_some(Scram {
        iterations: iterations.parse().ok()?,
        salt: BASE64.decode(salt).ok()?,
        stored_key: stored,
        server_key: server,
    })
}

fn scram_keys(password: &str, salt: &[u8], iterations: usize) -> (Vec<u8>, Vec<u8>) {
    use aws_lc_rs::{digest, hmac};
    let salted = pgwire::api::auth::sasl::scram::gen_salted_password(password, salt, iterations);
    let key = hmac::Key::new(hmac::HMAC_SHA256, &salted);
    let client = hmac::sign(&key, b"Client Key");
    let stored = digest::digest(&digest::SHA256, client.as_ref());
    let server = hmac::sign(&key, b"Server Key");
    (stored.as_ref().to_vec(), server.as_ref().to_vec())
}

fn scram_verifier(password: &str) -> String {
    use aws_lc_rs::rand::{SecureRandom, SystemRandom};
    let mut salt = [0u8; 16];
    SystemRandom::new()
        .fill(&mut salt)
        .expect("the system has randomness");
    let (stored, server) = scram_keys(password, &salt, SCRAM_ITERATIONS);
    format!(
        "SCRAM-SHA-256${SCRAM_ITERATIONS}:{}${}:{}",
        BASE64.encode(salt),
        BASE64.encode(stored),
        BASE64.encode(server)
    )
}

/// Whether `password` is the one `verifier` was made of.
pub fn scram_verifies(verifier: &str, password: &str) -> bool {
    let Some(scram) = parse_scram(verifier) else {
        return false;
    };
    scram_keys(password, &scram.salt, scram.iterations) == (scram.stored_key, scram.server_key)
}

/// The verifier `user` logs in with by SCRAM (login.rs). None, as Postgres's get_role_password,
/// for a role that does not exist, has no password or an md5 one, or whose VALID UNTIL has passed.
pub fn login_verifier(auth: &Auth, user: &str) -> Option<Scram> {
    let role = auth.role(user)?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_micros() as i64;
    if role.valid_until.is_some_and(|until| until < now) {
        return None;
    }
    parse_scram(role.password.as_deref()?)
}

// --- The catalog ----------------------------------------------------------------------------------

/// The pg_catalog tables of roles, from `auth`; None for other names.
pub fn catalog_table(
    name: &str,
    auth: &Auth,
) -> Option<Result<RecordBatch, datafusion::arrow::error::ArrowError>> {
    let roles = &auth.roles;
    let names =
        || Arc::new(StringArray::from_iter_values(roles.iter().map(|r| &r.name))) as ArrayRef;
    let flag = |f: fn(&Role) -> bool| {
        Arc::new(BooleanArray::from_iter(roles.iter().map(|r| Some(f(r))))) as ArrayRef
    };
    let oids = |v: Vec<i64>| {
        Arc::new(Int32Array::from_iter_values(
            v.into_iter().map(|o| o as i32),
        )) as ArrayRef
    };
    let role_oids = || oids(roles.iter().map(|r| r.oid).collect());
    let connlimits = || {
        Arc::new(Int32Array::from_iter_values(
            roles.iter().map(|r| r.connlimit),
        )) as ArrayRef
    };
    // An infinite VALID UNTIL is i64's end, as every timestamp's infinity is (types.rs Micros).
    let valid_until = |list: &[&Role]| {
        Arc::new(
            TimestampMicrosecondArray::from(list.iter().map(|r| r.valid_until).collect::<Vec<_>>())
                .with_timezone("UTC"),
        ) as ArrayRef
    };
    let masked = |list: &[&Role]| {
        Arc::new(StringArray::from_iter(
            list.iter().map(|_| Some("********")),
        )) as ArrayRef
    };
    let config = |list: &[&Role]| {
        let mut builder = ListBuilder::new(StringBuilder::new());
        for role in list {
            let found = auth
                .settings
                .iter()
                .find(|s| s.database == 0 && s.role == role.oid);
            match found {
                Some(s) => {
                    for entry in &s.config {
                        builder.values().append_value(entry);
                    }
                    builder.append(true);
                }
                None => builder.append(false),
            }
        }
        Arc::new(builder.finish()) as ArrayRef
    };
    let all: Vec<&Role> = roles.iter().collect();
    let columns: Vec<ArrayRef> = match name {
        "pg_roles" => vec![
            names(),
            flag(|r| r.superuser),
            flag(|r| r.inherit),
            flag(|r| r.createrole),
            flag(|r| r.createdb),
            flag(|r| r.login),
            flag(|r| r.replication),
            connlimits(),
            masked(&all),
            valid_until(&all),
            flag(|r| r.bypassrls),
            config(&all),
            role_oids(),
        ],
        "pg_authid" => vec![
            role_oids(),
            names(),
            flag(|r| r.superuser),
            flag(|r| r.inherit),
            flag(|r| r.createrole),
            flag(|r| r.createdb),
            flag(|r| r.login),
            flag(|r| r.replication),
            flag(|r| r.bypassrls),
            connlimits(),
            Arc::new(StringArray::from_iter(
                roles.iter().map(|r| r.password.as_deref()),
            )),
            valid_until(&all),
        ],
        "pg_user" => {
            let users: Vec<&Role> = roles.iter().filter(|r| r.login).collect();
            let flag = |f: fn(&Role) -> bool| {
                Arc::new(BooleanArray::from_iter(users.iter().map(|r| Some(f(r))))) as ArrayRef
            };
            vec![
                Arc::new(StringArray::from_iter_values(users.iter().map(|r| &r.name))),
                oids(users.iter().map(|r| r.oid).collect()),
                flag(|r| r.createdb),
                flag(|r| r.superuser),
                flag(|r| r.replication),
                flag(|r| r.bypassrls),
                masked(&users),
                valid_until(&users),
                config(&users),
            ]
        }
        "pg_auth_members" => {
            let m = &auth.members;
            let flag = |f: fn(&Member) -> bool| {
                Arc::new(BooleanArray::from_iter(m.iter().map(|g| Some(f(g))))) as ArrayRef
            };
            vec![
                oids(m.iter().map(|g| g.oid).collect()),
                oids(m.iter().map(|g| g.role).collect()),
                oids(m.iter().map(|g| g.member).collect()),
                oids(m.iter().map(|g| g.grantor).collect()),
                flag(|g| g.admin),
                flag(|g| g.inherit),
                flag(|g| g.set),
            ]
        }
        "pg_db_role_setting" => {
            let s = &auth.settings;
            let mut builder = ListBuilder::new(StringBuilder::new());
            for setting in s {
                for entry in &setting.config {
                    builder.values().append_value(entry);
                }
                builder.append(true);
            }
            vec![
                Arc::new(Int32Array::from_iter_values(s.iter().map(|s| s.database))),
                oids(s.iter().map(|s| s.role).collect()),
                Arc::new(builder.finish()),
            ]
        }
        "pg_default_acl" => {
            let d = &auth.defaults;
            let mut acls = ListBuilder::new(StringBuilder::new());
            for entry in d {
                for item in crate::privileges::acl_text(&entry.acl, auth) {
                    acls.values().append_value(item);
                }
                acls.append(true);
            }
            vec![
                oids(d.iter().map(|e| e.oid()).collect()),
                oids(d.iter().map(|e| e.role).collect()),
                oids(d.iter().map(|e| e.namespace).collect()),
                Arc::new(StringArray::from_iter_values(
                    d.iter().map(|e| e.kind.code()),
                )),
                Arc::new(acls.finish()),
            ]
        }
        _ => return None,
    };
    Some(RecordBatch::try_new(catalog_schema(name)?, columns))
}

fn catalog_schema(name: &str) -> Option<SchemaRef> {
    let text = |n: &str| Field::new(n, DataType::Utf8, true);
    let flag = |n: &str| Field::new(n, DataType::Boolean, true);
    let int = |n: &str| Field::new(n, DataType::Int32, true);
    let oid = |n: &str| oid_field(n, "oid", true);
    let time = |n: &str| {
        Field::new(
            n,
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            true,
        )
    };
    let list = |n: &str| {
        Field::new(
            n,
            DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
            true,
        )
    };
    let fields = match name {
        "pg_roles" => vec![
            text("rolname"),
            flag("rolsuper"),
            flag("rolinherit"),
            flag("rolcreaterole"),
            flag("rolcreatedb"),
            flag("rolcanlogin"),
            flag("rolreplication"),
            int("rolconnlimit"),
            text("rolpassword"),
            time("rolvaliduntil"),
            flag("rolbypassrls"),
            list("rolconfig"),
            oid("oid"),
        ],
        "pg_authid" => vec![
            oid("oid"),
            text("rolname"),
            flag("rolsuper"),
            flag("rolinherit"),
            flag("rolcreaterole"),
            flag("rolcreatedb"),
            flag("rolcanlogin"),
            flag("rolreplication"),
            flag("rolbypassrls"),
            int("rolconnlimit"),
            text("rolpassword"),
            time("rolvaliduntil"),
        ],
        "pg_user" => vec![
            text("usename"),
            oid("usesysid"),
            flag("usecreatedb"),
            flag("usesuper"),
            flag("userepl"),
            flag("usebypassrls"),
            text("passwd"),
            time("valuntil"),
            list("useconfig"),
        ],
        "pg_auth_members" => vec![
            oid("oid"),
            oid("roleid"),
            oid("member"),
            oid("grantor"),
            flag("admin_option"),
            flag("inherit_option"),
            flag("set_option"),
        ],
        "pg_db_role_setting" => vec![oid("setdatabase"), oid("setrole"), list("setconfig")],
        "pg_default_acl" => vec![
            oid("oid"),
            oid("defaclrole"),
            oid("defaclnamespace"),
            crate::pgcatalog::char_field("defaclobjtype"),
            list("defaclacl"),
        ],
        _ => return None,
    };
    Some(Arc::new(Schema::new(fields)))
}

/// pg_get_userbyid(oid): the role's name, or Postgres's words for none.
pub fn user_by_id(oid: i64) -> String {
    current().name_of(oid)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn tokens(sql: &str) -> Vec<TokenWithSpan> {
        Tokenizer::new(&PostgreSqlDialect {}, sql)
            .tokenize_with_location()
            .unwrap()
            .into_iter()
            .filter(|t| !matches!(t.token, Token::Whitespace(_)))
            .collect()
    }

    fn parsed(sql: &str) -> Result<Command, ParserError> {
        let tokens = tokens(sql);
        let refs: Vec<&TokenWithSpan> = tokens.iter().collect();
        Parser::new(&refs).statement()
    }

    fn failure(sql: &str) -> String {
        match parsed(sql) {
            Ok(c) => panic!("{sql} parsed as {c:?}"),
            Err(ParserError::ParserError(m)) => match decode(&m) {
                Some(f) => format!("{} {} @{}", f.code, f.message, f.at.1),
                None => m,
            },
            Err(e) => e.to_string(),
        }
    }

    #[test]
    fn role_statements_are_told_from_grants_on_objects() {
        let is = |sql: &str| {
            let tokens = tokens(sql);
            let refs: Vec<&TokenWithSpan> = tokens.iter().collect();
            is_role_statement(&refs)
        };
        assert!(is("GRANT r1 TO alice"));
        assert!(is("REVOKE ADMIN OPTION FOR r1 FROM alice"));
        assert!(is("CREATE USER bob"));
        assert!(is("alter group g add user a"));
        assert!(is("GRANT SELECT ON t TO alice"));
        assert!(is("REVOKE GRANT OPTION FOR SELECT ON t FROM alice"));
        assert!(!is("CREATE TABLE role (a int)"));
        let objects = |sql: &str| matches!(parsed(sql), Ok(Command::Objects(_)));
        assert!(objects("GRANT SELECT ON t TO alice"));
        assert!(objects("REVOKE GRANT OPTION FOR SELECT ON t FROM alice"));
        assert!(objects("GRANT SELECT (a) ON t TO alice"));
        assert!(!objects("GRANT r1 TO alice"));
        assert!(!objects("REVOKE ADMIN OPTION FOR r1 FROM alice"));
    }

    #[test]
    fn errors_are_postgres_s_with_their_position() {
        for (sql, want) in [
            (
                "CREATE ROLE \"none\"",
                "42939 role name \"none\" is reserved @13",
            ),
            (
                "CREATE ROLE public",
                "42939 role name \"public\" is reserved @13",
            ),
            (
                "CREATE ROLE current_user",
                "42939 CURRENT_USER cannot be used as a role name here @13",
            ),
            (
                "CREATE ROLE x WITH LOGIN NOLOGIN",
                "42601 conflicting or redundant options @26",
            ),
            (
                "CREATE ROLE x FOO",
                "42601 unrecognized role option \"foo\" @15",
            ),
            (
                "CREATE ROLE x UNENCRYPTED PASSWORD 'a'",
                "0A000 UNENCRYPTED PASSWORD is no longer supported @15",
            ),
            (
                "GRANT x TO y WITH FOO TRUE",
                "42601 unrecognized role option \"foo\" @19",
            ),
            (
                "ALTER ROLE current_user RENAME TO z",
                "42939 CURRENT_USER cannot be used as a role name here @12",
            ),
        ] {
            assert_eq!(failure(sql), want, "{sql}");
        }
        for (sql, near) in [
            ("CREATE ROLE user", "found: user"),
            ("CREATE ROLE IF NOT EXISTS x", "found: NOT"),
            ("GRANT x TO y WITH ADMIN MAYBE", "found: MAYBE"),
            ("CREATE ROLE x SELECT", "found: SELECT"),
        ] {
            let m = failure(sql);
            assert!(m.starts_with("Expected:") && m.contains(near), "{sql}: {m}");
        }
    }

    #[test]
    fn statements_parse_into_their_commands() {
        let Command::Create { kind, name, options } =
            parsed("CREATE USER \"Mixed\" WITH PASSWORD 'p' CONNECTION LIMIT -1 IN ROLE a, b ADMIN c VALID UNTIL '2030-01-01'").unwrap()
        else {
            panic!()
        };
        assert_eq!((kind, name.as_str()), (Kind::User, "Mixed"));
        assert_eq!(options.password, Some(Some("p".to_owned())));
        assert_eq!(options.connlimit, Some(-1));
        assert_eq!(
            options.add_to,
            Some(vec![Spec::Name("a".into()), Spec::Name("b".into())])
        );
        assert_eq!(options.admins, Some(vec![Spec::Name("c".into())]));
        let Command::Revoke {
            option, cascade, ..
        } = parsed("REVOKE INHERIT OPTION FOR r FROM a GRANTED BY current_user CASCADE").unwrap()
        else {
            panic!()
        };
        assert_eq!((option.inherit, cascade), (Some(false), true));
        let Command::Setting {
            role,
            database,
            setting,
        } = parsed("ALTER ROLE ALL IN DATABASE postgres SET search_path TO \"$user\", public")
            .unwrap()
        else {
            panic!()
        };
        assert!(role.is_none() && database.as_deref() == Some("postgres"));
        let Setting::Set(name, SetValue::To(Some(values))) = setting else {
            panic!()
        };
        assert_eq!(flatten(&name, &values), "\"$user\", public");
        assert!(matches!(
            parsed("ALTER GROUP g DROP USER a, b").unwrap(),
            Command::Alter {
                drop_members: true,
                ..
            }
        ));
    }

    #[test]
    fn scram_verifiers_verify_their_password_only() {
        let verifier = scram_verifier("secret");
        assert!(verifier.starts_with("SCRAM-SHA-256$4096:"));
        assert!(scram_verifies(&verifier, "secret"));
        assert!(!scram_verifies(&verifier, "Secret"));
        assert_eq!(password(Some(verifier.clone())), Some(verifier));
        assert!(is_md5("md5a3556571e93b0d20722ba62be61e8c2d"));
    }

    /// Roles 10 (a superuser), 20, 21 and 22, all named `r<oid>`, and `members`: (role, member,
    /// grantor, admin, inherit, set).
    pub(crate) fn auth(members: &[(i64, i64, i64, bool, bool, bool)]) -> Auth {
        let role = |oid: i64, superuser| Role {
            name: format!("r{oid}"),
            oid,
            superuser,
            inherit: true,
            createrole: false,
            createdb: false,
            login: true,
            replication: false,
            bypassrls: false,
            connlimit: -1,
            password: None,
            valid_until: None,
        };
        Auth {
            roles: vec![
                role(10, true),
                role(20, false),
                role(21, false),
                role(22, false),
            ],
            members: members
                .iter()
                .enumerate()
                .map(|(i, &(r, m, g, admin, inherit, set))| Member {
                    oid: 100 + i as i64,
                    role: r,
                    member: m,
                    grantor: g,
                    admin,
                    inherit,
                    set,
                })
                .collect(),
            settings: Vec::new(),
            objects: HashMap::new(),
            defaults: Vec::new(),
            database: Default::default(),
            types: Default::default(),
        }
    }

    #[test]
    fn memberships_follow_inherit_and_set_as_postgres_does() {
        // 22 is a member of 21 without INHERIT, 21 of 20 with ADMIN.
        let a = auth(&[
            (20, 21, 10, true, true, true),
            (21, 22, 10, false, false, true),
        ]);
        assert!(a.has_privs_of_role(21, 20));
        assert!(!a.has_privs_of_role(22, 20));
        assert!(a.member_can_set_role(22, 20));
        assert!(a.is_admin_of_role(22, 20), "through any grant");
        assert!(
            !a.has_admin_privs_of_role(22, 20),
            "only through inherited ones"
        );
        assert_eq!(a.select_best_admin(21, 20), Some(21));
        assert!(a.has_privs_of_role(10, 22), "a superuser has every role's");
        assert!(!a.is_admin_of_role(20, 20), "no role administers itself");
    }
}
