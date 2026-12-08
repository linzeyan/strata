//! The values a client sends and is sent in its client_encoding (conversion::Client): Postgres
//! converts every text-format value, and in binary format the values whose send and receive
//! functions read and write text (textsend, varcharsend, bpcharsend, namesend, json_send,
//! jsonb_send, enum_send, and arrays and records of them, element by element). A UTF8 session's
//! values go as they are; the codec converts the messages' own text (pgwire's encoding.rs).

use bytes::{BufMut, Bytes, BytesMut};
use pgwire::api::Type;
use pgwire::api::portal::Format;
use pgwire::api::results::{FieldFormat, FieldInfo};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::data::DataRow;
use tokio_postgres::types::Kind;

use crate::conversion::Client;
use crate::server::Refusal;

/// The client encoding the fields' values are sent in, when not UTF-8.
pub fn of_fields(fields: &[FieldInfo]) -> Option<Client> {
    let name = &fields.first()?.format_options().client_encoding;
    crate::copy::encoding(name)
        .and_then(Client::of)
        .filter(|c| !c.is_utf8())
}

/// `row` of `fields`, its values in `client`'s encoding: refused at a character the encoding
/// has none of, after the rows before it, as Postgres refuses it.
pub fn row_to_client(row: DataRow, fields: &[FieldInfo], client: Client) -> PgWireResult<DataRow> {
    let mut data = &row.data[..];
    let mut out = BytesMut::with_capacity(row.data.len());
    for field in fields {
        let length = i32::from_be_bytes(data[..4].try_into().expect("four bytes"));
        data = &data[4..];
        if length < 0 {
            out.put_i32(length);
            continue;
        }
        let (value, rest) = data.split_at(length as usize);
        data = rest;
        let converted = match field.format() {
            FieldFormat::Text => text_to_client(value, client),
            FieldFormat::Binary => binary_value_to_client(value, field.datatype(), client),
        }
        .map_err(user_error)?;
        out.put_i32(converted.len() as i32);
        out.put_slice(&converted);
    }
    Ok(DataRow::new(out, row.field_count))
}

fn text_to_client(value: &[u8], client: Client) -> Result<Vec<u8>, Refusal> {
    let text = String::from_utf8_lossy(value);
    Ok(client.to_client(&text)?.into_owned())
}

/// A binary value of `ty` in the client's encoding: its text, if its send function writes text.
pub fn binary_to_client(value: &[u8], ty: &Type, client: Client) -> PgWireResult<Vec<u8>> {
    binary_value_to_client(value, ty, client).map_err(user_error)
}

fn binary_value_to_client(value: &[u8], ty: &Type, client: Client) -> Result<Vec<u8>, Refusal> {
    if *ty == Type::XML {
        return text_to_client(xml_declared(value, client).as_bytes(), client);
    }
    convert_binary(value, ty, &|text| text_to_client(text, client))
}

/// xml_send's text of `value`, xml_out's: with a declaration that names the client's encoding,
/// as print_xml_decl writes one of an encoding not UTF8.
fn xml_declared(value: &[u8], client: Client) -> String {
    let text = String::from_utf8_lossy(value);
    let Ok(declared) = crate::xml::declaration(&text) else {
        return text.into_owned();
    };
    let standalone = match declared.standalone {
        Some(true) => " standalone=\"yes\"",
        Some(false) => " standalone=\"no\"",
        None => "",
    };
    format!(
        "<?xml version=\"{}\" encoding=\"{}\"{standalone}?>{}",
        declared.version.unwrap_or("1.0"),
        client.name(),
        &text[declared.len..]
    )
}

/// A binary parameter of `ty` the client sent, its text in UTF-8, as the type's receive function
/// reads it (pq_getmsgtext).
fn binary_to_server(value: &[u8], ty: &Type, client: Client) -> Result<Vec<u8>, Refusal> {
    convert_binary(value, ty, &|text| {
        Ok(client.to_server(text)?.into_owned().into_bytes())
    })
}

type Convert<'a> = &'a dyn Fn(&[u8]) -> Result<Vec<u8>, Refusal>;

/// `value` with the text in it converted by `convert`, as its type's send or receive function
/// reads or writes it.
fn convert_binary(value: &[u8], ty: &Type, convert: Convert<'_>) -> Result<Vec<u8>, Refusal> {
    match ty.kind() {
        Kind::Enum(_) => return convert(value),
        Kind::Array(element) if value.len() >= 12 => {
            let ndim = i32::from_be_bytes(value[..4].try_into().expect("four bytes"));
            let header = 12 + 8 * ndim.max(0) as usize;
            if !text_like(element) || value.len() < header {
                return Ok(value.to_vec());
            }
            let mut out = value[..header].to_vec();
            let mut rest = &value[header..];
            while rest.len() >= 4 {
                let length = i32::from_be_bytes(rest[..4].try_into().expect("four bytes"));
                rest = &rest[4..];
                if length < 0 {
                    out.extend_from_slice(&length.to_be_bytes());
                    continue;
                }
                let (element_value, after) = rest.split_at((length as usize).min(rest.len()));
                rest = after;
                let converted = convert_binary(element_value, element, convert)?;
                out.extend_from_slice(&(converted.len() as i32).to_be_bytes());
                out.extend_from_slice(&converted);
            }
            return Ok(out);
        }
        _ => {}
    }
    match *ty {
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::JSON | Type::UNKNOWN => {
            convert(value)
        }
        // Its version byte, then its text.
        Type::JSONB if !value.is_empty() => {
            let mut out = vec![value[0]];
            out.extend(convert(&value[1..])?);
            Ok(out)
        }
        Type::RECORD if value.len() >= 4 => {
            let mut out = value[..4].to_vec();
            let mut rest = &value[4..];
            while rest.len() >= 8 {
                let oid = u32::from_be_bytes(rest[..4].try_into().expect("four bytes"));
                let length = i32::from_be_bytes(rest[4..8].try_into().expect("four bytes"));
                out.extend_from_slice(&rest[..4]);
                rest = &rest[8..];
                if length < 0 {
                    out.extend_from_slice(&length.to_be_bytes());
                    continue;
                }
                let (field, after) = rest.split_at((length as usize).min(rest.len()));
                rest = after;
                let converted = match Type::from_oid(oid) {
                    Some(ty) => convert_binary(field, &ty, convert)?,
                    None => field.to_vec(),
                };
                out.extend_from_slice(&(converted.len() as i32).to_be_bytes());
                out.extend_from_slice(&converted);
            }
            Ok(out)
        }
        _ => Ok(value.to_vec()),
    }
}

/// Whether the binary values of `ty` hold text to convert.
fn text_like(ty: &Type) -> bool {
    matches!(ty.kind(), Kind::Enum(_) | Kind::Array(_))
        || matches!(
            *ty,
            Type::TEXT
                | Type::VARCHAR
                | Type::BPCHAR
                | Type::NAME
                | Type::JSON
                | Type::JSONB
                | Type::UNKNOWN
                | Type::RECORD
        )
}

/// The parameters a Bind gave, in UTF-8: each text-format one, as exec_bind_message converts it
/// before the type's input function reads it, and each binary one its receive function reads as
/// text. Refused as Postgres refuses it, its CONTEXT naming the portal and the parameter.
pub fn params_to_server(
    params: &mut [Option<Bytes>],
    format: &Format,
    types: &[Type],
    portal: &str,
    client: Client,
) -> PgWireResult<()> {
    for (i, param) in params.iter_mut().enumerate() {
        let Some(value) = param else { continue };
        let converted = if format.is_binary(i) {
            match types.get(i) {
                Some(ty) if text_like(ty) => binary_to_server(value, ty, client).map(Some),
                _ => Ok(None),
            }
        } else {
            match client.to_server(value) {
                Ok(std::borrow::Cow::Borrowed(_)) => Ok(None),
                Ok(std::borrow::Cow::Owned(text)) => Ok(Some(text.into_bytes())),
                Err(e) => Err(e),
            }
        };
        match converted {
            Ok(Some(converted)) => *param = Some(Bytes::from(converted)),
            Ok(None) => {}
            Err(e) => {
                let context = match portal {
                    "" => format!("unnamed portal parameter ${}", i + 1),
                    name => format!("portal \"{name}\" parameter ${}", i + 1),
                };
                let mut info = user_info(e);
                info.where_context = Some(context);
                return Err(PgWireError::UserError(Box::new(info)));
            }
        }
    }
    Ok(())
}

/// A column's name as the client is told it, refused as Postgres refuses to send it.
pub fn check_name(name: &str, client: Client) -> PgWireResult<()> {
    client.to_client(name).map(drop).map_err(user_error)
}

fn user_info(refusal: Refusal) -> ErrorInfo {
    crate::server::error_info(&anyhow::anyhow!(refusal))
}

fn user_error(refusal: Refusal) -> PgWireError {
    PgWireError::UserError(Box::new(user_info(refusal)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn latin1() -> Client {
        Client::of("LATIN1").unwrap()
    }

    /// The binary values Postgres 17 sends a LATIN1 client of `é` (target/p6i4/e2.py): a
    /// text's, json's and jsonb's text after its version byte, an array's and a record's
    /// elements; a "char" or bytea is its bytes.
    #[test]
    fn binary_text_is_sent_in_the_client_encoding() {
        let send = |value: &[u8], ty: Type| binary_value_to_client(value, &ty, latin1()).unwrap();
        assert_eq!(send("é".as_bytes(), Type::TEXT), b"\xe9");
        assert_eq!(send("\"é\"".as_bytes(), Type::JSON), b"\"\xe9\"");
        assert_eq!(send(b"\x01\"\xc3\xa9\"", Type::JSONB), b"\x01\"\xe9\"");
        assert_eq!(send(b"\xc3", Type::CHAR), b"\xc3");
        assert_eq!(send(b"\xc3\xa9", Type::BYTEA), b"\xc3\xa9");
        let array = |element: &[u8]| {
            let mut a = vec![0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 25, 0, 0, 0, 1, 0, 0, 0, 1];
            a.extend((element.len() as i32).to_be_bytes());
            a.extend(element);
            a
        };
        assert_eq!(
            send(&array("é".as_bytes()), Type::TEXT_ARRAY),
            array(b"\xe9")
        );
        let record = |field: &[u8]| {
            let mut r = vec![0, 0, 0, 2, 0, 0, 0, 25];
            r.extend((field.len() as i32).to_be_bytes());
            r.extend(field);
            r.extend([0, 0, 0, 23, 0xff, 0xff, 0xff, 0xff]);
            r
        };
        assert_eq!(send(&record("é".as_bytes()), Type::RECORD), record(b"\xe9"));
        assert!(binary_value_to_client("日".as_bytes(), &Type::VARCHAR, latin1()).is_err());
    }

    /// exec_bind_message's conversion: every text-format value, a binary one of a type whose
    /// receive function reads text; refused with the CONTEXT of the portal and parameter.
    #[test]
    fn bind_values_are_read_from_the_client_encoding() {
        let mut params = vec![
            Some(Bytes::from_static(b"\xe9")),
            Some(Bytes::from_static(b"\xe9")),
            Some(Bytes::from_static(b"\xe9")),
            None,
        ];
        let format = Format::Individual(vec![0, 1, 1, 0]);
        let types = [Type::INT4, Type::TEXT, Type::BYTEA, Type::TEXT];
        params_to_server(&mut params, &format, &types, "", latin1()).unwrap();
        assert_eq!(
            params,
            [
                Some(Bytes::from("é")),
                Some(Bytes::from("é")),
                Some(Bytes::from_static(b"\xe9")),
                None
            ]
        );
        let sjis = Client::of("SJIS").unwrap();
        let mut params = vec![
            Some(Bytes::from_static(b"ok")),
            Some(Bytes::from_static(b"\x81 ")),
        ];
        let e = params_to_server(&mut params, &Format::UnifiedText, &[], "p", sjis).unwrap_err();
        let PgWireError::UserError(info) = e else {
            panic!("{e}")
        };
        assert_eq!(
            (info.code.as_str(), info.where_context.as_deref()),
            ("22021", Some("portal \"p\" parameter $2"))
        );
    }
}
