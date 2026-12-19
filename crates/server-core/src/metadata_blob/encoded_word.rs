// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! S3 user metadata uses RFC 2047 text, including the distinction between
//! malformed words (literal text) and unknown charsets or transfer encodings.

use super::MetadataRead;
use base64::{
    alphabet,
    engine::general_purpose::{GeneralPurpose, PAD, STANDARD},
    Engine,
};

pub(super) enum Error {
    Unsupported,
    EmptyDecodedWord,
}

pub(super) fn decode(value: String) -> Result<String, Error> {
    if !value.contains("=?") {
        return Ok(value);
    }
    let mut output = String::with_capacity(value.len());
    let mut rest = value.as_str();
    let mut previous_encoded = false;
    while !rest.is_empty() {
        let token = rest.trim_start_matches([' ', '\t']);
        let whitespace = &rest[..rest.len() - token.len()];
        let end = token.find([' ', '\t']).unwrap_or(token.len());
        let (word, tail) = token.split_at(end);
        rest = tail;
        if let Some((decoded, suffix)) = decode_word(word)? {
            if !previous_encoded {
                output.push_str(whitespace);
            }
            output.push_str(&decoded);
            output.push_str(suffix);
            previous_encoded = true;
        } else {
            output.push_str(whitespace);
            output.push_str(word);
            previous_encoded = false;
        }
    }
    Ok(output)
}

fn decode_word(word: &str) -> Result<Option<(String, &str)>, Error> {
    let Some((charset, rest)) = word.strip_prefix("=?").and_then(|s| s.split_once('?')) else {
        return Ok(None);
    };
    let Some((encoding, rest)) = rest.split_once('?') else {
        return Ok(None);
    };
    let Some((payload, suffix)) = rest.split_once("?=") else {
        return Ok(None);
    };
    let bytes = if encoding.eq_ignore_ascii_case("Q") {
        let Some(bytes) = decode_q(payload) else {
            return Ok(None);
        };
        bytes
    } else if encoding.eq_ignore_ascii_case("B") {
        let Some(bytes) = decode_base64(payload) else {
            return Ok(None);
        };
        bytes
    } else {
        return Err(Error::Unsupported);
    };
    // Ignored Base64 symbols and an initial Q end marker can both leave
    // no bytes. Unsupported charsets take precedence over this failure.
    let empty_decoded_word = !payload.is_empty() && bytes.is_empty();
    let charset = charset.split('*').next().unwrap_or_default();
    let text = match charset.to_ascii_lowercase().as_str() {
        "utf-8" | "utf8" => s3_types::decode_s3_utf8_lossy(bytes),
        // S3 treats US-ASCII as Latin-1 but replaces high bytes in ASCII.
        "iso-8859-1" | "iso8859-1" | "latin1" | "us-ascii" => {
            bytes.into_iter().map(char::from).collect()
        }
        "ascii" | "iso646-us" => bytes
            .into_iter()
            .map(|byte| {
                if byte.is_ascii() {
                    char::from(byte)
                } else {
                    char::REPLACEMENT_CHARACTER
                }
            })
            .collect(),
        "windows-1252" | "cp1252" => bytes.into_iter().map(windows_1252).collect(),
        "utf-16" | "utf-16be" | "utf-16le" => decode_utf16(&bytes, charset),
        _ => return Err(Error::Unsupported),
    };
    if empty_decoded_word {
        return Err(Error::EmptyDecodedWord);
    }
    Ok(Some((text, suffix)))
}

/// S3 decodes each quartet independently, even after padding. An
/// incomplete final group makes the entire word literal. Convert the
/// combined bytes to the declared charset only after all groups succeed.
fn decode_base64(payload: &str) -> Option<Vec<u8>> {
    const BASE64: GeneralPurpose = GeneralPurpose::new(
        &alphabet::STANDARD,
        PAD.with_decode_allow_trailing_bits(true),
    );
    let mut symbols = payload
        .bytes()
        .filter(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'='));
    let mut bytes = Vec::with_capacity(payload.len() / 4 * 3);
    while let Some(a) = symbols.next() {
        let mut group = [a, symbols.next()?, symbols.next()?, symbols.next()?];
        // In positions one and two S3 reads '=' as six one bits.
        // Padding in position three discards the fourth symbol.
        for symbol in &mut group[..2] {
            if *symbol == b'=' {
                *symbol = b'/';
            }
        }
        if group[2] == b'=' {
            group[3] = b'=';
        }
        let mut buffer = [0; 3];
        let len = BASE64.decode_slice(group, &mut buffer).ok()?;
        bytes.extend_from_slice(&buffer[..len]);
    }
    Some(bytes)
}

fn windows_1252(byte: u8) -> char {
    // Only this block differs from ISO-8859-1. Unassigned bytes decode
    // as replacement characters.
    const EXTENDED: [char; 32] = [
        '€', '�', '‚', 'ƒ', '„', '…', '†', '‡', 'ˆ', '‰', 'Š', '‹', 'Œ', '�', 'Ž', '�', '�', '‘',
        '’', '“', '”', '•', '–', '—', '˜', '™', 'š', '›', 'œ', '�', 'ž', 'Ÿ',
    ];
    match byte {
        0x80..=0x9f => EXTENDED[usize::from(byte - 0x80)],
        _ => char::from(byte),
    }
}

fn decode_utf16(bytes: &[u8], charset: &str) -> String {
    let (bytes, little_endian) = if charset.eq_ignore_ascii_case("utf-16") {
        match bytes {
            [0xff, 0xfe, rest @ ..] => (rest, true),
            [0xfe, 0xff, rest @ ..] => (rest, false),
            _ => (bytes, false),
        }
    } else {
        (bytes, charset.eq_ignore_ascii_case("utf-16le"))
    };
    let (pairs, trailing) = bytes.as_chunks::<2>();
    let read = if little_endian {
        u16::from_le_bytes
    } else {
        u16::from_be_bytes
    };
    // Represent an incomplete final unit as invalid input. A preceding
    // high surrogate consumes it as part of the same malformed pair.
    let mut units = pairs
        .iter()
        .copied()
        .map(read)
        .chain((!trailing.is_empty()).then_some(0xfffd));
    let mut text = String::with_capacity(pairs.len());
    while let Some(unit) = units.next() {
        // Unlike char::decode_utf16, S3 consumes both units when a
        // high surrogate is followed by something other than a low one.
        let scalar = if matches!(unit, 0xd800..=0xdbff) {
            let Some(low @ 0xdc00..=0xdfff) = units.next() else {
                text.push(char::REPLACEMENT_CHARACTER);
                continue;
            };
            0x10000 + (u32::from(unit - 0xd800) << 10) + u32::from(low - 0xdc00)
        } else {
            u32::from(unit)
        };
        text.push(char::from_u32(scalar).unwrap_or(char::REPLACEMENT_CHARACTER));
    }
    text
}

fn decode_q(payload: &str) -> Option<Vec<u8>> {
    let mut decoded = Vec::with_capacity(payload.len());
    let mut bytes = payload.bytes();
    while let Some(byte) = bytes.next() {
        decoded.push(match byte {
            b'_' => b' ',
            b'=' => {
                let high = bytes.next()?;
                let low = char::from(bytes.next()?).to_digit(16)? as u8;
                // S3 parses a leading minus before narrowing to a byte.
                // Only signed -1 ends the word. FF is an ordinary byte.
                match (high, low) {
                    (b'-', 1) => break,
                    (b'-', digit) => digit.wrapping_neg(),
                    _ => (char::from(high).to_digit(16)? as u8) << 4 | low,
                }
            }
            other => other,
        });
    }
    Some(decoded)
}

/// S3 uses Q for mostly printable ASCII and Base64 otherwise. The
/// choice applies to all words, even when they must be split.
pub(super) fn encode(value: &str, read: MetadataRead) -> String {
    let mut printable = 0;
    let mut other = 0;
    for ch in value.encode_utf16() {
        if matches!(ch, 9 | 10 | 13 | 32..=126) {
            printable += 1;
        } else {
            other += 1;
        }
    }
    let mut out = String::new();
    encode_words(value, printable > other, read, &mut out);
    out
}

fn encode_words(value: &str, quoted: bool, read: MetadataRead, out: &mut String) {
    let payload_len = if quoted {
        value
            .bytes()
            .map(|b| if needs_escape(b) { 3 } else { 1 })
            .sum()
    } else {
        value.len().div_ceil(3) * 4
    };
    // RFC 2047 limits each encoded word to 75 bytes, including framing.
    if payload_len + "=?UTF-8?Q??=".len() > 75 {
        // S3 bisects UTF-16 code units. GET moves an entire surrogate
        // pair to the right word. HEAD emits a '?' for each unpaired
        // half. Apply this only to the response, never to stored text.
        let units: Vec<_> = value.encode_utf16().collect();
        let mut mid = units.len() / 2;
        if read == MetadataRead::Get && matches!(units[mid], 0xdc00..=0xdfff) {
            mid -= 1;
        }
        let (left, right) = units.split_at(mid);
        for half in [left, right] {
            let part: String = char::decode_utf16(half.iter().copied())
                .map(|c| c.unwrap_or('?'))
                .collect();
            encode_words(&part, quoted, read, out);
        }
        return;
    }
    if !out.is_empty() {
        out.push(' ');
    }
    if quoted {
        const HEX: &[u8] = b"0123456789ABCDEF";
        out.push_str("=?UTF-8?Q?");
        for b in value.bytes() {
            if needs_escape(b) {
                out.push('=');
                out.push(char::from(HEX[usize::from(b >> 4)]));
                out.push(char::from(HEX[usize::from(b & 15)]));
            } else {
                out.push(if b == b' ' { '_' } else { char::from(b) });
            }
        }
    } else {
        out.push_str("=?UTF-8?B?");
        STANDARD.encode_string(value, out);
    }
    out.push_str("?=");
}

fn needs_escape(byte: u8) -> bool {
    !matches!(byte, b' '..=b'~') || matches!(byte, b'=' | b'?' | b'_')
}
