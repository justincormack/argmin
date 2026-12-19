// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! ACL headers on ordinary PUT. The selected request supplies both the
//! policy inputs and the grants that may reach storage.

use super::*;
use crate::coordinator::{PutObjectAcl, PutObjectWriteAcl};
use s3_types::{AclGrant, AclGrantee, AclGrants, AclPermission, CanonicalUserId};
use std::borrow::Cow;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::http::contracts) enum Identity {
    InvalidCanned,
    Mixed,
    Format,
    TooManyGrants,
    InvalidId,
    InvalidUri,
    Email,
}

pub(in crate::http) enum Error {
    InvalidCanned(String),
    Mixed,
    Format { header: &'static str, value: String },
    TooManyGrants { header: &'static str, value: String },
    InvalidId(String),
    InvalidUri(String),
    Email,
}

impl Error {
    fn reject(self, put: &SelectedPut) -> Failure {
        let (identity, source) = match &self {
            Self::Mixed => (
                Identity::Mixed,
                ServerError::InvalidRequestHostId {
                    reason: "Specifying both Canned ACLs and Header Grants is not allowed".into(),
                },
            ),
            Self::Email => (Identity::Email, ServerError::MethodNotAllowed),
            Self::InvalidCanned(_) => (
                Identity::InvalidCanned,
                ServerError::InvalidArgument {
                    reason: "invalid x-amz-acl value".into(),
                },
            ),
            Self::Format { .. } => (
                Identity::Format,
                ServerError::InvalidArgument {
                    reason: "Argument format not recognized".into(),
                },
            ),
            Self::TooManyGrants { .. } => (
                Identity::TooManyGrants,
                ServerError::InvalidArgument {
                    reason: "Exceeded number of grantees per ACL".into(),
                },
            ),
            Self::InvalidId(_) => (
                Identity::InvalidId,
                ServerError::InvalidArgument {
                    reason: "Invalid id".into(),
                },
            ),
            Self::InvalidUri(_) => (
                Identity::InvalidUri,
                ServerError::InvalidArgument {
                    reason: "Invalid group uri".into(),
                },
            ),
        };
        Failure(FailureKind::PutAcl(Rejection {
            authority: put.contract.authority(Stage::Validation),
            error: self,
            identity,
            source: Arc::new(source),
        }))
    }
}

// Only the wire document gets the rejected text. The diagnostic and
// identity never contain submitted account IDs, addresses or grant fields.
pub(in crate::http) struct Rejection {
    authority: Authority,
    error: Error,
    identity: Identity,
    source: Arc<ServerError>,
}

impl Rejection {
    pub(in crate::http::contracts) fn authority(&self) -> &Authority {
        &self.authority
    }
    pub(in crate::http::contracts) fn identity(&self) -> Identity {
        self.identity
    }
    pub(in crate::http) fn source(&self) -> &Arc<ServerError> {
        &self.source
    }
    pub(in crate::http) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::http) fn ids(&self) -> &WireResponseIds {
        &self.authority.contract.context.wire_ids
    }
}

// AWS reports the first invalid field in permission order. In particular,
// full control precedes the two ACP permissions.
const GRANTS: [(&str, AclPermission); 5] = [
    ("x-amz-grant-read", AclPermission::Read),
    ("x-amz-grant-write", AclPermission::Write),
    ("x-amz-grant-full-control", AclPermission::FullControl),
    ("x-amz-grant-read-acp", AclPermission::ReadAcp),
    ("x-amz-grant-write-acp", AclPermission::WriteAcp),
];

const MAX_GRANTS: usize = 100;

/// AWS interprets ACL header octets as Latin-1 for parsing and error
/// documents. Leave the signed request headers untouched.
fn acl_text(raw: &str) -> Cow<'_, str> {
    if raw.is_ascii() {
        Cow::Borrowed(raw)
    } else {
        Cow::Owned(raw.bytes().map(char::from).collect())
    }
}

/// Parse a single grant at a time. Resolve the grantee before looking for
/// a comma, since an invalid ID wins over a later separator error.
fn next_grant(input: &str) -> Option<(&str, String, &str)> {
    let (kind, rest) = input.split_once('=')?;
    let rest = rest.trim_ascii_start();
    let (value, tail) = if let Some(quoted) = rest.strip_prefix('"') {
        let mut value = String::new();
        let mut chars = quoted.chars();
        loop {
            match chars.next()? {
                '"' => break,
                '\\' => value.push(chars.next()?),
                ch => value.push(ch),
            }
        }
        (value, chars.as_str())
    } else {
        let end = rest.find([',', ' ', '\t']).unwrap_or(rest.len());
        let (value, tail) = rest.split_at(end);
        if value.chars().nth(1).is_none() || value.contains('"') {
            return None;
        }
        (value.to_owned(), tail)
    };
    Some((kind.trim_ascii(), value, tail.trim_ascii_start()))
}

fn parse_field(
    header: &'static str,
    raw: &str,
    permission: AclPermission,
    grants: &mut Vec<AclGrant>,
    mut known: impl FnMut(&CanonicalUserId) -> Result<bool, auth::IdentityProviderError>,
) -> Result<(), ParseError> {
    let malformed = || Error::Format {
        header,
        value: raw.into(),
    };
    let mut rest = raw;
    loop {
        let (kind, value, tail) = next_grant(rest).ok_or_else(malformed)?;
        let grantee = if kind.eq_ignore_ascii_case("id") {
            if value.eq_ignore_ascii_case(s3_types::ANONYMOUS_UPLOAD_CANONICAL_USER_ID) {
                AclGrantee::CanonicalUser(CanonicalUserId::anonymous_upload())
            } else {
                let Some(id) = CanonicalUserId::new(&value) else {
                    return Err(Error::InvalidId(value).into());
                };
                if id != CanonicalUserId::aws_exec_read()
                    && !known(&id).map_err(ParseError::Provider)?
                {
                    return Err(Error::InvalidId(value).into());
                }
                AclGrantee::CanonicalUser(id)
            }
        } else if kind.eq_ignore_ascii_case("uri") {
            AclGrantee::parse_group_uri(&value).ok_or(Error::InvalidUri(value))?
        } else if kind.eq_ignore_ascii_case("emailAddress") {
            return Err(Error::Email.into());
        } else {
            return Err(malformed().into());
        };
        grants.push(AclGrant::new(grantee, permission));
        if tail.is_empty() {
            break;
        }
        rest = tail
            .strip_prefix(',')
            .ok_or_else(malformed)?
            .trim_ascii_start();
    }
    // Count duplicates and earlier permissions. A malformed grant anywhere
    // in this field takes precedence over the limit, but a later field cannot.
    if grants.len() > MAX_GRANTS {
        return Err(Error::TooManyGrants {
            header,
            value: raw.into(),
        }
        .into());
    }
    Ok(())
}

enum ParseError {
    Grant(Error),
    Provider(auth::IdentityProviderError),
}
impl From<Error> for ParseError {
    fn from(error: Error) -> Self {
        Self::Grant(error)
    }
}

pub(super) fn select<'a>(
    route: &'a PutRoute<'_>,
    frontend: &HttpFrontend,
) -> Result<(PutObjectWriteAcl<'a>, PutObjectGrantHeaders<'a>), Failure> {
    let (put, req, ..) = route.parts();
    let canned = req.header("x-amz-acl").filter(|value| !value.is_empty());
    let explicit = GRANTS
        .iter()
        .any(|(header, _)| req.header_values(header).any(|value| !value.is_empty()));
    if !explicit {
        let acl = match canned {
            Some("log-delivery-write") => PutObjectAcl::LogDeliveryWrite,
            other => parse_put_object_acl(other),
        };
        if let PutObjectAcl::Invalid(value) = acl {
            return Err(Error::InvalidCanned(acl_text(value).into_owned()).reject(put));
        }
        return Ok((acl.into(), PutObjectGrantHeaders::default()));
    }
    if canned.is_some() {
        return Err(Error::Mixed.reject(put));
    }

    // Every field contributes to the ACL, but S3 exposes only the first
    // field per permission to bucket policy evaluation.
    let mut grants = Vec::new();
    for (name, permission) in GRANTS {
        for raw in req.header_values(name) {
            parse_field(name, &acl_text(raw), permission, &mut grants, |id| {
                frontend
                    .identity_provider
                    .find_account_by_canonical_user_id(id)
                    .map(|account| account.is_some())
            })
            .map_err(|error| match error {
                ParseError::Grant(error) => error.reject(put),
                ParseError::Provider(error) => put
                    .contract
                    .authority(Stage::Validation)
                    .failure(ServerError::IdentityProvider(error)),
            })?;
        }
    }
    Ok((
        PutObjectWriteAcl::Grants(AclGrants::from_explicit_grants(grants)),
        PutObjectGrantHeaders::first(req),
    ))
}
