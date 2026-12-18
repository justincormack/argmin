// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! PUT reports a single lock declaration after authorization. Keep rejected
//! header values in HTTP, outside the coordinator and diagnostic identity.

use super::*;
use server_core::error::WriteObjectLockError as Error;

pub(super) const DATE: &str = "x-amz-object-lock-retain-until-date";
const MODE: &str = "x-amz-object-lock-mode";
const HOLD: &str = "x-amz-object-lock-legal-hold";

pub(super) fn mode(value: &str) -> Result<ObjectLockMode, Error> {
    match value {
        "GOVERNANCE" => Ok(ObjectLockMode::Governance),
        "COMPLIANCE" => Ok(ObjectLockMode::Compliance),
        _ => Err(Error::InvalidMode),
    }
}

pub(super) fn legal_hold(value: &str) -> Result<StoredLegalHoldStatus, Error> {
    let status = match value {
        "ON" => LegalHoldStatus::On,
        "OFF" => LegalHoldStatus::Off,
        _ => return Err(Error::InvalidLegalHold),
    };
    Ok(StoredLegalHoldStatus::from_legal_hold_status(Some(status)))
}

pub(super) fn put_headers(req: &S3Request) -> Result<ObjectLockState, Error> {
    for (header, error) in [
        (DATE, Error::DuplicateDate),
        (MODE, Error::DuplicateMode),
        (HOLD, Error::DuplicateLegalHold),
    ] {
        if req.header_count(header) > 1 {
            return Err(error);
        }
    }
    let pair = match (req.header(MODE), req.header(DATE)) {
        (None, None) => None,
        (Some(_), None) => return Err(Error::MissingDate),
        (None, Some(_)) => return Err(Error::MissingMode),
        (Some(mode), Some(date)) => Some((mode, date)),
    };
    let legal_hold = req
        .header(HOLD)
        .map(legal_hold)
        .transpose()?
        .unwrap_or(StoredLegalHoldStatus::NotSet);
    let retention = if let Some((raw_mode, raw_date)) = pair {
        let until = retention_date(raw_date, storage::clock::current_time_millis())?;
        Some(ObjectRetention::new(mode(raw_mode)?, until).ok_or(Error::DurationOverflow)?)
    } else {
        None
    };
    Ok(ObjectLockState {
        retention,
        legal_hold,
    })
}

fn retention_date(raw_date: &str, now: u64) -> Result<u64, Error> {
    let date = auth::canonical::parse_iso8601_instant_millis(raw_date).ok_or(Error::InvalidDate)?;
    if date <= i128::from(now) {
        return Err(Error::PastDate);
    }
    let until = u64::try_from(date).map_err(|_| Error::DurationOverflow)?;
    if duration_overflows(until, now) {
        return Err(Error::DurationOverflow);
    }
    Ok(until)
}

// AWS returns InternalError starting at 2^31 minutes from the request.
fn duration_overflows(until: u64, now: u64) -> bool {
    i32::try_from(until.saturating_sub(now) / 60_000).is_err()
}

pub(super) fn retention_update(body: &[u8], now: u64) -> Result<ObjectRetention, ServerError> {
    let retention = xml::parse_object_retention_xml(body)?;
    let until = retention.retain_until_unix_millis();
    if until <= now {
        return Err(ServerError::InvalidArgumentValue {
            reason: Error::PastDate.to_string(),
            argument_name: "RetainUntilDate".to_string(),
            argument_value: response::expired_retention_argument(until),
        });
    }
    if duration_overflows(until, now) {
        return Err(ServerError::ObjectRetentionDateOutOfRange);
    }
    Ok(retention)
}

pub(super) fn argument_name(error: Error) -> Option<&'static str> {
    match error {
        Error::MissingDate | Error::DuplicateDate | Error::InvalidDate | Error::PastDate => {
            Some(DATE)
        }
        Error::MissingMode | Error::DuplicateMode | Error::InvalidMode => Some(MODE),
        Error::DuplicateLegalHold | Error::InvalidLegalHold => Some(HOLD),
        Error::DurationOverflow => None,
    }
}

pub(super) fn argument_value(req: &S3Request, error: Error) -> Option<&str> {
    let name = argument_name(error)?;
    match error {
        Error::DuplicateDate | Error::DuplicateMode | Error::DuplicateLegalHold => {
            first_duplicate_header_value(req, name)
        }
        Error::InvalidMode | Error::InvalidLegalHold | Error::InvalidDate | Error::PastDate => {
            req.header(name)
        }
        Error::MissingDate | Error::MissingMode | Error::DurationOverflow => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retention_duration_uses_whole_signed_minutes_from_request_time() {
        let date = "6053-01-23T02:08:00Z";
        let millis = (1_u64 << 31) * 60_000;
        assert_eq!(retention_date(date, 0), Err(Error::DurationOverflow));
        assert_eq!(retention_date(date, 1), Ok(millis));
        assert_eq!(retention_date(date, millis - 1), Ok(millis));
        assert_eq!(retention_date(date, millis), Err(Error::PastDate));
    }
}
