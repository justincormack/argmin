// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! CORS evidence travels with the outcome of the bucket operation that
//! selected it. Bucket-snapshot evidence is constructed inside the
//! coordinator, then passed to the HTTP layer with the result.

use super::bucket_handles::{LoadedBucketHandle, LoadedBucketValue};
use crate::error::ServerError;
use storage::{BucketSnapshot, LoadedBucketSubresource};

#[derive(Debug)]
pub struct BucketCorsSource(BucketCorsSourceKind);

#[derive(Debug)]
enum BucketCorsSourceKind {
    BeforeAcquisition,
    AcquisitionUnknown,
    MissingBucket,
    EvidenceUnavailable,
    FromBucketSnapshot(Option<String>),
}

pub enum BucketCorsSelection<'a> {
    BeforeAcquisition,
    AcquisitionUnknown,
    MissingBucket,
    EvidenceUnavailable,
    FromBucketSnapshot(Option<&'a str>),
}

impl BucketCorsSource {
    pub const fn before_acquisition() -> Self {
        Self(BucketCorsSourceKind::BeforeAcquisition)
    }

    /// The worker ended without reporting whether it acquired a bucket.
    /// The response must not consult a potentially different incarnation.
    pub const fn acquisition_unknown() -> Self {
        Self(BucketCorsSourceKind::AcquisitionUnknown)
    }

    pub fn selection(&self) -> BucketCorsSelection<'_> {
        match &self.0 {
            BucketCorsSourceKind::BeforeAcquisition => BucketCorsSelection::BeforeAcquisition,
            BucketCorsSourceKind::AcquisitionUnknown => BucketCorsSelection::AcquisitionUnknown,
            BucketCorsSourceKind::MissingBucket => BucketCorsSelection::MissingBucket,
            BucketCorsSourceKind::EvidenceUnavailable => BucketCorsSelection::EvidenceUnavailable,
            BucketCorsSourceKind::FromBucketSnapshot(xml) => {
                BucketCorsSelection::FromBucketSnapshot(xml.as_deref())
            }
        }
    }

    pub(in crate::coordinator) const fn missing_bucket() -> Self {
        Self(BucketCorsSourceKind::MissingBucket)
    }

    pub(in crate::coordinator) const fn evidence_unavailable() -> Self {
        Self(BucketCorsSourceKind::EvidenceUnavailable)
    }

    pub(in crate::coordinator) fn from_handle(
        bucket: &LoadedBucketHandle,
    ) -> Result<Self, ServerError> {
        let xml = match bucket.cors() {
            LoadedBucketValue::Loaded(xml) => Some(xml.clone()),
            LoadedBucketValue::Missing => None,
            LoadedBucketValue::NotRequested => {
                return Err(ServerError::InternalError {
                    reason: "request bucket handle lacks required CORS view".into(),
                });
            }
        };
        Ok(Self(BucketCorsSourceKind::FromBucketSnapshot(xml)))
    }

    pub(in crate::coordinator) fn from_snapshot(
        snapshot: &BucketSnapshot,
    ) -> Result<Self, ServerError> {
        let xml = match &snapshot.cors {
            LoadedBucketSubresource::Loaded(xml) => Some(xml.clone()),
            LoadedBucketSubresource::Missing => None,
            LoadedBucketSubresource::NotRequested => {
                return Err(ServerError::InternalError {
                    reason: "bucket snapshot lacks required CORS view".into(),
                });
            }
        };
        Ok(Self(BucketCorsSourceKind::FromBucketSnapshot(xml)))
    }

    /// A later bucket acquisition replaces a precheck. If admission failed
    /// before acquisition, retain the view from the successful precheck.
    fn superseded_by(self, later: Self) -> Self {
        match later.0 {
            BucketCorsSourceKind::BeforeAcquisition => self,
            _ => later,
        }
    }
}

/// A result and the bucket evidence selected during that operation. Snapshot
/// evidence can only be constructed by the coordinator while loading a bucket.
///
/// ```compile_fail,E0451
/// use server_core::coordinator::{BucketCorsResult, BucketCorsSource};
/// let result: Result<(), ()> = Ok(());
/// let source = BucketCorsSource::before_acquisition();
/// let _ = BucketCorsResult { result, source };
/// ```
pub struct BucketCorsResult<T, E> {
    result: Result<T, E>,
    source: BucketCorsSource,
}

impl<T, E> BucketCorsResult<T, E> {
    pub fn before_acquisition(result: Result<T, E>) -> Self {
        Self::new(result, BucketCorsSource::before_acquisition())
    }

    pub fn into_parts(self) -> (Result<T, E>, BucketCorsSource) {
        (self.result, self.source)
    }

    pub fn into_result(self) -> Result<T, E> {
        self.result
    }

    pub(in crate::coordinator) fn new(result: Result<T, E>, source: BucketCorsSource) -> Self {
        Self { result, source }
    }

    pub(in crate::coordinator) fn after_reservation_release<F>(
        result: Result<(T, BucketCorsSource), (E, BucketCorsSource)>,
        release: Result<(), F>,
        map_release_error: impl FnOnce(F) -> E,
    ) -> Self {
        match result {
            Err((error, source)) => Self::new(Err(error), source),
            Ok((value, source)) => {
                Self::new(release.map(|()| value).map_err(map_release_error), source)
            }
        }
    }

    pub fn map_err<F>(self, map: impl FnOnce(E) -> F) -> BucketCorsResult<T, F> {
        BucketCorsResult::new(self.result.map_err(map), self.source)
    }

    /// Interpret an observation without changing the bucket evidence that
    /// accompanied it. This also allows a primary error to survive a failed
    /// optional observation.
    pub fn map_outcome<U, F>(
        self,
        map: impl FnOnce(Result<T, E>) -> Result<U, F>,
    ) -> BucketCorsResult<U, F> {
        BucketCorsResult::new(map(self.result), self.source)
    }

    pub fn and_then<U>(self, next: impl FnOnce(T) -> Result<U, E>) -> BucketCorsResult<U, E> {
        BucketCorsResult::new(self.result.and_then(next), self.source)
    }

    /// Consume a precheck and the later authorization outcome together. The
    /// later bucket decision wins; a failure before acquisition keeps the
    /// successful precheck's view.
    pub fn and_then_scoped<U>(
        self,
        next: impl FnOnce(T) -> BucketCorsResult<U, E>,
    ) -> BucketCorsResult<U, E> {
        match self.result {
            Err(error) => BucketCorsResult::new(Err(error), self.source),
            Ok(value) => {
                let later = next(value);
                BucketCorsResult::new(later.result, self.source.superseded_by(later.source))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{BucketCorsResult, BucketCorsSelection, BucketCorsSource};

    #[test]
    fn authorization_denial_survives_reservation_release_failure() {
        let source = BucketCorsSource::evidence_unavailable();
        let result = BucketCorsResult::<(), &str>::after_reservation_release(
            Err(("denied", source)),
            Err("release failed"),
            |error| error,
        );
        let (result, source) = result.into_parts();
        assert_eq!(result, Err("denied"));
        assert!(matches!(
            source.selection(),
            BucketCorsSelection::EvidenceUnavailable
        ));
    }

    #[test]
    fn release_failure_keeps_acquired_source() {
        let source = BucketCorsSource::missing_bucket();
        let result = BucketCorsResult::<(), &str>::after_reservation_release(
            Ok(((), source)),
            Err("release failed"),
            |error| error,
        );
        let (result, source) = result.into_parts();
        assert_eq!(result, Err("release failed"));
        assert!(matches!(
            source.selection(),
            BucketCorsSelection::MissingBucket
        ));
    }

    #[test]
    fn unavailable_evidence_supersedes_precheck() {
        let precheck =
            BucketCorsResult::<(), &str>::new(Ok(()), BucketCorsSource::missing_bucket());
        let result: BucketCorsResult<(), &str> = precheck.and_then_scoped(|()| {
            BucketCorsResult::new(
                Err("missing CORS view"),
                BucketCorsSource::evidence_unavailable(),
            )
        });
        let (result, source) = result.into_parts();
        assert_eq!(result, Err("missing CORS view"));
        assert!(matches!(
            source.selection(),
            BucketCorsSelection::EvidenceUnavailable
        ));
    }
}
