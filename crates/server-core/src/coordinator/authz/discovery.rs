// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Bucket checks precede GET validation errors. For an authorized bucket,
//! the object snapshot determines whether to check listing permissions
//! (missing objects and delete markers) or authorize a live read.

use super::*;
use crate::coordinator::{
    bucket_handles::OwnerMismatch, GetConditionHeaders, LifecycleExpirationHeader,
};

/// Only a bucket lookup can distinguish absence from an owner mismatch.
///
/// ```compile_fail,E0639
/// use server_core::coordinator::GetBucketRejection;
/// let missing = GetBucketRejection::Missing { name: "other".into() };
/// ```
#[derive(Debug)]
pub enum GetBucketRejection {
    #[non_exhaustive]
    Missing { name: String },
    #[non_exhaustive]
    OwnerMismatch {},
}

impl From<GetBucketRejection> for ServerError {
    fn from(rejection: GetBucketRejection) -> Self {
        match rejection {
            GetBucketRejection::Missing { name } => Self::BucketNotFound { name },
            GetBucketRejection::OwnerMismatch {} => Self::AccessDenied,
        }
    }
}

#[derive(Debug)]
pub(super) enum ReadBucketFailure {
    Rejected(GetBucketRejection),
    Shared(ServerError),
}

impl ReadBucketFailure {
    pub(super) fn is_missing_bucket(&self) -> bool {
        matches!(
            self,
            Self::Rejected(GetBucketRejection::Missing { .. })
                | Self::Shared(ServerError::BucketNotFound { .. })
        )
    }

    pub(super) fn missing(bucket: &BucketName) -> Self {
        Self::Rejected(GetBucketRejection::Missing {
            name: bucket.to_string(),
        })
    }

    pub(super) fn from_snapshot(error: storage::BucketSnapshotLoadFailure) -> Self {
        use storage::BucketSnapshotLoadFailureKind::*;
        match error.kind() {
            BucketNotFound { name } => {
                Coordinator::trace_bucket_snapshot_load_error(&error);
                Self::missing(name)
            }
            SlowDown
            | MetadataCommandContention
            | ConflictingPendingTagging
            | BucketNotEmpty
            | NoSuchUpload { .. }
            | InvalidVersioningTransition { .. }
            | InternalError => Self::Shared(BucketHandleLoader::map_bucket_snapshot_error(error)),
        }
    }
}

impl From<OwnerMismatch> for ReadBucketFailure {
    fn from(_: OwnerMismatch) -> Self {
        Self::Rejected(GetBucketRejection::OwnerMismatch {})
    }
}

impl From<ServerError> for ReadBucketFailure {
    fn from(error: ServerError) -> Self {
        Self::Shared(error)
    }
}

impl From<ReadBucketFailure> for ServerError {
    fn from(error: ReadBucketFailure) -> Self {
        match error {
            ReadBucketFailure::Rejected(error) => error.into(),
            ReadBucketFailure::Shared(error) => error,
        }
    }
}

/// Only an authorized lookup can supply the key or marker metadata for GET.
///
/// ```compile_fail,E0423
/// use server_core::coordinator::{GetLookupFailure, GetLookupOutcome};
/// fn substitute(outcome: GetLookupOutcome) -> GetLookupFailure {
///     GetLookupFailure(outcome)
/// }
/// ```
#[derive(Debug)]
pub struct GetLookupFailure(GetLookupOutcome);

#[derive(Debug)]
pub enum GetLookupOutcome {
    MissingKey {
        bucket: String,
        key: String,
    },
    MissingVersion {
        bucket: String,
        key: String,
        version_id: VersionId,
    },
    CurrentMarker {
        bucket: String,
        key: String,
        version_id: VersionId,
    },
    MarkerVersion {
        version_id: VersionId,
        last_modified: u64,
    },
    Denied(GetListingDenial),
    LiveDenied,
    ExplicitObjectDeny {
        principal: String,
        action: &'static str,
        bucket: String,
        key: String,
    },
}

#[derive(Debug)]
pub enum GetListingDenial {
    Hidden,
    #[non_exhaustive]
    Explicit {
        principal: String,
        bucket: String,
        action: &'static str,
    },
}

#[derive(Debug)]
pub enum GetDisclosureFailure {
    Bucket(GetBucketRejection),
    Shared(ServerError),
    Denied(GetListingDenial),
}

impl From<ReadBucketFailure> for GetDisclosureFailure {
    fn from(error: ReadBucketFailure) -> Self {
        match error {
            ReadBucketFailure::Rejected(error) => Self::Bucket(error),
            ReadBucketFailure::Shared(error) => Self::Shared(error),
        }
    }
}

impl From<ServerError> for GetDisclosureFailure {
    fn from(error: ServerError) -> Self {
        Self::Shared(error)
    }
}

impl GetLookupFailure {
    pub fn outcome(&self) -> &GetLookupOutcome {
        &self.0
    }
}

impl From<GetLookupFailure> for ServerError {
    fn from(failure: GetLookupFailure) -> Self {
        use GetLookupOutcome::*;
        match failure.0 {
            MissingKey { bucket, key } => Self::ObjectNotFound { bucket, key },
            MissingVersion {
                bucket,
                key,
                version_id,
            } => Self::VersionNotFound {
                bucket,
                key,
                version_id: version_id.to_string(),
            },
            CurrentMarker { bucket, key, .. } => Self::DeleteMarkerHit { bucket, key },
            MarkerVersion { .. } => Self::GetDeleteMarkerMethodNotAllowed,
            Denied(_) | LiveDenied | ExplicitObjectDeny { .. } => Self::AccessDenied,
        }
    }
}

#[derive(Debug)]
pub(in crate::coordinator) enum SnapshotFailure {
    Bucket(GetBucketRejection),
    Shared(ServerError),
    Lookup(GetLookupFailure),
}

impl From<ReadBucketFailure> for SnapshotFailure {
    fn from(error: ReadBucketFailure) -> Self {
        match error {
            ReadBucketFailure::Rejected(error) => Self::Bucket(error),
            ReadBucketFailure::Shared(error) => Self::Shared(error),
        }
    }
}

impl From<ServerError> for SnapshotFailure {
    fn from(error: ServerError) -> Self {
        Self::Shared(error)
    }
}

impl SnapshotFailure {
    pub(super) fn into_server_error(self) -> ServerError {
        match self {
            Self::Shared(error) => error,
            Self::Lookup(error) => error.into(),
            Self::Bucket(error) => error.into(),
        }
    }
}

enum Discovery<'a> {
    Legacy(bool),
    Get(GetDisclosure<'a>),
}

enum GetListing<'a> {
    Lookup(&'a ObjectKey),
    InvalidVersion(&'a ObjectKey, GetConditionHeaders),
}

enum GetDisclosure<'a> {
    Allowed,
    Hidden,
    ExplicitListDeny {
        principal: &'a str,
        bucket: &'a str,
        action: &'static str,
    },
}

impl<'a> Discovery<'a> {
    fn for_snapshot(
        coord: &Coordinator,
        req: &AuthorizedObjectReadSnapshotRequest<'a>,
        access: BucketPolicyAccess<'a>,
    ) -> Result<Self, ServerError> {
        let disclosure = match req.missing_discovery {
            MissingObjectDiscovery::Get => {
                GetDisclosure::evaluate(coord, access, GetListing::Lookup(req.key))?
            }
            MissingObjectDiscovery::ReadBucket => {
                return Ok(Self::Legacy(coord.legacy_read_discovery(access)?))
            }
            MissingObjectDiscovery::ReadObjectAttributes => {
                return Ok(Self::Legacy(
                    coord.requester_can_discover_missing_object_attrs_with_bucket_policy(
                        access,
                        req.key.as_str(),
                        req.version_id,
                    )?,
                ))
            }
        };
        Ok(Self::Get(disclosure))
    }

    fn authorize_read(
        &self,
        req: &AuthorizedObjectReadSnapshotRequest<'_>,
        access: BucketPolicyAccess<'_>,
        decision: modern::ModernObjectReadAuthorization,
    ) -> Result<(), SnapshotFailure> {
        use modern::ModernObjectReadAuthorization::*;
        let denial = match (self, decision) {
            (_, Allowed) => return Ok(()),
            (Self::Legacy(_), Denied | ExplicitDeny(_)) => {
                return Err(ServerError::AccessDenied.into())
            }
            (Self::Get(_), Denied) => GetLookupOutcome::LiveDenied,
            (Self::Get(_), ExplicitDeny(action)) => match GetDisclosure::denial_principal(access) {
                Some(principal) => GetLookupOutcome::ExplicitObjectDeny {
                    principal: principal.to_owned(),
                    action: action.as_str(),
                    bucket: req.bucket.to_string(),
                    key: req.key.to_string(),
                },
                None => GetLookupOutcome::LiveDenied,
            },
        };
        Err(SnapshotFailure::Lookup(GetLookupFailure(denial)))
    }

    fn storage_failure(
        &self,
        req: &AuthorizedObjectReadSnapshotRequest<'_>,
        error: storage::ObjectReadFailure,
    ) -> SnapshotFailure {
        match self {
            Self::Legacy(allowed) => Coordinator::map_object_read_snapshot_error(
                req.bucket,
                req.key,
                req.version_id,
                *allowed,
                error,
            )
            .into(),
            Self::Get(disclosure) => match error.kind() {
                storage::ObjectReadFailureKind::ObjectNotFound => disclosure.absent(req, None),
                storage::ObjectReadFailureKind::ResourceExhausted
                | storage::ObjectReadFailureKind::MetadataCommandContention
                | storage::ObjectReadFailureKind::RetryableConvergence
                | storage::ObjectReadFailureKind::InternalError => {
                    super::super::map_object_read_failure(error).into()
                }
            },
        }
    }
}

impl<'a> GetDisclosure<'a> {
    fn evaluate(
        coord: &Coordinator,
        access: BucketPolicyAccess<'a>,
        listing: GetListing<'_>,
    ) -> Result<Self, ServerError> {
        // GET supplies the decoded object key as the listing prefix. Only a
        // malformed version with a conditional header checks version listing
        // with the prefix absent (even when the date condition is ignored).
        let (action, prefix) = match listing {
            GetListing::Lookup(key)
            | GetListing::InvalidVersion(key, GetConditionHeaders::Absent) => {
                (auth::PolicyAction::ListBucket, Some(key.as_str()))
            }
            GetListing::InvalidVersion(_, GetConditionHeaders::Present) => {
                (auth::PolicyAction::ListBucketVersions, None)
            }
        };
        let decision = policy::bucket_policy_decision_with_prefix(coord, access, action, prefix)?;
        let allowed = Coordinator::bucket_policy_allows_with_fallback(
            access.requester,
            access.bucket,
            decision,
            || match listing {
                GetListing::Lookup(_) => Coordinator::requester_can_discover_missing_object(
                    access.requester,
                    access.bucket,
                ),
                GetListing::InvalidVersion(..) => Coordinator::requester_can_read_bucket(
                    access.requester,
                    access.bucket,
                    &access.bucket.owner_principal,
                    &access.bucket.acl_grants,
                    Coordinator::effective_public_read(access.bucket),
                ),
            },
        );
        if allowed {
            return Ok(Self::Allowed);
        }
        if decision == auth::PolicyEvaluation::ExplicitDeny {
            if let Some(principal) = Self::denial_principal(access) {
                return Ok(Self::ExplicitListDeny {
                    principal,
                    bucket: access.bucket.name.as_str(),
                    action: action.as_str(),
                });
            }
        }
        Ok(Self::Hidden)
    }

    // Enhanced denial messages require positive account evidence. There is
    // currently no organization membership data for cross-account requests.
    fn denial_principal(access: BucketPolicyAccess<'a>) -> Option<&'a str> {
        let owner = Coordinator::bucket_owner_account_id(&access.bucket.owner_principal)?;
        let identity = access.requester.identity.as_ref()?;
        if identity.account().account_id()? != owner {
            return None;
        }
        identity
            .session_principal_arn()
            .map(|arn| arn.as_str())
            .or_else(|| access.requester.configured_principal())
    }

    // Allocate denial details only when the request actually needs listing
    // permission. A live read may succeed even when listing is denied.
    fn check(&self) -> Result<(), GetListingDenial> {
        match self {
            Self::Allowed => Ok(()),
            Self::Hidden => Err(GetListingDenial::Hidden),
            Self::ExplicitListDeny {
                principal,
                bucket,
                action,
            } => Err(GetListingDenial::Explicit {
                principal: principal.to_string(),
                bucket: bucket.to_string(),
                action,
            }),
        }
    }

    fn absent(
        &self,
        req: &AuthorizedObjectReadSnapshotRequest<'_>,
        marker: Option<&storage::DeleteMarkerRecord>,
    ) -> SnapshotFailure {
        use GetLookupOutcome::*;
        let outcome = match self.check() {
            Err(denial) => Denied(denial),
            Ok(()) => match (req.version_id, marker) {
                (None, None) => MissingKey {
                    bucket: req.bucket.to_string(),
                    key: req.key.to_string(),
                },
                (Some(version_id), None) => MissingVersion {
                    bucket: req.bucket.to_string(),
                    key: req.key.to_string(),
                    version_id,
                },
                (None, Some(marker)) => CurrentMarker {
                    bucket: marker.bucket.to_string(),
                    key: marker.key.to_string(),
                    version_id: marker.version_id,
                },
                (Some(_), Some(marker)) => MarkerVersion {
                    version_id: marker.version_id,
                    last_modified: marker.last_modified,
                },
            },
        };
        SnapshotFailure::Lookup(GetLookupFailure(outcome))
    }
}

#[derive(Clone, Copy)]
pub(in crate::coordinator) enum ReadBucketView {
    AuthorizationOnly,
    CurrentObject,
}

/// Read metadata captured from the same bucket handle as authorization.
pub(in crate::coordinator) struct ReadBucketMetadata {
    pub(in crate::coordinator) versioning: BucketVersioningState,
    lifecycle: Option<s3_types::BucketLifecycleConfiguration>,
}

impl ReadBucketView {
    fn for_action(action: ModernReadAction) -> Self {
        match action {
            ModernReadAction::ReadCurrent => Self::CurrentObject,
            ModernReadAction::ReadVersion
            | ModernReadAction::AttributesCurrent
            | ModernReadAction::AttributesVersion => Self::AuthorizationOnly,
        }
    }

    fn capture(
        self,
        coordinator: &Coordinator,
        bucket: &LoadedBucketHandle,
    ) -> Result<ReadBucketMetadata, ServerError> {
        let lifecycle = match self {
            Self::AuthorizationOnly => None,
            Self::CurrentObject => {
                match (bucket.bucket().bucket_lifecycle_present, bucket.lifecycle()) {
                    (true, LoadedBucketValue::Loaded(_)) | (false, LoadedBucketValue::Missing) => {
                        coordinator.cached_bucket_lifecycle_for_loaded_handle(bucket)?
                    }
                    _ => {
                        return Err(ServerError::InternalError {
                            reason: "read bucket snapshot lacks required lifecycle view".into(),
                        });
                    }
                }
            }
        };
        Ok(ReadBucketMetadata {
            versioning: bucket.bucket().versioning,
            lifecycle,
        })
    }
}

impl ReadBucketMetadata {
    pub(in crate::coordinator) fn expiration(
        &self,
        record: &storage::LiveObjectRecord,
    ) -> Option<LifecycleExpirationHeader> {
        Coordinator::current_object_write_lifecycle_expiration_for_config(
            self.lifecycle.as_ref(),
            record.key.as_str(),
            record.tags.as_deref(),
            record.size,
            record.last_modified,
        )
    }
}

impl Coordinator {
    /// Bucket existence precedes GET header and selection rejections. A
    /// malformed expected owner is itself a rejection, never a comparison.
    pub fn check_get_rejection_bucket_on_admitted_route(
        &self,
        admission: &StorageClusterRouteAdmission,
        bucket: &BucketName,
        expected: Option<&str>,
    ) -> Result<(), GetDisclosureFailure> {
        self.load_bucket_handle_for_modern_object_read_on_admitted_route(
            admission,
            bucket,
            expected,
            ReadBucketView::AuthorizationOnly,
        )?;
        Ok(())
    }

    pub fn check_get_rejection_bucket_with_cors_on_admitted_route(
        &self,
        admission: &StorageClusterRouteAdmission,
        bucket: &BucketName,
        expected: Option<&str>,
    ) -> BucketCorsResult<(), GetDisclosureFailure> {
        self.load_bucket_handle_for_modern_object_read_with_cors_on_admitted_route(
            admission,
            bucket,
            expected,
            ReadBucketView::AuthorizationOnly,
        )
        .map_err(GetDisclosureFailure::from)
        .and_then(|_| Ok(()))
    }

    /// An invalid version has no execution subject. Evaluate disclosure on
    /// the original route without looking up an object or its marker.
    pub fn authorize_invalid_get_version_on_admitted_route(
        &self,
        admission: &StorageClusterRouteAdmission,
        req: &ObjectRequest<'_>,
        headers: GetConditionHeaders,
    ) -> Result<(), GetDisclosureFailure> {
        let bucket = self.load_bucket_handle_for_modern_object_read_on_admitted_route(
            admission,
            req.bucket_name_typed(),
            req.expected_bucket_owner(),
            ReadBucketView::AuthorizationOnly,
        )?;
        self.authorize_invalid_get_version_with_bucket(req, headers, bucket)
    }

    pub fn authorize_invalid_get_version_with_cors_on_admitted_route(
        &self,
        admission: &StorageClusterRouteAdmission,
        req: &ObjectRequest<'_>,
        headers: GetConditionHeaders,
    ) -> BucketCorsResult<(), GetDisclosureFailure> {
        self.load_bucket_handle_for_modern_object_read_with_cors_on_admitted_route(
            admission,
            req.bucket_name_typed(),
            req.expected_bucket_owner(),
            ReadBucketView::AuthorizationOnly,
        )
        .map_err(GetDisclosureFailure::from)
        .and_then(|bucket| self.authorize_invalid_get_version_with_bucket(req, headers, bucket))
    }

    fn authorize_invalid_get_version_with_bucket(
        &self,
        req: &ObjectRequest<'_>,
        headers: GetConditionHeaders,
        bucket: LoadedBucketHandle,
    ) -> Result<(), GetDisclosureFailure> {
        let policy = self.cached_bucket_policy_for_loaded_handle(&bucket)?;
        let tags = Self::loaded_bucket_tags_for_policy(&bucket)?;
        let access = BucketPolicyAccess {
            requester: req.requester(),
            bucket: bucket.bucket(),
            bucket_tags: tags.as_deref(),
            policy: policy.as_deref(),
        };
        GetDisclosure::evaluate(
            self,
            access,
            GetListing::InvalidVersion(req.key_typed(), headers),
        )?
        .check()
        .map_err(GetDisclosureFailure::Denied)
    }

    pub(super) fn authorize_object_read_snapshot_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: AuthorizedObjectReadSnapshotRequest<'_>,
    ) -> Result<AuthorizedObjectRead, SnapshotFailure> {
        self.require_storage_route_admission(admission)?;
        let view = ReadBucketView::for_action(req.modern_action);
        let bucket = self.load_bucket_handle_for_modern_object_read_on_admitted_route(
            admission,
            req.bucket,
            req.expected_bucket_owner,
            view,
        )?;
        self.authorize_object_read_snapshot_with_bucket(admission, req, view, bucket)
    }

    pub(super) fn authorize_object_read_snapshot_with_cors_on_admitted_route(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: AuthorizedObjectReadSnapshotRequest<'_>,
    ) -> BucketCorsResult<AuthorizedObjectRead, SnapshotFailure> {
        let view = ReadBucketView::for_action(req.modern_action);
        self.load_bucket_handle_for_modern_object_read_with_cors_on_admitted_route(
            admission,
            req.bucket,
            req.expected_bucket_owner,
            view,
        )
        .map_err(SnapshotFailure::from)
        .and_then(|bucket| {
            self.authorize_object_read_snapshot_with_bucket(admission, req, view, bucket)
        })
    }

    fn authorize_object_read_snapshot_with_bucket(
        &self,
        admission: &storage::StorageClusterRouteAdmission,
        req: AuthorizedObjectReadSnapshotRequest<'_>,
        view: ReadBucketView,
        bucket: LoadedBucketHandle,
    ) -> Result<AuthorizedObjectRead, SnapshotFailure> {
        let route = ObjectReadSnapshotRoute {
            route: admission
                .active_object_payload_read_route(
                    req.bucket,
                    req.key,
                    req.version_id,
                    req.snapshot_mode,
                    bucket.bucket_incarnation_read_subject(),
                )
                .map_err(super::super::map_store_failure)?,
            retain_payload: req.snapshot_mode == ObjectReadSnapshotMode::FullPayloadLayout,
        };

        let bucket_info = bucket.bucket();
        let policy = self.cached_bucket_policy_for_loaded_handle(&bucket)?;
        let tags = if policy.is_some() {
            Self::loaded_bucket_tags_for_policy(&bucket)?
        } else {
            None
        };
        let access = BucketPolicyAccess {
            requester: req.requester,
            bucket: bucket_info,
            bucket_tags: tags.as_deref(),
            policy: policy.as_deref(),
        };
        let discovery = Discovery::for_snapshot(self, &req, access)?;
        #[cfg(test)]
        if self.should_probe_object_read_snapshot(req.bucket.as_str())
            && !route
                .try_probe_object_pg_available()
                .map_err(|error| discovery.storage_failure(&req, error))?
        {
            return Err(ServerError::InternalError {
                reason: "test probe: object pg still locked before object read snapshot"
                    .to_string(),
            }
            .into());
        }

        // Decide disclosure inside the storage callback, before authorizing a
        // live read or obtaining a payload lease. No second lookup is needed.
        let outcome = route
            .load(|stored| -> Result<_, SnapshotFailure> {
                if let (Discovery::Get(disclosure), StoredObject::DeleteMarker(marker)) =
                    (&discovery, stored)
                {
                    return Err(disclosure.absent(&req, Some(marker)));
                }
                let decision = match ObjectAuthLoadedBucketHandle::classify(&bucket) {
                    ObjectAuthLoadedBucketHandle::Boe(bucket) => {
                        let summary = ModernBucketSummary::from(bucket.bucket());
                        modern::read_object_authorization_with_bucket_policy(
                            req.requester,
                            modern::BoeBucketSummary::assume_boe(&summary),
                            modern::PreloadedBucketTags::new(access.bucket_tags),
                            stored,
                            req.modern_action,
                            access.policy,
                        )?
                    }
                    ObjectAuthLoadedBucketHandle::NonBoe(_) => {
                        self.read_authorization_non_boe(access, stored, req.modern_action)?
                    }
                };
                discovery.authorize_read(&req, access, decision)?;
                self.object_attribute_permissions_with_bucket_policy(
                    req.requester,
                    bucket_info,
                    access.bucket_tags,
                    stored,
                    req.modern_action,
                    access.policy,
                )
                .map_err(SnapshotFailure::Shared)
            })
            .map_err(|error| discovery.storage_failure(&req, error))??;
        Ok(AuthorizedObjectRead {
            bucket: view.capture(self, &bucket)?,
            snapshot: outcome.snapshot,
            attribute_permissions: outcome.value,
            payload_handoff: outcome.payload_handoff,
        })
    }
}
