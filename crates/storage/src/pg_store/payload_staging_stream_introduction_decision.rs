// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Logical request validation sees storage-loaded facts. The immutable expected
//! record stays private until the existing capture revalidates it; callbacks
//! cannot replace that precondition or authorize installation themselves.
use super::*;
use crate::node_runtime::traits::PgMetadataStore;
use crate::{MultipartUploadRecord, StoredObject};

pub(in crate::node_runtime) enum StreamIntroductionRequestSnapshot<'a> {
    PutObject {
        current: Option<&'a StoredObject>,
    },
    UploadPart {
        upload: &'a MultipartUploadRecord,
        part_number: u32,
    },
}

enum Facts {
    Object(Option<Box<StoredObject>>),
    Part(Box<MultipartUploadRecord>, u32),
}

pub(in crate::node_runtime) struct StreamIntroductionRequestFacts(Facts);

impl StreamIntroductionRequestFacts {
    pub(in crate::node_runtime) fn load(
        authority: &StreamIntroductionAuthority<'_, '_, '_>,
        pg: &PgStore,
        request: &CreateStreamUploadReq,
    ) -> Result<Self, StreamIntroductionError> {
        authority.require_store(pg)?;
        let section = authority.section();
        let topology = section.runtime()?.pg_topology();
        if topology.object_pg_for(&request.bucket, &request.key) != section.pg_id().get() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "stream introduction decision object PG",
            }
            .into());
        }
        let read = pg
            .inspect_complete_settled_prefix(section.node_id().as_u32(), section.epoch(), topology)
            .map_err(StagingWindowConfirmationError::from)?;
        let result = Facts::load(pg, request);
        // Teardown failure takes precedence even if target inspection failed.
        read.finish()
            .map_err(StagingWindowConfirmationError::from)?;
        authority.require_store(pg)?;
        result.map(Self)
    }
}

impl Facts {
    fn load(
        pg: &PgStore,
        request: &CreateStreamUploadReq,
    ) -> Result<Self, StreamIntroductionError> {
        match &request.target {
            StreamUploadTarget::PutObject => {
                match pg.get_object_meta(&request.bucket, &request.key) {
                    Ok(current) => Ok(Self::Object(Some(Box::new(current)))),
                    Err(MetadataError::ObjectNotFound) => Ok(Self::Object(None)),
                    Err(error) => Err(error.into()),
                }
            }
            StreamUploadTarget::UploadPart {
                upload_id,
                part_number,
            } => {
                let upload = pg.get_multipart_upload(upload_id)?;
                if upload.bucket != request.bucket
                    || upload.key != request.key
                    || upload.state != UploadState::InProgress
                {
                    return Err(MetadataError::NoSuchUpload {
                        upload_id: upload_id.to_string(),
                    }
                    .into());
                }
                Ok(Self::Part(Box::new(upload), *part_number))
            }
        }
    }

    fn view(&self) -> StreamIntroductionRequestSnapshot<'_> {
        match self {
            Self::Object(current) => StreamIntroductionRequestSnapshot::PutObject {
                current: current.as_deref(),
            },
            Self::Part(upload, part_number) => StreamIntroductionRequestSnapshot::UploadPart {
                upload,
                part_number: *part_number,
            },
        }
    }

    fn precondition(&self) -> CreateStreamUploadPrecondition<'_> {
        match self {
            Self::Object(current) => CreateStreamUploadPrecondition::PutObject {
                expected_current: current.as_deref(),
            },
            Self::Part(upload, _) => CreateStreamUploadPrecondition::UploadPart {
                expected_upload: upload,
            },
        }
    }
}

impl<'route> EmbeddedPublicationSection<'route> {
    /// One read/decision/preparation pass; no contender drain or internal retry.
    /// The logical callback runs without a SQLite transaction or PG mutex, but
    /// within the original command-serialization section. It must not do IO.
    /// Request errors stay distinct from storage failures. No acceptance is
    /// attempted here, so rejection/unwind leaves request-scope release intact.
    pub(in crate::node_runtime) fn prepare_request_stream_introduction_if<
        'request,
        'section,
        T,
        E,
    >(
        &'section self,
        scope: &'request mut crate::cluster::StreamIntroductionScope<'_>,
        cleanup_after: Option<u64>,
        decide: impl FnOnce(StreamIntroductionRequestSnapshot<'_>) -> Result<T, E>,
    ) -> Result<
        Result<(RequestStreamIntroduction<'request, 'section, 'route>, T), E>,
        StreamIntroductionError,
    > {
        let facts = {
            let (request, _, _) = scope.introduction_subject(self)?;
            self.inspect_stream_introduction_request(request)?.0
        };
        crate::cluster::StreamIntroductionScope::require_authorized_upload(
            scope.authorized_upload(),
            match &facts {
                Facts::Part(upload, _) => Some(upload),
                Facts::Object(_) => None,
            },
        )?;
        self.require_effect()?;
        let value = match decide(facts.view()) {
            Ok(value) => value,
            Err(error) => return Ok(Err(error)),
        };
        // Reload and compare the exact facts, with all original authority checks,
        // before constructing the command or claiming the request's custody.
        let owner =
            self.prepare_request_stream_introduction(scope, &facts.precondition(), cleanup_after)?;
        Ok(Ok((owner, value)))
    }
}
