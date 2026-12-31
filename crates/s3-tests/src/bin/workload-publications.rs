// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Decode one log row per line for collect-workload. The pipe is private.
//! Never copy full commands or unrelated metadata to the evidence files.

use std::io::{self, BufRead, Write};

use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::json;
use server_core::metadata_blob::MetadataBlob;
use storage::test_support::{inspect_command, Publication, ReclaimChange};

fn main() -> Result<(), &'static str> {
    let reclaims = std::env::args().nth(1).as_deref() == Some("--reclaim-history");
    let mut out = io::stdout().lock();
    for line in io::stdin().lock().lines() {
        let line = line.map_err(|_| "read command")?;
        let (previous, encoded) = line.split_once(' ').ok_or("missing hash")?;
        let bytes = STANDARD.decode(encoded).map_err(|_| "invalid encoding")?;
        let row = inspect_command(&bytes, previous.parse().map_err(|_| "invalid hash")?)?;
        let mut fact = json!({"epoch":row.epoch, "pg":row.pg, "index":row.index,
            "checksum":row.checksum, "hash":row.hash, "kind":row.kind});
        if reclaims {
            fact["reclaim"] = match row.reclaim {
                Some(ReclaimChange::Put {
                    generation,
                    retired,
                }) => json!({"generation":generation, "retired":retired}),
                Some(ReclaimChange::Delete { retired }) => json!({"retired":retired}),
                Some(ReclaimChange::Remove(bucket, key, generation)) => {
                    json!({"bucket":bucket.as_str(),"key":key.as_str(),"removed":generation})
                }
                None => serde_json::Value::Null,
            };
        }
        if let Some(event) = row.publication {
            let (bucket, key, marker) = match event {
                Publication::Put(bucket, key, blob) => {
                    let marker = blob
                        .map(|b| {
                            MetadataBlob::stored_value_for_test(
                                b.as_slice(),
                                "x-amz-meta-argmin-mutation",
                            )
                        })
                        .transpose()
                        .map_err(|_| "invalid user metadata")?
                        .flatten();
                    (bucket, key, marker)
                }
                Publication::Delete(bucket, key) => (bucket, key, None),
            };
            fact["bucket"] = json!(bucket.as_str());
            fact["key"] = json!(key.as_str());
            fact["marker"] = json!(marker);
            fact["request_id"] = json!(row.request_id);
        }
        writeln!(out, "{fact}").map_err(|_| "write observation")?;
    }
    Ok(())
}
