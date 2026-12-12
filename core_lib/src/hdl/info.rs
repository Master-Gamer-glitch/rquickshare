use std::fs::File;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use ts_rs::TS;

use super::TextPayloadType;
use crate::utils::RemoteDeviceInfo;

#[derive(Debug)]
pub struct InternalFileInfo {
    pub payload_id: i64,
    pub file_url: PathBuf,
    pub bytes_transferred: i64,
    pub total_size: i64,
    pub file: Option<File>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, TS)]
#[ts(export)]
pub struct TransferMetadata {
    pub id: String,
    pub source: Option<RemoteDeviceInfo>,
    pub pin_code: Option<String>,

    pub destination: Option<String>,
    pub files: Option<Vec<String>>,

    pub text_type: Option<TextPayloadType>,
    pub text_description: Option<String>,
    pub text_payload: Option<String>,

    pub total_bytes: u64,
    pub ack_bytes: u64,

    /// Per-file details of an inbound file transfer, in the order the sender listed them.
    /// Present from WaitingForUserConsent on; `files` holds the same names.
    #[serde(default)]
    #[ts(optional)]
    pub file_details: Option<Vec<TransferFile>>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, TS)]
#[ts(export)]
pub struct TransferFile {
    /// Name as announced by the sender.
    pub name: String,
    /// Size in bytes as announced by the sender.
    pub size: u64,
    /// MIME type as announced by the sender ("application/octet-stream" if it gave none).
    pub mime_type: String,
    /// Where the file is written if the transfer is accepted.
    pub destination: String,
}
