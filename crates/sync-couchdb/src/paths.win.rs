//! Refuse Windows reparse points, including directory junctions.

use std::fs::Metadata;
use std::os::windows::fs::MetadataExt;

pub(super) fn is_link(meta: &Metadata) -> bool {
    const REPARSE_POINT: u32 = 0x0400;
    meta.file_attributes() & REPARSE_POINT != 0
}
