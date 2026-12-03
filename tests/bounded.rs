//! A Message many times a chunk's size is uploaded by a media upload
//! written as it is read: it arrives whole and in order, and what the send
//! held stays a few pieces of it, whatever its length (open problem 38,
//! 2026-12-02; the runtime's byte budget charges a send that streams six
//! chunks, not the Message).
//!
//! One test in a program of its own: the allocator's count is the whole
//! process's, so nothing runs beside it.

use transport::loopback::LOOPBACK_TIMEOUT;
use transport::made::Made;
use transport::{Configured, Transport};
use xmip_core_transport_google_cloud_storage::GcsTransport;

#[global_allocator]
static HELD: xcore::held::Counted = xcore::held::Counted;

/// The Message uploaded: 16 MiB.
const LENGTH: u64 = 16 * 1024 * 1024;

/// What the send, its connection and the far end may hold together,
/// however long the Message: a few pieces and their buffers.
const BOUND: usize = 1024 * 1024;

#[test]
fn a_message_far_larger_than_a_chunk_is_uploaded_as_it_is_read_in_bounded_memory() {
    let sent = http::fixture::sent(LENGTH, |address, outgoing| {
        let transport = GcsTransport::new(format!("http://{address}"), "orders")
            .with_token("ya29.bounded")
            .timing_out_after(LOOPBACK_TIMEOUT);
        assert!(!transport.sending().gathered(), "{:?}", transport.sending());
        transport.send_from("in/large.edi", outgoing)
    });
    println!(
        "google-cloud-storage: {LENGTH} bytes uploaded, {} bytes held at most",
        sent.held
    );
    let drained = &sent.drained;
    assert_eq!(
        (
            drained.request.method.as_str(),
            drained.request.query_value("name")
        ),
        ("POST", Some("in/large.edi"))
    );
    assert_eq!(
        (drained.length, drained.digest),
        Made::digest(LENGTH),
        "whole and in order"
    );
    assert_eq!(sent.opens, 1, "read once");
    assert!(
        sent.held < BOUND,
        "{} bytes held while {LENGTH} were sent",
        sent.held
    );
}
