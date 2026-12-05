//
// Copyright (c) 2025 ZettaScale Technology
//
// This program and the accompanying materials are made available under the
// terms of the Eclipse Public License 2.0 which is available at
// http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
// which is available at https://www.apache.org/licenses/LICENSE-2.0.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
// Contributors:
//   ZettaScale Zenoh Team, <zenoh@zettascale.tech>
//
#![cfg(feature = "test")]
use std::num::NonZeroUsize;

use honez_shm::shm::{Segment, SegmentCreateError};

/// Creates the segment `id`, which no other segment of the test holds.
///
/// Each process that uses shared memory removes the orphaned segments of the host when it starts
/// and when it exits. That cleanup can take a new segment before its creator locks it. The
/// creation then fails with `SegmentExists`, the cleanup removes the name, and the next creation
/// makes the segment: the caller tries again, as the POSIX provider does.
fn create_segment(id: u64, len: NonZeroUsize) -> Segment<u64> {
    loop {
        match Segment::create(id, len) {
            Ok(segment) => return segment,
            Err(SegmentCreateError::SegmentExists) => std::thread::yield_now(),
            Err(error) => panic!("Cannot create the segment {id}: {error:?}"),
        }
    }
}

#[test]
fn create() {
    let id = (line!() as u64) + ((std::process::id() as u64) << 32);
    let len = 1024.try_into().unwrap();
    let created_segment = create_segment(id, len);
    assert!(created_segment.len() >= len);
}

#[test]
fn create_concurrent() {
    let id = (line!() as u64) + ((std::process::id() as u64) << 32);
    let len = 1024.try_into().unwrap();
    let created_segment = create_segment(id, len);
    assert!(created_segment.len() >= len);
    assert!(Segment::create(id, len).is_err());
}

#[test]
fn create_and_open() {
    let id = (line!() as u64) + ((std::process::id() as u64) << 32);
    let len = 1024.try_into().unwrap();
    let created_segment = create_segment(id, len);
    let opened_segment = Segment::open(id).unwrap();
    assert!(created_segment.len() >= len);
    assert!(opened_segment.len() >= len);
}

#[test]
fn create_and_open_and_reopen() {
    let id = (line!() as u64) + ((std::process::id() as u64) << 32);
    let len = 1024.try_into().unwrap();
    let created_segment = create_segment(id, len);
    let opened_segment = Segment::open(id).unwrap();
    let opened_segment2 = Segment::open(id).unwrap();
    assert!(created_segment.len() >= len);
    assert!(opened_segment.len() >= len);
    assert!(opened_segment2.len() >= len);
}

#[test]
fn create_and_open_and_reopen_and_open_closed() {
    let id = (line!() as u64) + ((std::process::id() as u64) << 32);
    let len = 1024.try_into().unwrap();
    let created_segment = create_segment(id, len);
    let opened_segment = Segment::open(id).unwrap();
    assert!(created_segment.len() >= len);
    assert!(opened_segment.len() >= len);

    drop(created_segment);

    let opened_segment2 = Segment::open(id).unwrap();
    assert!(opened_segment2.len() >= len);
}

#[test]
fn no_persistency() {
    let id = (line!() as u64) + ((std::process::id() as u64) << 32);
    let len = 1024.try_into().unwrap();
    let created_segment = create_segment(id, len);
    assert!(created_segment.len() >= len);
    drop(created_segment);

    assert!(Segment::open(id).is_err());
}

#[test]
fn recreate_many_times() {
    let id = (line!() as u64) + ((std::process::id() as u64) << 32);
    let len = 1024.try_into().unwrap();

    for _ in 0..100 {
        // The segment of the iteration before does not persist, so only a cleanup of another
        // process can make this creation try again.
        assert!(Segment::open(id).is_err());
        let created_segment = create_segment(id, len);
        let opened_segment = Segment::open(id).unwrap();
        assert!(created_segment.len() >= len);
        assert!(opened_segment.len() >= len);
    }

    assert!(Segment::open(id).is_err());
}

#[test]
fn expect_no_overcommit() {
    let id = (line!() as u64) + ((std::process::id() as u64) << 32);
    let len = (1024 * 1024 * 1024 * 1024 * 1024).try_into().unwrap(); // 1 PB of memory
    assert!(Segment::create(id, len).is_err());
}
