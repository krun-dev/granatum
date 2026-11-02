use super::*;

#[test]
fn bounded_read_size_checks_reject_limit_plus_one_and_wrong_exact_size() {
    validate_content_length("object", 1024, 1024, None).unwrap();
    assert!(validate_content_length("object", 1025, 1024, None)
        .unwrap_err()
        .contains("exceeds limit"));
    validate_content_length("object", 1024, 2048, Some(1024)).unwrap();
    assert!(validate_content_length("object", 1023, 2048, Some(1024))
        .unwrap_err()
        .contains("differs from expected"));
    assert!(checked_range_end(u64::MAX).is_err());

    let missing = opendal::Error::new(ErrorKind::NotFound, "missing");
    assert!(optional_not_found(true, &missing));
    assert!(!optional_not_found(false, &missing));
    let denied = opendal::Error::new(ErrorKind::PermissionDenied, "denied");
    assert!(!optional_not_found(true, &denied));
}
