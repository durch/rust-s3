# Release notes

## rust-s3 0.37.3

### Highlights

- Object keys with a `.` or `..` path segment now return
  `S3Error::DotSegmentInObjectKey`. Thanks to
  [@NotAFlightRisk](https://github.com/NotAFlightRisk) for the report.

### Migration notes

- If your keys use dot segments as relative paths on purpose, including keys such
  as `./file.txt`, either normalize them before calling `rust-s3` or call
  `Bucket::with_dot_segments_resolved()` to keep the previous behavior. Don't
  enable it for keys built from untrusted input.
- Keys that climb above the bucket root, such as `../key`, are always refused with
  `S3Error::ObjectKeyOutsideBucket`.
- S3 itself allows some keys with dot segments. `rust-s3` could not address those
  objects before and still can't, but it now reports an error.
