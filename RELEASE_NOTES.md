# Release notes

## rust-s3 0.37.4

### Highlights

- ETags passed to `Bucket::complete_multipart_upload`, object tag keys and values,
  and bucket location constraints are now XML-escaped. Thanks to Zachariah Mithani
  (AploSec) for the ETag report.
- Upload IDs and the version ID passed to `Bucket::get_object_attributes` are now
  percent-encoded in the query string.

### Migration notes

- Pass these values as the service returned them. If you already escape or encode
  them before calling `rust-s3`, stop doing so, or they will be encoded twice.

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
