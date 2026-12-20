"""Lossless GCAM storage, compatible with MySQL COMPRESS/UNCOMPRESS.

The column comment is the format discriminator; never guess from payload bytes.
"""
import struct
import zlib

GCAM_STORAGE_COMMENT = "brain:gcam:zlib-v1"
GCAM_MIGRATION_COMMENT_PREFIX = "brain:gcam-migration:"
MAX_GCAM_BYTES = 64 * 1024 * 1024


def compressed_column(data_type, comment):
    if data_type.lower() == "json":
        return False
    if data_type.lower() == "longblob" and comment == GCAM_STORAGE_COMMENT:
        return True
    raise ValueError("GDELT_GCAM_STORAGE_UNSUPPORTED")


def encode_gcam(text):
    if text is None:
        return None
    raw = text.encode("utf-8")
    if not raw or len(raw) > MAX_GCAM_BYTES:
        raise ValueError("GDELT_GCAM_LENGTH_INVALID")
    packed = zlib.compress(raw, 1)
    return struct.pack("<I", len(raw)) + packed + (b"." if packed.endswith(b" ") else b"")


def decode_gcam(payload):
    if payload is None:
        return None
    if not isinstance(payload, (bytes, bytearray, memoryview)):
        raise ValueError("GDELT_GCAM_BINARY_REQUIRED")
    payload = bytes(payload)
    if len(payload) < 5:
        raise ValueError("GDELT_GCAM_HEADER_INVALID")
    size, = struct.unpack("<I", payload[:4])
    if not 0 < size <= MAX_GCAM_BYTES:
        raise ValueError("GDELT_GCAM_LENGTH_INVALID")
    stream = zlib.decompressobj()
    raw = stream.decompress(payload[4:], size + 1)
    if (len(raw) != size or not stream.eof or stream.unconsumed_tail
            or stream.unused_data not in (b"", b".")):
        raise ValueError("GDELT_GCAM_STREAM_INVALID")
    # MySQL protects a trailing space in the COMPRESSED stream from trimming.
    # The uncompressed JSON need not end in a space.
    if stream.unused_data == b"." and payload[-2:-1] != b" ":
        raise ValueError("GDELT_GCAM_SUFFIX_INVALID")
    return raw.decode("utf-8")
