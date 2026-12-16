import base64
import gzip
import hashlib
import unittest
from unittest.mock import patch

from shared.model100_h1_features import canonical,digest
from shared.storage_model100 import verify_legacy_envelope
from shared.storage_payloads import StorageConflict


class ExistingEnvelope(unittest.TestCase):
    def fixture(self):
        value=dict(precise=1.2345678901234567,negative_zero=-0.0,groups={'news':[]})
        raw=canonical(value).encode()
        envelope={'_brain_storage_codec':'gzip-base64-v1',
                  '_brain_storage_payload_b64':base64.b64encode(gzip.compress(raw,mtime=0)).decode(),
                  '_brain_storage_raw_sha256':hashlib.sha256(raw).hexdigest()}
        return value,envelope

    def test_existing_bytes_are_verified_and_returned_unchanged(self):
        value,envelope=self.fixture();original=dict(envelope)
        self.assertIs(verify_legacy_envelope(envelope,digest(value)),envelope)
        self.assertEqual(original,envelope)

    def test_both_original_hashes_remain_mandatory(self):
        value,envelope=self.fixture()
        with self.assertRaisesRegex(StorageConflict,'LEGACY_RICH_SHA_MISMATCH'):
            verify_legacy_envelope(envelope,'0'*64)
        envelope['_brain_storage_raw_sha256']='0'*64
        with self.assertRaisesRegex(StorageConflict,'LEGACY_RICH_SHA_MISMATCH'):
            verify_legacy_envelope(envelope,digest(value))

    def test_unknown_codec_and_invalid_base64_fail_closed(self):
        value,envelope=self.fixture();envelope['_brain_storage_codec']='unknown'
        with self.assertRaisesRegex(StorageConflict,'UNSUPPORTED_LEGACY'):
            verify_legacy_envelope(envelope,digest(value))
        envelope['_brain_storage_codec']='gzip-base64-v1';envelope['_brain_storage_payload_b64']='not base64!'
        with self.assertRaisesRegex(StorageConflict,'INVALID_LEGACY_RICH_ENCODING'):
            verify_legacy_envelope(envelope,digest(value))

    def test_incomplete_or_concatenated_streams_are_not_accepted(self):
        value,envelope=self.fixture()
        stream=base64.b64decode(envelope['_brain_storage_payload_b64'])
        for invalid in (stream[:-1],stream+stream):
            envelope['_brain_storage_payload_b64']=base64.b64encode(invalid).decode()
            with self.assertRaisesRegex(StorageConflict,'LEGACY_RICH_DECODE_LIMIT'):
                verify_legacy_envelope(envelope,digest(value))


if __name__=='__main__':unittest.main()
