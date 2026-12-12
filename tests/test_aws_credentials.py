import unittest
from unittest.mock import patch,Mock
from gh_ecosystem.aws_credentials import ingest_environment
from gh_ecosystem import ingest,raw_store

class CredentialTests(unittest.TestCase):
    def config(self):return {'storage':{'backend':'aws_s3'},'inspection':{'timeout_seconds':10}}
    def test_no_fallback_even_with_owner_profile_or_container_endpoint(self):
        with self.assertRaises(ValueError):ingest_environment(self.config(),{'AWS_PROFILE':'gh-owner','AWS_CONTAINER_CREDENTIALS_FULL_URI':'http://fixture'})
    def test_sanitized_environment_preserves_only_explicit_session(self):
        e={k:'fixture' for k in ('AWS_ACCESS_KEY_ID','AWS_SECRET_ACCESS_KEY','AWS_SESSION_TOKEN')}
        e.update(GH_INGEST_EXPIRES_AT='2099-01-01T00:00:00Z',AWS_PROFILE='gh-owner',AWS_WEB_IDENTITY_TOKEN_FILE='private',AWS_CONTAINER_CREDENTIALS_RELATIVE_URI='/creds')
        result=ingest_environment(self.config(),e)
        self.assertNotIn('AWS_PROFILE',result);self.assertNotIn('AWS_WEB_IDENTITY_TOKEN_FILE',result)
        self.assertNotIn('AWS_CONTAINER_CREDENTIALS_RELATIVE_URI',result)
        self.assertEqual(result['AWS_EC2_METADATA_DISABLED'],'true')
        e['GH_INGEST_EXPIRES_AT']='2000-01-01T00:00:00Z'
        with self.assertRaises(ValueError):ingest_environment(self.config(),e)
    def test_ingest_denied_before_download(self):
        with patch.dict('os.environ',{},clear=True),patch.object(ingest,'read_manifest') as read:
            with self.assertRaisesRegex(ValueError,'fallback'):ingest.acquire_sample(self.config(),'2024-01-01-0')
        read.assert_not_called()

    def test_raw_request_refuses_owner_profile_before_any_cli_call(self):
        store=raw_store.S3RawStore('fixture-bucket','raw','ap-southeast-2',10)
        with patch.dict('os.environ',{'AWS_PROFILE':'gh-owner'},clear=True),patch.object(raw_store.subprocess,'run') as cli:
            with self.assertRaisesRegex(ValueError,'fallback'):store.request('head-object','2024-01-01-0')
        cli.assert_not_called()
