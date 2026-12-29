import os
import unittest
from datetime import datetime
from unittest.mock import MagicMock, patch
import pipeline


class CollectionWindows(unittest.TestCase):
    def run_job(self, service, hour, dates=(), exists=False, errors=None, minute=0):
        clock = MagicMock()
        clock.now.return_value = pipeline._ET.localize(datetime(2026, 11, 16, hour, minute))
        env = dict(RAILWAY_SERVICE_NAME=service, R2_ACCOUNT_ID="x", R2_ACCESS_KEY_ID="x",
                   R2_SECRET_ACCESS_KEY="x", R2_BUCKET_NAME="x")
        self.enterContext(patch.dict(os.environ, env))
        self.enterContext(patch.object(pipeline, "datetime", clock))
        for name in ("_load_calendar", "make_r2", "fetch_intraday", "fetch_via_dxlink", "tasty_auth", "upload_df", "save_manifest"):
            setattr(self, name, self.enterContext(patch.object(pipeline, name)))
        self.enterContext(patch.object(pipeline, "is_trading_day", return_value=True))
        self.enterContext(patch.object(pipeline, "load_manifest", return_value={"dates": dates}))
        self.enterContext(patch.object(pipeline, "_r2_key_exists", return_value=exists))
        if errors:
            self.tasty_auth.side_effect = errors
            self.fetch_via_dxlink.return_value = [{"OpenInterest": 10}]
        pipeline.main()

    def test_retry_before_capture_only(self):
        from tasty_oauth import TastyAuthError
        with patch.object(pipeline.OAuthTokenManager, "from_env"), patch.object(pipeline.time, "sleep") as sleep:
            self.run_job("qqq-data-pipeline", 7,
                         errors=[TastyAuthError("oauth-token", status=503),
                                 TastyAuthError("oauth-token", detail="ConnectionError"), {}])
        self.assertEqual(sleep.call_count, 2)
        self.fetch_via_dxlink.assert_called_once()
        self.upload_df.assert_called_once()
        self.save_manifest.assert_called_once()

    def test_no_retry_after_rejection_or_deadline(self):
        from tasty_oauth import TastyAuthError
        for hour, minute, status, detail in [(7, 0, 400, "invalid_grant"), (9, 29, 503, "unavailable")]:
            with patch.object(pipeline.OAuthTokenManager, "from_env"), patch.object(pipeline.time, "sleep") as sleep:
                with self.assertRaises(TastyAuthError):
                    self.run_job("qqq-data-pipeline", hour, minute=minute,
                                 errors=[TastyAuthError("oauth-token", status=status, detail=detail)])
                sleep.assert_not_called()
                self.fetch_via_dxlink.assert_not_called()
                self.upload_df.assert_not_called()
                self.save_manifest.assert_not_called()

    def test_oversleep_cannot_authenticate_after_open(self):
        from tasty_oauth import TastyAuthError, startup_authenticate
        auth = MagicMock(side_effect=TastyAuthError("oauth-token", status=503))
        window = MagicMock(side_effect=[True, True, False])
        with patch.object(pipeline.time, "sleep"), self.assertRaisesRegex(TastyAuthError, "outside-session"):
            startup_authenticate(auth, window, [300], MagicMock())
        auth.assert_called_once()

    def test_grant_rejection_is_sanitized_and_terminal(self):
        from tasty_oauth import _auth_error_from_response
        response = MagicMock(status_code=400, headers={})
        response.json.return_value = {"error": {"error-code": "invalid_grant",
                                                "error-description": "Grant deactivated private-text"}}
        error = _auth_error_from_response("oauth-token", response)
        self.assertFalse(error.transient)
        self.assertIn("invalid_grant:deactivated", str(error))
        self.assertNotIn("private-text", str(error))

    def test_evening_cannot_replace_missing_morning(self):
        with self.assertRaisesRegex(RuntimeError, "require the morning chain"):
            self.run_job("qqq-prices-pipeline", 17)
        self.fetch_via_dxlink.assert_not_called()
        self.upload_df.assert_not_called()

    def test_deployment_outside_window(self):
        self.run_job("qqq-data-pipeline", 17)
        self.make_r2.assert_not_called()

    def test_existing_morning_archive(self):
        self.run_job("qqq-data-pipeline", 7, ["2026-11-16"], True)
        self.fetch_intraday.assert_not_called()
        self.upload_df.assert_not_called()
