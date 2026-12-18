"""Offline contract tests for the Immich 3.4.3 / 4.0.0 endpoints used by the bot."""
import asyncio
import hashlib
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

import main as bot


ASSET = "59af7800-e6ac-4047-8856-ba748901b220"
ALBUM = "64a96c6c-aa30-43bb-91fe-673aee0b6d2d"
DATE = datetime(2026, 12, 18, 19, 30, tzinfo=timezone(timedelta(hours=3)))
API = "https://immich.invalid/api/"
KEY = "test-key"


def response(code, body):
    result = Mock(status_code=code)
    result.json.return_value = body
    return result


def created():
    return response(201, {"status": "created", "id": ASSET})


def duplicate_check(**changes):
    item = {"id": "0", "action": "reject", "reason": "duplicate", "assetId": ASSET, "isTrashed": False}
    return response(200, {"results": [{**item, **changes}]})


def albums(name="Telegram Upload"):
    return response(200, [{"albumName": name, "id": ALBUM}])


def added():
    return response(200, [{"id": ASSET, "success": True}])


class ImmichTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.photo = Path(self.temp.name) / "photo.jpg"
        self.photo.write_bytes(b"test media")
        self.request = self.enterContext(patch.object(bot.requests, "request"))
        self.enterContext(patch.object(bot, "IMMICH_URL", "https://immich.invalid"))
        self.enterContext(patch.object(bot, "ALBUM_CACHE", {}))

    def upload(self, *responses, **kwargs):
        self.request.side_effect = responses
        return bot._upload_file_path_to_immich_sync(
            str(self.photo), self.photo.name, DATE, 1, KEY, **kwargs
        )

    def test_scopes_are_checked_without_mutating_the_library(self):
        scopes = ["asset.upload", "asset.update", "album.read", "album.create", "albumAsset.create", "user.read"]
        self.request.return_value = response(200, {"permissions": scopes})
        self.assertEqual(bot._check_api_key_permissions_sync(KEY), dict.fromkeys(scopes, True))
        self.request.assert_called_once_with(
            "GET", API + "api-keys/me", headers={"x-api-key": KEY, "Accept": "application/json"},
            timeout=10, allow_redirects=False,
        )

    def test_missing_and_all_permissions(self):
        self.request.return_value = response(200, {"permissions": ["user.read"]})
        self.assertFalse(bot._check_api_key_permissions_sync(KEY)["asset.upload"])
        self.request.return_value = response(200, {"permissions": ["all"]})
        self.assertTrue(all(bot._check_api_key_permissions_sync(KEY).values()))

    def test_setup_does_not_replace_a_working_mapping_with_an_incomplete_key(self):
        update = Mock()
        update.message.reply_text = AsyncMock(return_value=AsyncMock())
        self.request.side_effect = [
            response(200, {"email": "user@example.org"}), response(200, {"permissions": ["user.read"]})
        ]
        with patch.object(bot, "save_user_mapping") as save, patch.object(bot, "load_user_mapping") as load:
            asyncio.run(bot.handle_setup(update, Mock(args=[KEY])))
            save.assert_not_called()
            load.assert_not_called()
        self.assertTrue(all(call.args[0] == "GET" for call in self.request.call_args_list))

    def test_upload_and_patch_caption(self):
        self.assertEqual(self.upload(
            created(), response(200, {"id": ASSET}), albums("Trip"), added(),
            extra_album="Trip", caption="Lake\n#album Trip",
        ), ("success", ASSET))
        upload, caption, listing, add = self.request.call_args_list
        self.assertEqual(upload.args, ("POST", API + "assets"))
        self.assertEqual(upload.kwargs["data"], {
            "fileCreatedAt": "2026-12-18T16:30:00+00:00",
            "fileModifiedAt": "2026-12-18T16:30:00+00:00", "isFavorite": "false",
        })
        self.assertEqual(upload.kwargs["files"]["assetData"][0], "photo.jpg")
        self.assertNotIn("Content-Type", upload.kwargs["headers"])
        self.assertEqual(caption.args, ("PATCH", API + "assets/" + ASSET))
        self.assertEqual(caption.kwargs["json"], {"description": "Lake"})
        self.assertEqual(listing.args, ("GET", API + "albums"))
        self.assertEqual(add.args, ("PUT", API + "albums/" + ALBUM + "/assets"))
        self.assertEqual(add.kwargs["json"], {"ids": [ASSET]})

    def test_new_album_uses_requested_name_and_naive_time_gets_offset(self):
        self.assertEqual(self.upload(
            created(), response(200, []), response(201, {"id": ALBUM}), added(),
            extra_album="Trip", override_date=DATE.replace(tzinfo=None),
        ), ("success", ASSET))
        calls = self.request.call_args_list
        self.assertIsNotNone(datetime.fromisoformat(calls[0].kwargs["data"]["fileCreatedAt"]).tzinfo)
        self.assertEqual(calls[2].kwargs["json"], {"albumName": "Trip"})

    def test_duplicate_and_existing_album_membership_are_idempotent(self):
        self.assertEqual(self.upload(
            response(200, {"status": "duplicate", "id": ASSET}), duplicate_check(), albums(),
            response(200, [{"id": ASSET, "success": False, "error": "duplicate"}]),
        ), ("duplicate", ASSET))
        check = self.request.call_args_list[1]
        self.assertEqual(check.args, ("POST", API + "assets/bulk-upload-check"))
        self.assertEqual(check.kwargs["json"], {
            "assets": [{"id": "0", "checksum": hashlib.sha1(self.photo.read_bytes()).hexdigest()}]
        })

    def test_duplicate_without_id_uses_server_asset_id(self):
        self.assertEqual(self.upload(
            response(200, {"status": "duplicate"}), duplicate_check(), albums(), added(),
        ), ("duplicate", ASSET))
        self.assertEqual(self.request.call_args.kwargs["json"], {"ids": [ASSET]})

    def test_conflict_requires_verified_checksum(self):
        self.assertEqual(self.upload(response(409, {}), duplicate_check(), albums(), added()),
                         ("duplicate", ASSET))

    def test_invalid_or_trashed_duplicates_fail_closed(self):
        for changes in ({"isTrashed": True}, {"assetId": None}, {"action": "accept"},
                        {"reason": "unsupported-format"}, {"id": "other"}, {"assetId": ALBUM}):
            with self.subTest(changes=changes):
                self.request.reset_mock()
                self.assertEqual(self.upload(
                    response(200, {"status": "duplicate", "id": ASSET}), duplicate_check(**changes),
                ), ("error", None))
                self.assertEqual(self.request.call_count, 2)

    def test_conflict_without_match_is_an_error(self):
        self.assertEqual(self.upload(response(409, {}), response(200, {"results": []})), ("error", None))

    def test_bad_upload_responses_are_not_duplicates(self):
        for code, body in [(201, {"status": "created"}), (200, {"id": ASSET}), (302, {}), (403, {}), (503, {})]:
            with self.subTest(code=code):
                self.assertEqual(self.upload(response(code, body)), ("error", None))
        self.assertIn("❌", bot._upload_report("error"))

    def test_failed_description_or_album_lookup_stops_processing(self):
        self.assertEqual(self.upload(created(), response(403, {}), caption="Lake"), ("error", None))
        self.request.reset_mock()
        self.assertEqual(self.upload(created(), response(503, {})), ("error", None))
        self.assertEqual(self.request.call_count, 2)

    def test_watch_folder_retains_file_until_retry_completes(self):
        def process():
            return asyncio.run(bot.process_directory_content(
                self.temp.name, DATE, "watchdog", user_config={"api_key": KEY},
            ))[0]

        lock = Path(self.temp.name) / "lock.lock"
        lock.write_text("active")
        with patch.object(bot, "LOCK_FILE_PATH", str(lock)), patch.object(bot, "IMPORT_DIR", self.temp.name):
            self.request.side_effect = [
                created(), albums(), response(200, [{"id": ASSET, "success": False, "error": "no_permission"}])
            ]
            self.assertEqual(process()["error"], 1)
            self.assertTrue(self.photo.exists())
            self.request.side_effect = [
                response(200, {"status": "duplicate", "id": ASSET}), duplicate_check(), albums(), added(),
            ]
            self.assertEqual(process()["duplicate"], 1)
            self.assertFalse(self.photo.exists())
            self.assertEqual(lock.read_text(), "active")

    def test_album_rejects_mismatched_results(self):
        self.assertEqual(self.upload(
            created(), albums(), response(200, [{"id": ALBUM, "success": True}]),
        ), ("error", None))

    def test_photographer_album_failure_cannot_report_success(self):
        self.assertEqual(self.upload(
            created(), response(200, {"id": ASSET}), albums(), added(), albums("Alex"), response(403, {}),
            fotografo="Alex",
        ), ("error", None))
        self.assertEqual(self.request.call_count, 6)


if __name__ == "__main__":
    unittest.main()
