"""Exercise the bot against a disposable Immich instance created by CI."""
import secrets
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from PIL import Image

import main as bot


def smoke(version, port):
    # Ignore the deployment URL. The workflow publishes only a random loopback port.
    bot.IMMICH_URL = f"http://127.0.0.1:{int(port)}"
    api = bot.IMMICH_URL + "/api/"
    for _ in range(90):
        try:
            resp = requests.get(api + "server/version", timeout=3, allow_redirects=False)
            if resp.status_code == 200:
                break
        except requests.ConnectionError:
            pass
        time.sleep(2)
    else:
        raise RuntimeError("Immich did not become ready")

    info = resp.json()
    actual = "v{major}.{minor}.{patch}".format(**info)
    if actual != version:
        raise RuntimeError(f"Expected {version}, got {actual}")
    print("Immich", actual, flush=True)

    def call(method, path, **kwargs):
        response = requests.request(method, api + path, timeout=15, allow_redirects=False, **kwargs)
        response.raise_for_status()
        return response.json()

    credentials = {"email": "smoke@example.org", "password": secrets.token_urlsafe(24)}
    call("POST", "auth/admin-sign-up", json={**credentials, "name": "Smoke Test"})
    token = call("POST", "auth/login", json=credentials)["accessToken"]
    admin = {"Authorization": f"Bearer {token}"}
    key = call("POST", "api-keys", headers=admin, json={
        "name": "bot", "permissions": list(bot.REQUIRED_PERMISSIONS),
    })["secret"]

    # All bot calls use only its limited API key. Verify results independently.
    assert all(bot._check_api_key_permissions_sync(key).values())
    assert bot._immich_request("GET", "users/me", key).json()["email"] == credentials["email"]
    assert call("GET", "albums", headers=admin) == []

    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "smoke.jpg"
        Image.new("RGB", (72, 48), "navy").save(path)
        date = datetime.now(timezone.utc)

        def upload(album):
            return bot._upload_file_path_to_immich_sync(
                str(path), path.name, date, 1, key, extra_album=album, caption="Lake",
            )

        status, asset_id = upload("Trip")
        assert status == "success" and asset_id, status
        assert upload("Trip") == ("duplicate", asset_id)
        assert upload("Second") == ("duplicate", asset_id)

    asset = call("GET", f"assets/{asset_id}", headers=admin)
    assert asset["exifInfo"]["description"] == "Lake"
    albums = call("GET", "albums", headers=admin)
    assert len(albums) == 2
    assert {a["albumName"]: a["assetCount"] for a in albums} == {"Trip": 1, "Second": 1}
    print("OK: key scopes, upload, caption, duplicate, album retry and second album")


if __name__ == "__main__":
    smoke(sys.argv[1], sys.argv[2])
