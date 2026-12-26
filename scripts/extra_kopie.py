"""
dish: extra kopie van de back-ups bij Backblaze B2, los van Google.

Draait na backup.py. Neemt van Drive de databankdumps van de laatste week, het
nieuwste archief met foto's en pdf's en alle stukken van Teamleader, en zet bij
Backblaze wat daar nog niet staat. Elk bestand gaat 90 dagen op slot (compliance):
niemand kan het in die tijd wissen of wijzigen. Bestanden die blijven gelden, krijgen
op tijd een nieuwe termijn. Dit script wist nooit iets.

Met --proef leest het de nieuwste dump terug en probeert het een testbestand te wissen.

Deze repo en de logs zijn publiek: druk nooit de naam van de opslagplaats, sleutels,
links of een ruw antwoord van Backblaze af.
"""

import base64
import gzip
import hashlib
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

from googleapiclient.errors import HttpError
from googleapiclient.http import MediaIoBaseDownload

from backup import BESTANDEN_PREFIX, TEAMLEADER_PREFIX, fail, get_drive_service, log

AUTHORIZE_URL = "https://api.backblazeb2.com/b2api/v3/b2_authorize_account"
LOCK_DAYS = 90
RENEW_BELOW_DAYS = 45
DUMP_DAYS = 7
TEST_NAME = "proef-vergrendeling.txt"


def in_ms(days: int) -> int:
    return int((datetime.now(timezone.utc) + timedelta(days=days)).timestamp() * 1000)


class Backblaze:
    def __init__(self, key_id: str, key: str):
        token = base64.b64encode(f"{key_id}:{key}".encode()).decode()
        try:
            account = self._open(urllib.request.Request(AUTHORIZE_URL, headers={"Authorization": f"Basic {token}"}))
        except urllib.error.HTTPError as exc:
            fail(f"Backblaze refused the key (HTTP {exc.code}). Check both secrets.")
        api = account["apiInfo"]["storageApi"]
        self.token = account["authorizationToken"]
        self.api_url = api["apiUrl"]
        self.download_url = api["downloadUrl"]
        self.capabilities = set(api["capabilities"])
        self.account_id = account["accountId"]
        self.bucket_id = api.get("bucketId")
        self.bucket_name = api.get("bucketName")
        if "eu-central" not in api.get("s3ApiUrl", ""):
            fail("The Backblaze account is not in the European region.")
        if not self.bucket_id:
            fail("The Backblaze key is not limited to one bucket.")

    @staticmethod
    def _open(request):
        with urllib.request.urlopen(request, timeout=300) as response:
            return json.load(response)

    def call(self, name: str, body: dict) -> dict:
        return self._open(urllib.request.Request(
            f"{self.api_url}/b2api/v3/{name}",
            data=json.dumps(body).encode(),
            headers={"Authorization": self.token},
        ))

    def newest(self) -> dict[str, dict]:
        """De nieuwste versie van elk bestand."""
        found: dict[str, dict] = {}
        start = None
        while True:
            page = self.call("b2_list_file_names", {"bucketId": self.bucket_id, "maxFileCount": 1000, "startFileName": start})
            found.update({f["fileName"]: f for f in page["files"]})
            start = page.get("nextFileName")
            if not start:
                return found

    def upload(self, path: Path, name: str) -> dict:
        sha1 = hashlib.sha1()
        with open(path, "rb") as handle:
            for block in iter(lambda: handle.read(1 << 20), b""):
                sha1.update(block)
        for attempt in range(1, 4):  # Backblaze vraagt bij drukte om een nieuw uploadadres
            target = self.call("b2_get_upload_url", {"bucketId": self.bucket_id})
            try:
                with open(path, "rb") as handle:
                    return self._open(urllib.request.Request(target["uploadUrl"], data=handle, headers={
                        "Authorization": target["authorizationToken"],
                        "X-Bz-File-Name": urllib.parse.quote(name),
                        "Content-Type": "application/octet-stream",
                        "Content-Length": str(path.stat().st_size),
                        "X-Bz-Content-Sha1": sha1.hexdigest(),
                        "X-Bz-File-Retention-Mode": "compliance",
                        "X-Bz-File-Retention-Retain-Until-Timestamp": str(in_ms(LOCK_DAYS)),
                    }))
            except (urllib.error.URLError, TimeoutError) as exc:
                code = getattr(exc, "code", None)
                if attempt == 3 or (code and code < 500 and code not in (401, 408, 429)):
                    raise
        raise AssertionError("unreachable")

    def locked_until(self, file_id: str) -> int:
        """Tijdstip in ms tot wanneer het bestand op slot staat (compliance), anders 0."""
        retention = self.call("b2_get_file_info", {"fileId": file_id}).get("fileRetention") or {}
        value = retention.get("value") or {}
        return value.get("retainUntilTimestamp") or 0 if value.get("mode") == "compliance" else 0


def wanted_from_drive(service, folder_id: str) -> list[dict]:
    files: list[dict] = []
    token = None
    while True:
        page = service.files().list(
            q=f"'{folder_id}' in parents and name contains 'dish-' and trashed = false",
            fields="nextPageToken, files(id, name, md5Checksum, createdTime)",
            orderBy="createdTime desc", pageSize=1000, pageToken=token,
            supportsAllDrives=True, includeItemsFromAllDrives=True,
        ).execute()
        files += page.get("files", [])
        token = page.get("nextPageToken")
        if not token:
            break
    since = (datetime.now(timezone.utc) - timedelta(days=DUMP_DAYS)).isoformat()
    wanted: dict[str, dict] = {}  # nieuwste eerst, dus de eerste met een naam telt
    archive_found = False
    for f in files:
        name = f["name"]
        if name.startswith(TEAMLEADER_PREFIX):
            wanted.setdefault(name, f)
        elif name.startswith(BESTANDEN_PREFIX):
            if not archive_found:
                wanted[name] = f
                archive_found = True
        elif name.endswith(".sql.gz") and f["createdTime"] > since:
            wanted.setdefault(name, f)
    if not archive_found or not any(n.endswith(".sql.gz") for n in wanted):
        fail("No recent backups found on Drive.")
    return list(wanted.values())


def fetch(service, entry: dict, path: Path) -> None:
    with open(path, "wb") as handle:
        downloader = MediaIoBaseDownload(handle, service.files().get_media(fileId=entry["id"], supportsAllDrives=True))
        done = False
        while not done:
            _, done = downloader.next_chunk()
    with open(path, "rb") as handle:
        if hashlib.file_digest(handle, "md5").hexdigest() != entry["md5Checksum"]:
            fail("A file from Drive arrived damaged.")


def copy(service, b2: Backblaze, folder_id: str, workdir: Path) -> None:
    present = b2.newest()
    wanted = wanted_from_drive(service, folder_id)
    added = renewed = 0
    for entry in wanted:
        existing = present.get(entry["name"])
        if existing and existing.get("contentMd5") == entry["md5Checksum"]:
            file_id = existing["fileId"]
            lasting = entry["name"].startswith((TEAMLEADER_PREFIX, BESTANDEN_PREFIX))
            if lasting and b2.locked_until(file_id) < in_ms(RENEW_BELOW_DAYS):
                b2.call("b2_update_file_retention", {
                    "fileId": file_id, "fileName": entry["name"],
                    "fileRetention": {"mode": "compliance", "retainUntilTimestamp": in_ms(LOCK_DAYS)},
                })
                renewed += 1
            continue
        path = workdir / "kopie"
        fetch(service, entry, path)
        result = b2.upload(path, entry["name"])
        path.unlink()
        if result.get("contentMd5") != entry["md5Checksum"]:
            fail("A copy at Backblaze differs from the file on Drive.")
        if b2.locked_until(result["fileId"]) < in_ms(LOCK_DAYS - 1):
            fail("A copy at Backblaze is not locked.")
        added += 1
    log(f"Backblaze: {len(wanted)} files expected, {added} added, {renewed} locks renewed.")

    present = b2.newest()
    missing = [e for e in wanted if present.get(e["name"], {}).get("contentMd5") != e["md5Checksum"]]
    if missing:
        fail(f"{len(missing)} files are missing at Backblaze.")
    log(f"Backblaze copy complete: {len(present)} files, {sum(f['contentLength'] for f in present.values()):,} bytes.")


def rehearse(b2: Backblaze, workdir: Path) -> None:
    if {"listBuckets", "readBucketRetentions"} <= b2.capabilities:
        bucket = b2.call("b2_list_buckets", {"accountId": b2.account_id, "bucketId": b2.bucket_id})["buckets"][0]
        lock = (bucket.get("fileLockConfiguration") or {}).get("value") or {}
        default = lock.get("defaultRetention") or {}
        log(f"Bucket: {bucket['bucketType']}, Object Lock {lock.get('isFileLockEnabled')}, "
            f"default lock {default.get('mode')} {default.get('period')}.")
    present = b2.newest()
    dump = max((n for n in present if n.endswith(".sql.gz")), default=None)
    if not dump:
        fail("No dump at Backblaze.")
    path = workdir / "teruggelezen.sql.gz"
    request = urllib.request.Request(
        f"{b2.download_url}/file/{b2.bucket_name}/{urllib.parse.quote(dump)}", headers={"Authorization": b2.token})
    with urllib.request.urlopen(request, timeout=300) as response, open(path, "wb") as handle:
        while block := response.read(1 << 20):
            handle.write(block)
    size = 0
    tail = b""
    with gzip.open(path) as handle:
        while block := handle.read(1 << 20):
            size += len(block)
            tail = (tail + block)[-4096:]
    if b"PostgreSQL database dump complete" not in tail:
        fail("The dump at Backblaze is not complete.")
    log(f"Newest dump read back from Backblaze: complete, {size:,} bytes unpacked.")

    # Zonder dit recht zou een weigering niets zeggen over het slot zelf.
    log(f"This key may delete files: {'deleteFiles' in b2.capabilities}.")
    test = workdir / TEST_NAME
    test.write_text("Proef: dit bestand mag niet te wissen zijn.\n")
    file_id = b2.upload(test, TEST_NAME)["fileId"]
    attempts = {
        "delete": ("b2_delete_file_version", {"fileId": file_id, "fileName": TEST_NAME, "bypassGovernance": True}),
        "shorten the lock": ("b2_update_file_retention", {
            "fileId": file_id, "fileName": TEST_NAME, "bypassGovernance": True,
            "fileRetention": {"mode": "compliance", "retainUntilTimestamp": in_ms(1)}}),
        "remove the lock": ("b2_update_file_retention", {
            "fileId": file_id, "fileName": TEST_NAME, "bypassGovernance": True,
            "fileRetention": {"mode": None, "retainUntilTimestamp": None}}),
    }
    for what, (name, body) in attempts.items():
        try:
            b2.call(name, body)
        except urllib.error.HTTPError as exc:
            code = json.loads(exc.read() or b"{}").get("code")
            log(f"Attempt to {what}: refused (HTTP {exc.code}, {code}).")
        else:
            fail(f"Attempt to {what} succeeded: the lock does not work.")
    if b2.locked_until(file_id) < in_ms(LOCK_DAYS - 1):
        fail("The test file is not locked anymore.")
    log("Lock works: the test file is still there and still locked.")


def main() -> None:
    key_id, key = os.environ.get("B2_KEY_ID", "").strip(), os.environ.get("B2_APPLICATION_KEY", "").strip()
    folder_id = os.environ.get("GDRIVE_FOLDER_ID")
    if not key_id or not key or not folder_id:
        fail("B2_KEY_ID, B2_APPLICATION_KEY or GDRIVE_FOLDER_ID is not set.")
    if key_id.endswith("0001"):
        fail("B2_KEY_ID is the first key, which was withdrawn. Create a new one.")
    b2 = Backblaze(key_id, key)
    needed = {"listFiles", "readFiles", "writeFiles", "readFileRetentions", "writeFileRetentions"}
    if needed - b2.capabilities:
        fail(f"The Backblaze key misses: {', '.join(sorted(needed - b2.capabilities))}")
    workdir = Path("/tmp/dish-extra")
    workdir.mkdir(parents=True, exist_ok=True)
    try:
        copy(get_drive_service(), b2, folder_id, workdir)
        if "--proef" in sys.argv[1:]:
            rehearse(b2, workdir)
    except urllib.error.HTTPError as exc:
        fail(f"Backblaze answered HTTP {exc.code}.")
    except HttpError as exc:
        fail(f"Drive answered HTTP {exc.resp.status}.")


if __name__ == "__main__":
    main()
