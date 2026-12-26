"""
dish — Dagelijkse DB backup naar Google Drive.

Workflow:
1. pg_dump → gecomprimeerd .sql.gz bestand lokaal
2. Upload naar Google Drive folder via service account
3. Foto's en pdf's uit Supabase Storage → dish-bestanden-<datum>-<code>.tar.gz,
   enkel als er sinds de vorige keer iets wijzigde (de code hoort bij de inhoud).
   Elke keer lezen we het archief terug van Drive en kijken we na of het volledig is
4. Verwijder backups ouder dan 30 dagen uit Drive
5. Het archief van Teamleader (duizenden pdf's die niet meer wijzigen) →
   dish-teamleader-<datum>-<volgnummer>.tar met een .json ernaast. Elke nacht enkel wat
   er nog niet in zat. Deze stukken horen samen en worden nooit opgekuist

Deze repo en de logs zijn publiek: druk nooit bestandsnamen, links of geheimen af.
"""

import gzip
import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import tarfile
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

from google.auth import default as google_auth_default
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from googleapiclient.http import MediaFileUpload, MediaIoBaseDownload

RETENTION_DAYS = 30
BACKUP_PREFIX = "dish-"
BESTANDEN_PREFIX = "dish-bestanden-"
TEAMLEADER_PREFIX = "dish-teamleader-"
TEAMLEADER_BUCKET = "teamleader"
TEAMLEADER_CHUNK_BYTES = 150_000_000
TEAMLEADER_CHUNK_FILES = 1000
BESTANDEN_URL = "https://qwvmjwdnnmgxbxbxfmhh.supabase.co/functions/v1/bestanden-backup"
DRIVE_SCOPES = ["https://www.googleapis.com/auth/drive.file"]

# Expliciet pad naar pg_dump 17 — runner heeft v16 als default op PATH
PG_DUMP_BIN = "/usr/lib/postgresql/17/bin/pg_dump"
PSQL_BIN = "/usr/lib/postgresql/17/bin/psql"


def fail(message: str, exit_code: int = 1) -> None:
    print(f"::error::{message}", flush=True)
    sys.exit(exit_code)


def log(message: str) -> None:
    print(f"[{datetime.now(timezone.utc).isoformat()}] {message}", flush=True)


def run_pg_dump(db_url: str, output_path: Path) -> None:
    """Run pg_dump with --no-owner and --no-privileges for portable restores."""
    log("Starting pg_dump...")
    raw_path = output_path.with_suffix("")  # .sql intermediate

    # Verifieer dat we de juiste pg_dump gebruiken
    version_check = subprocess.run([PG_DUMP_BIN, "--version"], capture_output=True, text=True)
    log(f"Using: {version_check.stdout.strip()}")

    cmd = [
        PG_DUMP_BIN,
        "--no-owner",
        "--no-privileges",
        "--clean",
        "--if-exists",
        "--quote-all-identifiers",
        "--file", str(raw_path),
        db_url,
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        fail(f"pg_dump failed: {result.stderr}")

    log(f"pg_dump complete. Raw size: {raw_path.stat().st_size:,} bytes")

    log("Compressing with gzip...")
    with open(raw_path, "rb") as f_in, gzip.open(output_path, "wb", compresslevel=9) as f_out:
        shutil.copyfileobj(f_in, f_out)
    raw_path.unlink()

    log(f"Compressed size: {output_path.stat().st_size:,} bytes")


def get_drive_service():
    creds, _ = google_auth_default(scopes=DRIVE_SCOPES)
    return build("drive", "v3", credentials=creds, cache_discovery=False)


def upload_to_drive(service, file_path: Path, folder_id: str) -> str:
    log(f"Uploading {file_path.name} to Drive folder {folder_id}...")
    media = MediaFileUpload(str(file_path), mimetype="application/octet-stream" if file_path.suffix != ".gz" else "application/gzip", resumable=True)
    metadata = {"name": file_path.name, "parents": [folder_id]}
    try:
        result = service.files().create(
            body=metadata, media_body=media, fields="id, name, size", supportsAllDrives=True
        ).execute()
    except HttpError as exc:
        fail(f"Drive upload failed: {exc}")
    log(f"Upload complete. File ID: {result['id']} | Size: {int(result.get('size', 0)):,} bytes")
    return result["id"]


def query(db_url: str, sql: str) -> str:
    result = subprocess.run([PSQL_BIN, "-X", "-At", "-c", sql, db_url], capture_output=True, text=True)
    if result.returncode != 0:
        fail("Reading from the database failed.")
    return result.stdout.strip()


def list_storage(db_url: str, teamleader: bool) -> list[dict]:
    raw = query(db_url, f"""
        select coalesce(json_agg(json_build_object(
            'bucket', bucket_id, 'naam', name, 'grootte', (metadata->>'size')::bigint,
            'type', metadata->>'mimetype', 'etag', metadata->>'eTag') order by bucket_id, name), '[]')
        from storage.objects where metadata is not null
          and bucket_id {'=' if teamleader else '<>'} '{TEAMLEADER_BUCKET}'""")
    return json.loads(raw)


def signed_links(secret: str, bucket: str, names: list[str]) -> dict[str, str]:
    request = urllib.request.Request(
        BESTANDEN_URL,
        data=json.dumps({"bucket": bucket, "namen": names}).encode(),
        headers={"Content-Type": "application/json", "x-sync-secret": secret},
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        return {link["naam"]: link["url"] for link in json.load(response)["links"]}


def download(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=60) as response:
        return response.read()


def build_storage_archive(db_url: str, files: list[dict], output_path: Path) -> None:
    """Alle bestanden in een tar.gz, onder <bucket>/<naam>, plus manifest.json."""
    secret = query(db_url, "select decrypted_secret from vault.decrypted_secrets where name = 'yuki_sync_secret'")
    links: dict[tuple[str, str], str] = {}
    try:
        for bucket in sorted({f["bucket"] for f in files}):
            names = [f["naam"] for f in files if f["bucket"] == bucket]
            for start in range(0, len(names), 200):
                for name, url in signed_links(secret, bucket, names[start:start + 200]).items():
                    links[(bucket, name)] = url
        with ThreadPoolExecutor(max_workers=8) as pool:
            contents = list(pool.map(lambda f: download(links[(f["bucket"], f["naam"])]), files))
    except Exception as exc:  # de fouttekst kan een link bevatten: enkel de soort tonen
        fail(f"Downloading storage files failed: {type(exc).__name__}")

    wrong = sum(1 for f, content in zip(files, contents) if len(content) != f["grootte"])
    if wrong:
        fail(f"{wrong} storage files have an unexpected size.")

    with tarfile.open(output_path, "w:gz") as archive:
        manifest = json.dumps(files, ensure_ascii=False, indent=1).encode()
        for name, content in [("manifest.json", manifest)] + [
            (f"{f['bucket']}/{f['naam']}", content) for f, content in zip(files, contents)
        ]:
            info = tarfile.TarInfo(name)
            info.size = len(content)
            archive.addfile(info, io.BytesIO(content))


def verify_storage_archive(service, file_id: str, files: list[dict]) -> None:
    """Haalt het archief terug van Drive en kijkt na of elk bestand er volledig in zit."""
    buffer = io.BytesIO()
    try:
        downloader = MediaIoBaseDownload(buffer, service.files().get_media(fileId=file_id, supportsAllDrives=True))
        done = False
        while not done:
            _, done = downloader.next_chunk()
    except HttpError as exc:
        fail(f"Reading the storage archive back failed: {exc}")
    buffer.seek(0)
    expected = {f"{f['bucket']}/{f['naam']}": f["grootte"] for f in files}
    found: dict[str, int] = {}
    manifest = None
    try:
        with tarfile.open(fileobj=buffer, mode="r:gz") as archive:
            for member in archive:
                content = archive.extractfile(member).read()
                if member.name == "manifest.json":
                    manifest = json.loads(content)
                else:
                    found[member.name] = len(content)
    except (tarfile.TarError, OSError, EOFError, ValueError) as exc:
        fail(f"The storage archive on Drive is damaged: {type(exc).__name__}")
    if manifest != files or found != expected:
        fail("The storage archive on Drive does not match the storage files.")
    log(f"Storage archive read back from Drive: {len(found)} files, all complete.")


def backup_storage(service, db_url: str, folder_id: str, workdir: Path, timestamp: str) -> str:
    """Geeft het Drive-id van de back-up die bij de huidige bestanden hoort."""
    files = list_storage(db_url, teamleader=False)
    if not files:
        fail("No storage files found.")
    code = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()[:12]
    log(f"Storage: {len(files)} files, {sum(f['grootte'] for f in files):,} bytes")

    try:
        existing = service.files().list(
            q=f"'{folder_id}' in parents and name contains '{BESTANDEN_PREFIX}' and trashed = false",
            fields="files(id, name)",
            pageSize=1000,
            supportsAllDrives=True,
            includeItemsFromAllDrives=True,
        ).execute()
    except HttpError as exc:
        fail(f"Could not list storage backups: {exc}")
    for f in existing.get("files", []):
        if f["name"].endswith(f"-{code}.tar.gz"):
            log(f"Storage unchanged since {f['name']}, no new upload.")
            verify_storage_archive(service, f["id"], files)
            return f["id"]

    path = workdir / f"{BESTANDEN_PREFIX}{timestamp}-{code}.tar.gz"
    build_storage_archive(db_url, files, path)
    file_id = upload_to_drive(service, path, folder_id)
    verify_storage_archive(service, file_id, files)
    return file_id


def list_teamleader_drive(service, folder_id: str) -> dict[str, dict]:
    found: dict[str, dict] = {}
    token = None
    while True:
        try:
            page = service.files().list(
                q=f"'{folder_id}' in parents and name contains '{TEAMLEADER_PREFIX}' and trashed = false",
                fields="nextPageToken, files(id, name, md5Checksum)",
                pageSize=1000,
                pageToken=token,
                supportsAllDrives=True,
                includeItemsFromAllDrives=True,
            ).execute()
        except HttpError as exc:
            fail(f"Could not list Teamleader backups: {exc}")
        found.update({f["name"]: f for f in page.get("files", [])})
        token = page.get("nextPageToken")
        if not token:
            return found


def teamleader_chunks(files: list[dict]):
    chunk: list[dict] = []
    size = 0
    for f in files:
        if chunk and (len(chunk) >= TEAMLEADER_CHUNK_FILES or size + f["grootte"] > TEAMLEADER_CHUNK_BYTES):
            yield chunk
            chunk, size = [], 0
        chunk.append(f)
        size += f["grootte"]
    if chunk:
        yield chunk


def backup_teamleader(service, db_url: str, folder_id: str, workdir: Path) -> None:
    """Bewaart enkel wat nog in geen enkel stuk op Drive zit, en kijkt de bestaande stukken na."""
    files = list_storage(db_url, teamleader=True)
    on_drive = list_teamleader_drive(service, folder_id)

    # Een stuk telt pas als de .json er staat en het archief op Drive nog dezelfde inhoud heeft.
    saved: set[tuple[str, str]] = set()
    damaged = 0
    for name, entry in on_drive.items():
        if not name.endswith(".json"):
            continue
        try:
            manifest = json.loads(service.files().get_media(fileId=entry["id"], supportsAllDrives=True).execute())
        except (HttpError, ValueError) as exc:
            fail(f"Reading a Teamleader manifest failed: {type(exc).__name__}")
        archive = on_drive.get(name.removesuffix(".json") + ".tar")
        if not archive or archive.get("md5Checksum") != manifest["md5"]:
            damaged += 1
            continue
        saved.update((f["naam"], f["etag"]) for f in manifest["bestanden"])
    if damaged:
        log(f"::warning::{damaged} Teamleader archives are missing or damaged, their files are saved again.")

    todo = [f for f in files if (f["naam"], f["etag"]) not in saved]
    log(f"Teamleader: {len(files)} files, {len(todo)} not saved yet, {sum(f['grootte'] for f in todo):,} bytes")
    if not todo:
        return

    secret = query(db_url, "select decrypted_secret from vault.decrypted_secrets where name = 'yuki_sync_secret'")
    timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d-%H%M")
    skipped = 0
    for number, chunk in enumerate(teamleader_chunks(todo), start=1):
        try:
            links: dict[str, str] = {}
            names = [f["naam"] for f in chunk]
            for start in range(0, len(names), 200):
                links.update(signed_links(secret, TEAMLEADER_BUCKET, names[start:start + 200]))
            with ThreadPoolExecutor(max_workers=8) as pool:
                contents = list(pool.map(lambda f: download(links[f["naam"]]), chunk))
        except Exception as exc:  # de fouttekst kan een link bevatten: enkel de soort tonen
            fail(f"Downloading Teamleader files failed: {type(exc).__name__}")

        # Een bestand dat net opnieuw opgehaald wordt, kan intussen gewijzigd zijn: volgende nacht.
        good = [(f, content) for f, content in zip(chunk, contents) if len(content) == f["grootte"]]
        skipped += len(chunk) - len(good)
        if not good:
            continue

        base = f"{TEAMLEADER_PREFIX}{timestamp}-{number:03d}"
        path = workdir / f"{base}.tar"
        with tarfile.open(path, "w") as archive:
            for f, content in good:
                info = tarfile.TarInfo(f"{TEAMLEADER_BUCKET}/{f['naam']}")
                info.size = len(content)
                archive.addfile(info, io.BytesIO(content))
        with open(path, "rb") as handle:
            md5 = hashlib.file_digest(handle, "md5").hexdigest()
        file_id = upload_to_drive(service, path, folder_id)
        uploaded = service.files().get(fileId=file_id, fields="md5Checksum", supportsAllDrives=True).execute()
        if uploaded.get("md5Checksum") != md5:
            fail("A Teamleader archive on Drive does not match what was sent.")
        path.unlink()

        manifest_path = workdir / f"{base}.json"
        manifest_path.write_text(json.dumps({"md5": md5, "bestanden": [f for f, _ in good]}, ensure_ascii=False))
        upload_to_drive(service, manifest_path, folder_id)
        manifest_path.unlink()
        log(f"Teamleader part {number}: {len(good)} files saved.")
    if skipped:
        log(f"::warning::{skipped} Teamleader files changed during the backup, next run saves them.")


def cleanup_old_backups(service, folder_id: str, retention_days: int, keep_id: str) -> None:
    log(f"Cleaning up backups older than {retention_days} days...")
    cutoff = datetime.now(timezone.utc) - timedelta(days=retention_days)

    query = (
        f"'{folder_id}' in parents "
        f"and name contains '{BACKUP_PREFIX}' "
        f"and trashed = false"
    )
    try:
        response = service.files().list(
            q=query,
            fields="files(id, name, createdTime)",
            pageSize=100,
            supportsAllDrives=True,
            includeItemsFromAllDrives=True,
        ).execute()
    except HttpError as exc:
        log(f"::warning::Could not list files for cleanup: {exc}")
        return

    deleted = 0
    for f in response.get("files", []):
        created = datetime.fromisoformat(f["createdTime"].replace("Z", "+00:00"))
        if created < cutoff and f["id"] != keep_id and not f["name"].startswith(TEAMLEADER_PREFIX):
            try:
                service.files().delete(fileId=f["id"], supportsAllDrives=True).execute()
                log(f"Deleted old backup: {f['name']}")
                deleted += 1
            except HttpError as exc:
                log(f"::warning::Failed to delete {f['name']}: {exc}")

    log(f"Cleanup complete. {deleted} old backups deleted.")


def main() -> None:
    db_url = os.environ.get("SUPABASE_DB_URL")
    folder_id = os.environ.get("GDRIVE_FOLDER_ID")
    if not db_url:
        fail("SUPABASE_DB_URL environment variable is not set.")
    if not folder_id:
        fail("GDRIVE_FOLDER_ID environment variable is not set.")

    timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    workdir = Path("/tmp/dish-backup")
    workdir.mkdir(parents=True, exist_ok=True)
    backup_path = workdir / f"{BACKUP_PREFIX}{timestamp}.sql.gz"

    run_pg_dump(db_url, backup_path)

    service = get_drive_service()
    upload_to_drive(service, backup_path, folder_id)
    storage_id = backup_storage(service, db_url, folder_id, workdir, timestamp)
    cleanup_old_backups(service, folder_id, RETENTION_DAYS, storage_id)
    backup_teamleader(service, db_url, folder_id, workdir)

    log("Backup completed successfully.")


if __name__ == "__main__":
    main()
