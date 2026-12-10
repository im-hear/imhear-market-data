"Offline, bounded document-domain copy. Source tables are read-locked, never changed."

import argparse
import gzip
import hashlib
import json
import os
import sys
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path

from dotenv import dotenv_values
from psycopg.types.json import Jsonb
from pymysql.cursors import SSDictCursor

from imhear_market_data.core.document_worker import failure_info
from imhear_market_data.dart.client import DartError
from imhear_market_data.dart.postgres import migrate as dart_migrate
from imhear_market_data.documents.postgres import connect, lock_key
from imhear_market_data.news.postgres import migrate as news_migrate
from imhear_market_data.storage import connect as mysql_connect


@dataclass(frozen=True)
class Table:
    name: str
    columns: tuple[str, ...]
    keys: tuple[str, ...]
    json_columns: tuple[str, ...] = ()
    char_columns: tuple[str, ...] = ()


def table(name, columns, keys, json_columns="", char_columns=""):
    return Table(
        name,
        tuple(columns.split()),
        tuple(keys.split()),
        tuple(json_columns.split()),
        tuple(char_columns.split()),
    )


TABLES = (
    table(
        "dart_disclosures",
        (
            "receipt_no corp_code stock_code title receipt_date fingerprint revision "
            "payload first_collected_at last_collected_at"
        ),
        "receipt_no",
        "payload",
        "receipt_no corp_code stock_code fingerprint",
    ),
    table(
        "dart_outbox",
        "id event_id partition_key payload created_at published_at",
        "id",
        "",
        "partition_key",
    ),
    table("dart_checkpoints", "job_key scanned_from scanned_through completed_at", "job_key"),
    table(
        "dart_corporations",
        "corp_code stock_code name modified_on collected_at",
        "corp_code",
        "",
        "corp_code stock_code",
    ),
    table(
        "naver_news_documents",
        (
            "document_id original_url fingerprint revision published_at "
            "first_collected_at last_collected_at payload"
        ),
        "document_id",
        "payload",
        "document_id fingerprint",
    ),
    table(
        "naver_news_symbols",
        "document_id symbol query_hash search_query",
        "document_id symbol query_hash",
        "",
        "document_id symbol query_hash",
    ),
    table(
        "naver_news_search_snapshots",
        "document_id symbol query_hash collected_at payload",
        "document_id symbol query_hash",
        "payload",
        "document_id symbol query_hash",
    ),
    table(
        "naver_news_outbox",
        "id event_id partition_key payload created_at published_at",
        "id",
        "",
        "partition_key",
    ),
    table(
        "naver_news_checkpoints",
        (
            "job_key symbol search_query scanned_since observed_through completed_at "
            "last_attempt_at coverage"
        ),
        "job_key",
        "",
        "job_key symbol",
    ),
    table(
        "naver_news_budget", "app_hash request_day calls", "app_hash request_day", "", "app_hash"
    ),
)
DATES = {"receipt_date", "scanned_from", "scanned_through", "modified_on", "request_day"}
TIMES = {
    "first_collected_at",
    "last_collected_at",
    "created_at",
    "published_at",
    "completed_at",
    "collected_at",
    "scanned_since",
    "observed_through",
    "last_attempt_at",
}
OUTBOXES = {"dart_outbox", "naver_news_outbox"}


def canonical(spec, row):
    result = {}
    for col in spec.columns:
        value = row[col]
        if value is not None:
            if col in spec.json_columns and isinstance(value, str):
                value = json.loads(value)
            elif col in spec.char_columns:
                value = value.rstrip(" ")
            elif col in TIMES:
                if isinstance(value, str):
                    value = datetime.fromisoformat(value)
                value = value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
                value = value.isoformat(timespec="microseconds")
            elif isinstance(value, date):
                value = value.isoformat()
        result[col] = value
    return result


def encoded(spec, row):
    return (
        json.dumps(canonical(spec, row), sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        + "\n"
    ).encode("utf-8")


def ordered_select(spec, engine):
    order = []
    for col in spec.keys:
        if col == "id" or col in DATES:
            order.append(col)
        else:
            order.append(f"BINARY {col}" if engine == "mysql" else f'{col} COLLATE "C"')
    return f"SELECT {','.join(spec.columns)} FROM {spec.name} ORDER BY {','.join(order)}"


def file_hash(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def backup_source(source, directory, batch_size):
    directory.mkdir(parents=True, exist_ok=False)
    with source.cursor() as cur:
        cur.execute("SET SESSION information_schema_stats_expiry=0")
    manifest = {"formatVersion": 1, "createdAt": datetime.now(UTC).isoformat(), "tables": {}}
    for spec in TABLES:
        entry = {"rows": 0, "sha256": ""}
        if spec.name in OUTBOXES:
            with source.cursor() as cur:
                cur.execute(
                    (
                        "SELECT AUTO_INCREMENT FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s"
                    ),
                    (spec.name,),
                )
                entry["nextIdentity"] = int(cur.fetchone()["AUTO_INCREMENT"] or 1)
            entry["pending"] = 0
        digest = hashlib.sha256()
        path = directory / (spec.name + ".jsonl.gz")
        with source.cursor(SSDictCursor) as cur, gzip.open(path, "wb") as out:
            cur.execute(ordered_select(spec, "mysql"))
            while rows := cur.fetchmany(batch_size):
                for row in rows:
                    line = encoded(spec, row)
                    out.write(line)
                    digest.update(line)
                    entry["rows"] += 1
                    if spec.name in OUTBOXES and row["published_at"] is None:
                        entry["pending"] += 1
        entry["sha256"] = digest.hexdigest()
        entry["fileSha256"] = file_hash(path)
        manifest["tables"][spec.name] = entry
        print(
            json.dumps({"status": "backed-up", "table": spec.name, "rows": entry["rows"]}),
            flush=True,
        )
    # Manifest exists only after every backup file is complete.
    (directory / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


def read_manifest(directory):
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    if manifest.get("formatVersion") != 1 or set(manifest.get("tables", {})) != {
        s.name for s in TABLES
    }:
        raise ValueError("Invalid document backup manifest")
    for spec in TABLES:
        if (
            file_hash(directory / (spec.name + ".jsonl.gz"))
            != manifest["tables"][spec.name]["fileSha256"]
        ):
            raise ValueError("Document backup checksum differs")
    return manifest


def verify_manifest(target, directory, *, manifest=None, check_sequences=True):
    manifest = manifest or read_manifest(directory)
    for spec in TABLES:
        expected = manifest["tables"][spec.name]
        digest = hashlib.sha256()
        count = pending = 0
        with target.cursor(name="verify_" + spec.name) as cur:
            cur.execute(ordered_select(spec, "postgres"))
            for row in cur:
                digest.update(encoded(spec, row))
                count += 1
                if spec.name in OUTBOXES and row["published_at"] is None:
                    pending += 1
        if (
            count != expected["rows"]
            or digest.hexdigest() != expected["sha256"]
            or (spec.name in OUTBOXES and pending != expected["pending"])
        ):
            raise ValueError(f"Document content differs: {spec.name}")
    if check_sequences:
        verify_sequences(target, manifest)
    return manifest["tables"]


def verify_sequences(target, manifest):
    for spec in TABLES:
        if spec.name not in OUTBOXES:
            continue
        with target.cursor() as cur:
            # These identity names belong to the two fixed, versioned schemas.
            cur.execute(f"SELECT last_value,is_called FROM {spec.name}_id_seq")
            state = cur.fetchone()
            next_id = state["last_value"] + int(state["is_called"])
            cur.execute(f"SELECT COALESCE(MAX(id),0)+1 AS n FROM {spec.name}")
            required = max(cur.fetchone()["n"], manifest["tables"][spec.name]["nextIdentity"])
            if next_id < required:
                raise ValueError(f"Document identity differs: {spec.name}")


def restore_backup(target, directory):
    manifest = read_manifest(directory)
    dart_migrate(target)
    news_migrate(target)
    try:
        with target.cursor() as cur:
            # Bulk COPY has a larger finite budget; ordinary worker sessions keep 15s.
            cur.execute("SET LOCAL statement_timeout='10min'")
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (lock_key("documents:copy"),))
            # A worker started by mistake must not write into the target during copy.
            cur.execute(
                "LOCK TABLE " + ",".join(s.name for s in TABLES) + " IN SHARE ROW EXCLUSIVE MODE"
            )
            for spec in TABLES:
                cur.execute(f"SELECT EXISTS(SELECT 1 FROM {spec.name}) AS occupied")
                if cur.fetchone()["occupied"]:
                    raise ValueError("Document migration requires an empty target")
            for spec in TABLES:
                with (
                    gzip.open(
                        directory / (spec.name + ".jsonl.gz"), "rt", encoding="utf-8"
                    ) as source,
                    cur.copy(f"COPY {spec.name} ({','.join(spec.columns)}) FROM STDIN") as copy,
                ):
                    for line in source:
                        row = json.loads(line)
                        values = []
                        for col in spec.columns:
                            value = row[col]
                            if value is not None:
                                if col in spec.json_columns:
                                    value = Jsonb(value)
                                elif col in TIMES:
                                    value = datetime.fromisoformat(value)
                                elif col in DATES:
                                    value = date.fromisoformat(value)
                            values.append(value)
                        copy.write_row(values)
        verify_manifest(target, directory, manifest=manifest, check_sequences=False)
        with target.cursor() as cur:
            for spec in TABLES:
                if spec.name not in OUTBOXES:
                    continue
                cur.execute(f"SELECT COALESCE(MAX(id),0)+1 AS n FROM {spec.name}")
                next_id = max(cur.fetchone()["n"], manifest["tables"][spec.name]["nextIdentity"])
                cur.execute(
                    "SELECT setval(pg_get_serial_sequence(%s,'id'),%s,false)", (spec.name, next_id)
                )
        verify_sequences(target, manifest)
        target.commit()
        return manifest
    except BaseException:
        target.rollback()
        raise


def copy_database(source, target, directory, batch_size=1000):
    if not 1 <= batch_size <= 10000:
        raise ValueError("Copy batch size must be 1..10000")
    target.rollback()
    with target.cursor() as cur:
        cur.execute("SELECT 1")
    target.rollback()
    try:
        with source.cursor() as cur:
            cur.execute("SET SESSION lock_wait_timeout=10")
            cur.execute("LOCK TABLES " + ",".join(s.name + " READ" for s in TABLES))
        backup_source(source, directory, batch_size)
        return restore_backup(target, directory)
    finally:
        with source.cursor() as cur:
            cur.execute("UNLOCK TABLES")
        source.rollback()


def environment(path, prefix):
    if not path.is_file():
        raise ValueError("Environment file does not exist")
    for key, value in dotenv_values(path).items():
        if key.startswith(prefix) and value is not None:
            os.environ[key] = value


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["copy", "verify", "restore"])
    parser.add_argument("--source-env", type=Path)
    parser.add_argument("--target-env", type=Path, required=True)
    parser.add_argument("--backup-dir", type=Path, required=True)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args(argv)
    source = target = None
    try:
        environment(args.target_env, "DOCUMENT_PG_")
        target = connect()
        if args.command == "copy":
            if args.source_env is None:
                raise ValueError("Copy requires the source environment file")
            environment(args.source_env, "MYSQL_")
            source = mysql_connect()
            result = copy_database(source, target, args.backup_dir)
        elif args.command == "restore":
            result = restore_backup(target, args.backup_dir)
        else:
            result = {"formatVersion": 1, "tables": verify_manifest(target, args.backup_dir)}
        public = {"status": "verified", "tables": result["tables"]}
        if args.report:
            args.report.parent.mkdir(parents=True, exist_ok=True)
            args.report.write_text(json.dumps(public, indent=2), encoding="utf-8")
        print(json.dumps(public))
        return 0
    except Exception as exc:
        code, retryable = failure_info(exc, DartError)
        print(
            json.dumps({"status": "failed", "code": code, "retryable": retryable}), file=sys.stderr
        )
        return 2
    finally:
        if source:
            source.close()
        if target:
            target.close()


if __name__ == "__main__":
    sys.exit(main())
