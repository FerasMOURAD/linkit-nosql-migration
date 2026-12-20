#!/usr/bin/env python3
"""
Migration ETL : SQLite -> MongoDB.

Ce script fait 4 choses :
1. EXTRACT   : lit les tables depuis la base SQLite source (en lecture seule).
2. TRANSFORM : convertit les dates texte en vrais objets datetime, regroupe les tags
               et le résumé auteur dans chaque post, et marque les anomalies sans rien perdre.
3. LOAD      : vide puis remplit les collections MongoDB
               et crée les index utiles aux requêtes.
4. TRACE     : enregistre un rapport JSON dans logs/ avec les compteurs et durées.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import time
from datetime import datetime
from pathlib import Path

from pymongo import ASCENDING, DESCENDING, MongoClient


def parse_dt(value: str | None) -> tuple[datetime | None, bool]:
    """
    Convertit une date texte SQLite en objet datetime Python (stocké en ISODate dans MongoDB).
    Retourne (datetime, was_fallback_format).
    """
    if value is None or not str(value).strip():
        return None, False
    text = str(value).strip()
    for i, fmt in enumerate(("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d")):
        try:
            return datetime.strptime(text, fmt), (i > 0)
        except ValueError:
            continue
    raise ValueError(f"Format de date non reconnu : {value!r}")


def migrate_to_mongo(sqlite_path: Path, mongo_uri: str, db_name: str) -> dict:
    t_start = time.perf_counter()
    run_id = datetime.now().strftime("%Y%m%d_%H%M%S")

    # 1. Connexion SQLite et MongoDB
    sql_con = sqlite3.connect(str(sqlite_path))
    sql_con.execute("PRAGMA query_only = ON")
    sql_con.row_factory = sqlite3.Row
    cur = sql_con.cursor()

    client = MongoClient(mongo_uri)
    mdb = client[db_name]

    stats: dict = {
        "run_id": run_id,
        "source_db": str(sqlite_path),
        "target_mongo_db": db_name,
        "started_at": datetime.now().isoformat(timespec="seconds"),
        "collections": {},
        "transformations": {
            "posts_missing_title_flagged": 0,
            "comments_empty_or_null_flagged": 0,
            "self_likes_flagged": 0,
            "dates_parsed": 0,
        },
        "errors": [],
    }

    # --- A. USERS ---
    t0 = time.perf_counter()
    mdb["users"].drop()
    users_by_id: dict[int, dict] = {}
    user_docs = []

    for row in cur.execute("SELECT * FROM users"):
        dt, _ = parse_dt(row["created_at"])
        stats["transformations"]["dates_parsed"] += 1 if dt else 0
        doc = {
            "_id": row["id"],
            "pseudo": row["pseudo"],
            "full_name": row["full_name"],
            "email": row["email"],
            "city": row["city"],
            "company": row["company"],
            "bio": row["bio"],
            "created_at": dt,
        }
        user_docs.append(doc)
        users_by_id[row["id"]] = {
            "id": row["id"],
            "pseudo": row["pseudo"],
            "city": row["city"],
        }

    if user_docs:
        mdb["users"].insert_many(user_docs, ordered=False)
    stats["collections"]["users"] = {
        "read": len(user_docs),
        "inserted": mdb["users"].count_documents({}),
        "duration_sec": round(time.perf_counter() - t0, 3),
    }

    # --- B. POSTS (avec tags imbriqués + résumé auteur + compteurs) ---
    t0 = time.perf_counter()
    mdb["posts"].drop()

    # Pré-chargement en mémoire des tags et compteurs par post_id (évite les JOIN lents)
    tags_by_post: dict[int, list[str]] = {}
    for post_id, tag_name in cur.execute(
        "SELECT pt.post_id, t.name FROM post_tags pt JOIN tags t ON pt.tag_id = t.id"
    ):
        tags_by_post.setdefault(post_id, []).append(tag_name)

    likes_count_by_post: dict[int, int] = dict(
        cur.execute("SELECT post_id, COUNT(*) FROM likes GROUP BY post_id").fetchall()
    )
    comments_count_by_post: dict[int, int] = dict(
        cur.execute("SELECT post_id, COUNT(*) FROM comments GROUP BY post_id").fetchall()
    )

    post_docs = []
    post_author_map: dict[int, int] = {}
    for row in cur.execute("SELECT * FROM posts"):
        pid = row["id"]
        aid = row["author_id"]
        post_author_map[pid] = aid
        dt, _ = parse_dt(row["created_at"])
        stats["transformations"]["dates_parsed"] += 1 if dt else 0

        missing_title = row["title"] is None or str(row["title"]).strip() == ""
        missing_content = row["content"] is None or str(row["content"]).strip() == ""
        if missing_title:
            stats["transformations"]["posts_missing_title_flagged"] += 1

        post_docs.append(
            {
                "_id": pid,
                "author": users_by_id[aid],
                "title": row["title"],
                "content": row["content"],
                "tags": sorted(tags_by_post.get(pid, [])),
                "likes_count": likes_count_by_post.get(pid, 0),
                "comments_count": comments_count_by_post.get(pid, 0),
                "anomalies": {
                    "missing_title": missing_title,
                    "missing_content": missing_content,
                },
                "created_at": dt,
            }
        )

    if post_docs:
        mdb["posts"].insert_many(post_docs, ordered=False)
    stats["collections"]["posts"] = {
        "read": len(post_docs),
        "inserted": mdb["posts"].count_documents({}),
        "duration_sec": round(time.perf_counter() - t0, 3),
    }

    # --- C. COMMENTS ---
    t0 = time.perf_counter()
    mdb["comments"].drop()
    comment_docs = []
    for row in cur.execute("SELECT * FROM comments"):
        dt, _ = parse_dt(row["created_at"])
        stats["transformations"]["dates_parsed"] += 1 if dt else 0
        is_empty = row["content"] is None or str(row["content"]).strip() == ""
        if is_empty:
            stats["transformations"]["comments_empty_or_null_flagged"] += 1
        comment_docs.append(
            {
                "_id": row["id"],
                "post_id": row["post_id"],
                "user_id": row["user_id"],
                "content": row["content"],
                "is_empty": is_empty,
                "created_at": dt,
            }
        )

    if comment_docs:
        mdb["comments"].insert_many(comment_docs, ordered=False)
    stats["collections"]["comments"] = {
        "read": len(comment_docs),
        "inserted": mdb["comments"].count_documents({}),
        "duration_sec": round(time.perf_counter() - t0, 3),
    }

    # --- D. LIKES ---
    t0 = time.perf_counter()
    mdb["likes"].drop()
    like_docs = []
    for row in cur.execute("SELECT * FROM likes"):
        dt, _ = parse_dt(row["created_at"])
        stats["transformations"]["dates_parsed"] += 1 if dt else 0
        is_self_like = row["user_id"] == post_author_map.get(row["post_id"])
        if is_self_like:
            stats["transformations"]["self_likes_flagged"] += 1
        like_docs.append(
            {
                "user_id": row["user_id"],
                "post_id": row["post_id"],
                "is_self_like": is_self_like,
                "created_at": dt,
            }
        )

    if like_docs:
        mdb["likes"].insert_many(like_docs, ordered=False)
    stats["collections"]["likes"] = {
        "read": len(like_docs),
        "inserted": mdb["likes"].count_documents({}),
        "duration_sec": round(time.perf_counter() - t0, 3),
    }

    # --- E. MESSAGES ---
    t0 = time.perf_counter()
    mdb["messages"].drop()
    msg_docs = []
    for row in cur.execute("SELECT * FROM messages"):
        dt, _ = parse_dt(row["sent_at"])
        stats["transformations"]["dates_parsed"] += 1 if dt else 0
        msg_docs.append(
            {
                "_id": row["id"],
                "from_user": row["from_user"],
                "to_user": row["to_user"],
                "content": row["content"],
                "sent_at": dt,
            }
        )

    if msg_docs:
        mdb["messages"].insert_many(msg_docs, ordered=False)
    stats["collections"]["messages"] = {
        "read": len(msg_docs),
        "inserted": mdb["messages"].count_documents({}),
        "duration_sec": round(time.perf_counter() - t0, 3),
    }

    # --- F. INDEXATION POUR LES REQUÊTES ---
    t0 = time.perf_counter()
    mdb["users"].create_index([("pseudo", ASCENDING)], unique=True)
    mdb["users"].create_index([("city", ASCENDING)])

    mdb["posts"].create_index([("author.id", ASCENDING), ("created_at", DESCENDING)])
    mdb["posts"].create_index([("tags", ASCENDING)])
    mdb["posts"].create_index([("likes_count", DESCENDING)])
    mdb["posts"].create_index([("created_at", DESCENDING)])

    mdb["comments"].create_index([("user_id", ASCENDING)])
    mdb["comments"].create_index([("post_id", ASCENDING)])
    mdb["comments"].create_index([("is_empty", ASCENDING)])

    mdb["likes"].create_index([("user_id", ASCENDING), ("post_id", ASCENDING)], unique=True)
    mdb["likes"].create_index([("created_at", ASCENDING)])

    mdb["messages"].create_index([("from_user", ASCENDING), ("sent_at", DESCENDING)])
    mdb["messages"].create_index([("to_user", ASCENDING), ("sent_at", DESCENDING)])
    stats["indexes_duration_sec"] = round(time.perf_counter() - t0, 3)

    # Enregistrement de la trace dans une collection MongoDB dédiée (historique des runs)
    stats["total_duration_sec"] = round(time.perf_counter() - t_start, 3)
    stats["status"] = "SUCCESS"
    mdb["migration_logs"].insert_one(dict(stats))

    sql_con.close()
    client.close()
    return stats


def main() -> None:
    root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(description="Migration SQLite -> MongoDB (LinkIt)")
    parser.add_argument("--db", type=Path, default=root / "Data" / "linkit_source_mini.db")
    parser.add_argument("--mongo-uri", default="mongodb://localhost:27017/")
    parser.add_argument("--mongo-db", default="linkit_mini")
    parser.add_argument("--log-out", type=Path, default=None)
    args = parser.parse_args()

    stats = migrate_to_mongo(args.db, args.mongo_uri, args.mongo_db)

    log_path = args.log_out or (root / "logs" / f"mongo_migration_{args.mongo_db}.json")
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_path.write_text(json.dumps(stats, indent=2, default=str, ensure_ascii=False), encoding="utf-8")

    print(f"Migration MongoDB terminée -> base '{args.mongo_db}' en {stats['total_duration_sec']}s")
    for coll, info in stats["collections"].items():
        print(f"  - {coll:10s} : {info['read']:>7,} lus -> {info['inserted']:>7,} insérés ({info['duration_sec']}s)")
    print(f"  - Transformations : {stats['transformations']}")
    print(f"  - Log sauvegardé  : {log_path}")


if __name__ == "__main__":
    main()
