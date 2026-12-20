#!/usr/bin/env python3
"""
Requêtes Document & Hybride Q5 à Q9 : SQLite vs MongoDB (+ Neo4j pour Q5).

Chaque requête est exécutée en SQLite et en NoSQL, et on vérifie que les résultats
sont strictement identiques.
"""

from __future__ import annotations

import argparse
import os
import sqlite3
import time
from pathlib import Path

from neo4j import GraphDatabase
from pymongo import DESCENDING, MongoClient


def load_env(env_path: Path) -> None:
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())


# =====================================================================
# Q5 : Posts des comptes suivis par u, triés par date décroissante, avec l'auteur
#      (Hybride Neo4j -> MongoDB : Neo4j trouve les suivis, MongoDB lit les posts)
# =====================================================================
def q5_sql(cur: sqlite3.Cursor, user_id: int, limit: int = 20) -> list[tuple]:
    sql = """
    SELECT p.id, p.title, u.id, u.pseudo, substr(p.created_at, 1, 23)
    FROM posts p
    JOIN follows f ON p.author_id = f.followee_id
    JOIN users u ON u.id = p.author_id
    WHERE f.follower_id = ?
    ORDER BY p.created_at DESC, p.id ASC
    LIMIT ?
    """
    return [tuple(r) for r in cur.execute(sql, (user_id, limit)).fetchall()]


def q5_nosql(nsession, mdb, user_id: int, limit: int = 20) -> list[tuple]:
    # 1. Neo4j : qui suit l'utilisateur u ?
    followee_ids = [
        r["id"]
        for r in nsession.run(
            "MATCH (:User {id: $uid})-[:FOLLOWS]->(f:User) RETURN f.id AS id",
            uid=user_id,
        )
    ]
    if not followee_ids:
        return []
    # 2. MongoDB : lire les posts (auteur déjà imbriqué -> zéro jointure !)
    cursor = (
        mdb["posts"]
        .find(
            {"author.id": {"$in": followee_ids}},
            {"title": 1, "author.id": 1, "author.pseudo": 1, "created_at": 1},
        )
        .sort([("created_at", DESCENDING), ("_id", 1)])
        .limit(limit)
    )
    return [
        (
            d["_id"],
            d.get("title"),
            d["author"]["id"],
            d["author"]["pseudo"],
            d["created_at"].strftime("%Y-%m-%d %H:%M:%S.%f")[:23],
        )
        for d in cursor
    ]


# =====================================================================
# Q6 : Nombre de posts par tag
# =====================================================================
def q6_sql(cur: sqlite3.Cursor) -> list[tuple]:
    sql = """
    SELECT t.name, COUNT(*) AS nb
    FROM post_tags pt
    JOIN tags t ON pt.tag_id = t.id
    GROUP BY t.id, t.name
    ORDER BY nb DESC, t.name ASC
    """
    return [tuple(r) for r in cur.execute(sql).fetchall()]


def q6_mongo(mdb) -> list[tuple]:
    pipeline = [
        {"$unwind": "$tags"},
        {"$group": {"_id": "$tags", "nb": {"$sum": 1}}},
        {"$sort": {"nb": -1, "_id": 1}},
    ]
    return [(d["_id"], d["nb"]) for d in mdb["posts"].aggregate(pipeline)]


# =====================================================================
# Q7 : Nombre de likes regroupés par mois
# =====================================================================
def q7_sql(cur: sqlite3.Cursor) -> list[tuple]:
    sql = """
    SELECT substr(created_at, 1, 7) AS month, COUNT(*) AS nb
    FROM likes
    GROUP BY month
    ORDER BY month ASC
    """
    return [tuple(r) for r in cur.execute(sql).fetchall()]


def q7_mongo(mdb) -> list[tuple]:
    pipeline = [
        {
            "$group": {
                "_id": {"$dateToString": {"format": "%Y-%m", "date": "$created_at"}},
                "nb": {"$sum": 1},
            }
        },
        {"$sort": {"_id": 1}},
    ]
    return [(d["_id"], d["nb"]) for d in mdb["likes"].aggregate(pipeline)]


# =====================================================================
# Q8 : Nombre de commentaires par auteur, top 10
#      Choix documenté : on exclut les commentaires vides/NULL (bruit)
# =====================================================================
def q8_sql(cur: sqlite3.Cursor, limit: int = 10) -> list[tuple]:
    sql = """
    SELECT u.id, u.pseudo, COUNT(*) AS nb
    FROM comments c
    JOIN users u ON c.user_id = u.id
    WHERE c.content IS NOT NULL AND TRIM(c.content) != ''
    GROUP BY u.id, u.pseudo
    ORDER BY nb DESC, u.id ASC
    LIMIT ?
    """
    return [tuple(r) for r in cur.execute(sql, (limit,)).fetchall()]


def q8_mongo(mdb, limit: int = 10) -> list[tuple]:
    pipeline = [
        {"$match": {"is_empty": False}},
        {"$group": {"_id": "$user_id", "nb": {"$sum": 1}}},
        {"$sort": {"nb": -1, "_id": 1}},
        {"$limit": limit},
        {"$lookup": {"from": "users", "localField": "_id", "foreignField": "_id", "as": "u"}},
        {"$project": {"pseudo": {"$first": "$u.pseudo"}, "nb": 1}},
    ]
    return [(d["_id"], d["pseudo"], d["nb"]) for d in mdb["comments"].aggregate(pipeline)]


# =====================================================================
# Q9 : Détecter et compter les anomalies de contenu de façon structurée
# =====================================================================
def q9_sql(cur: sqlite3.Cursor) -> dict:
    missing_title = cur.execute(
        "SELECT COUNT(*) FROM posts WHERE title IS NULL OR TRIM(title) = ''"
    ).fetchone()[0]
    missing_content = cur.execute(
        "SELECT COUNT(*) FROM posts WHERE content IS NULL OR TRIM(content) = ''"
    ).fetchone()[0]
    empty_comments = cur.execute(
        "SELECT COUNT(*) FROM comments WHERE content IS NULL OR TRIM(content) = ''"
    ).fetchone()[0]
    return {
        "posts_missing_title": missing_title,
        "posts_missing_content": missing_content,
        "comments_empty_or_null": empty_comments,
        "total_anomalies": missing_title + missing_content + empty_comments,
    }


def q9_mongo(mdb) -> dict:
    post_anom = list(
        mdb["posts"].aggregate(
            [
                {
                    "$group": {
                        "_id": None,
                        "missing_title": {"$sum": {"$cond": ["$anomalies.missing_title", 1, 0]}},
                        "missing_content": {"$sum": {"$cond": ["$anomalies.missing_content", 1, 0]}},
                    }
                }
            ]
        )
    )[0]
    empty_comments = mdb["comments"].count_documents({"is_empty": True})
    return {
        "posts_missing_title": post_anom["missing_title"],
        "posts_missing_content": post_anom["missing_content"],
        "comments_empty_or_null": empty_comments,
        "total_anomalies": post_anom["missing_title"] + post_anom["missing_content"] + empty_comments,
    }


def main() -> None:
    root = Path(__file__).resolve().parent.parent
    load_env(root / ".env")

    parser = argparse.ArgumentParser(description="Test Q5-Q9 (SQLite vs MongoDB/Hybride)")
    parser.add_argument("--db", type=Path, default=root / "Data" / "linkit_source_mini.db")
    parser.add_argument("--mongo-db", default="linkit_mini")
    parser.add_argument("--neo4j-db", default="linkitmini")
    parser.add_argument("--user-id", type=int, default=1)
    args = parser.parse_args()

    sql_con = sqlite3.connect(str(args.db))
    sql_con.execute("PRAGMA query_only = ON")
    cur = sql_con.cursor()

    mongo_client = MongoClient("mongodb://localhost:27017/")
    mdb = mongo_client[args.mongo_db]

    neo_driver = GraphDatabase.driver(
        os.getenv("NEO4J_URI", "bolt://localhost:7687"),
        auth=(os.getenv("NEO4J_USER", "neo4j"), os.getenv("NEO4J_PASSWORD", "")),
    )

    with neo_driver.session(database=args.neo4j_db) as nsession:
        tests = [
            ("Q5 - Fil des comptes suivis (Hybride)", lambda: q5_sql(cur, args.user_id), lambda: q5_nosql(nsession, mdb, args.user_id)),
            ("Q6 - Nombre de posts par tag", lambda: q6_sql(cur), lambda: q6_mongo(mdb)),
            ("Q7 - Likes par mois", lambda: q7_sql(cur), lambda: q7_mongo(mdb)),
            ("Q8 - Top 10 commentateurs (hors vides)", lambda: q8_sql(cur), lambda: q8_mongo(mdb)),
            ("Q9 - Anomalies de contenu structurées", lambda: q9_sql(cur), lambda: q9_mongo(mdb)),
        ]

        for label, fn_sql, fn_nosql in tests:
            t0 = time.perf_counter()
            res_sql = fn_sql()
            ms_sql = (time.perf_counter() - t0) * 1000

            t0 = time.perf_counter()
            res_nosql = fn_nosql()
            ms_nosql = (time.perf_counter() - t0) * 1000

            same = res_sql == res_nosql
            print(f"\n=== {label} ===")
            print(f"  Identique SQL == NoSQL : {'OUI' if same else 'NON !'}")
            print(f"  Temps (1 run) -> SQLite: {ms_sql:.2f} ms | NoSQL: {ms_nosql:.2f} ms")
            if isinstance(res_nosql, list):
                print("  Aperçu top 3 :", res_nosql[:3])
            else:
                print("  Résultat     :", res_nosql)

    sql_con.close()
    mongo_client.close()
    neo_driver.close()


if __name__ == "__main__":
    main()
