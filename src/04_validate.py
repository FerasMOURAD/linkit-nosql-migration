#!/usr/bin/env python3
"""
Validation & attestation de la migration.

Vérifie automatiquement 3 axes entre SQLite et MongoDB + Neo4j :
1. COMPLÉTUDE : tous les enregistrements sont présents.
2. COHÉRENCE  : les agrégats (somme des likes/commentaires, top tags, top abonnés,
                anomalies Q9) donnent exactement les mêmes valeurs des deux côtés.
3. INTÉGRITÉ  : aucune référence orpheline dans MongoDB ni dans Neo4j.
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import time
from datetime import datetime
from pathlib import Path

from neo4j import GraphDatabase
from pymongo import MongoClient


def load_env(env_path: Path) -> None:
    """Charge les variables du fichier .env s'il existe."""
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        os.environ.setdefault(key.strip(), val.strip())


def run_validation(
    sqlite_path: Path,
    mongo_uri: str,
    mongo_db: str,
    neo4j_uri: str,
    neo4j_user: str,
    neo4j_password: str,
    neo4j_db: str,
) -> dict:
    t0 = time.perf_counter()

    sql_con = sqlite3.connect(str(sqlite_path))
    sql_con.execute("PRAGMA query_only = ON")
    cur = sql_con.cursor()

    mongo_client = MongoClient(mongo_uri)
    mdb = mongo_client[mongo_db]

    neo_driver = GraphDatabase.driver(neo4j_uri, auth=(neo4j_user, neo4j_password))

    checks: list[dict] = []

    def add_check(category: str, name: str, expected, actual) -> None:
        passed = expected == actual
        checks.append(
            {
                "category": category,
                "name": name,
                "expected": expected,
                "actual": actual,
                "passed": passed,
            }
        )

    with neo_driver.session(database=neo4j_db) as nsession:
        # --- 1. COMPLÉTUDE ---
        sql_users = cur.execute("SELECT COUNT(*) FROM users").fetchone()[0]
        sql_posts = cur.execute("SELECT COUNT(*) FROM posts").fetchone()[0]
        sql_comments = cur.execute("SELECT COUNT(*) FROM comments").fetchone()[0]
        sql_likes = cur.execute("SELECT COUNT(*) FROM likes").fetchone()[0]
        sql_follows = cur.execute("SELECT COUNT(*) FROM follows").fetchone()[0]
        sql_messages = cur.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
        sql_post_tags = cur.execute("SELECT COUNT(*) FROM post_tags").fetchone()[0]

        add_check("completude", "users: SQLite vs MongoDB", sql_users, mdb["users"].count_documents({}))
        add_check(
            "completude",
            "users: SQLite vs Neo4j (:User)",
            sql_users,
            nsession.run("MATCH (u:User) RETURN count(u) AS c").single()["c"],
        )

        add_check("completude", "posts: SQLite vs MongoDB", sql_posts, mdb["posts"].count_documents({}))
        add_check(
            "completude",
            "posts: SQLite vs Neo4j (:Post)",
            sql_posts,
            nsession.run("MATCH (p:Post) RETURN count(p) AS c").single()["c"],
        )
        add_check(
            "completude",
            "posts: SQLite vs Neo4j [:WROTE]",
            sql_posts,
            nsession.run("MATCH ()-[r:WROTE]->() RETURN count(r) AS c").single()["c"],
        )

        add_check("completude", "comments: SQLite vs MongoDB", sql_comments, mdb["comments"].count_documents({}))
        add_check("completude", "likes: SQLite vs MongoDB", sql_likes, mdb["likes"].count_documents({}))
        add_check(
            "completude",
            "likes: SQLite vs Neo4j [:LIKED]",
            sql_likes,
            nsession.run("MATCH ()-[r:LIKED]->() RETURN count(r) AS c").single()["c"],
        )
        add_check(
            "completude",
            "follows: SQLite vs Neo4j [:FOLLOWS]",
            sql_follows,
            nsession.run("MATCH ()-[r:FOLLOWS]->() RETURN count(r) AS c").single()["c"],
        )
        add_check("completude", "messages: SQLite vs MongoDB", sql_messages, mdb["messages"].count_documents({}))

        mongo_tags_total = list(
            mdb["posts"].aggregate([{"$unwind": "$tags"}, {"$count": "total"}])
        )[0]["total"]
        add_check("completude", "post_tags: SQLite vs MongoDB ($unwind tags)", sql_post_tags, mongo_tags_total)

        # --- 2. COHÉRENCE ---
        mongo_sum_likes = list(
            mdb["posts"].aggregate([{"$group": {"_id": None, "s": {"$sum": "$likes_count"}}}])
        )[0]["s"]
        neo_sum_likes = nsession.run("MATCH (p:Post) RETURN sum(p.likes_count) AS s").single()["s"]
        add_check("coherence", "somme likes_count: SQLite vs MongoDB", sql_likes, mongo_sum_likes)
        add_check("coherence", "somme likes_count: SQLite vs Neo4j", sql_likes, neo_sum_likes)

        mongo_sum_comments = list(
            mdb["posts"].aggregate([{"$group": {"_id": None, "s": {"$sum": "$comments_count"}}}])
        )[0]["s"]
        add_check("coherence", "somme comments_count: SQLite vs MongoDB", sql_comments, mongo_sum_comments)

        sql_missing_titles = cur.execute(
            "SELECT COUNT(*) FROM posts WHERE title IS NULL OR TRIM(title) = ''"
        ).fetchone()[0]
        add_check(
            "coherence",
            "anomalie Q9 posts sans titre: SQLite vs MongoDB",
            sql_missing_titles,
            mdb["posts"].count_documents({"anomalies.missing_title": True}),
        )

        sql_empty_comments = cur.execute(
            "SELECT COUNT(*) FROM comments WHERE content IS NULL OR TRIM(content) = ''"
        ).fetchone()[0]
        add_check(
            "coherence",
            "anomalie Q9 comments vides/NULL: SQLite vs MongoDB",
            sql_empty_comments,
            mdb["comments"].count_documents({"is_empty": True}),
        )

        top5_tags_sql = [
            (r[0], r[1])
            for r in cur.execute(
                """
                SELECT t.name, COUNT(*) AS nb
                FROM post_tags pt JOIN tags t ON pt.tag_id = t.id
                GROUP BY t.id, t.name ORDER BY nb DESC, t.name ASC LIMIT 5
                """
            ).fetchall()
        ]
        top5_tags_mongo = [
            (r["_id"], r["nb"])
            for r in mdb["posts"].aggregate(
                [
                    {"$unwind": "$tags"},
                    {"$group": {"_id": "$tags", "nb": {"$sum": 1}}},
                    {"$sort": {"nb": -1, "_id": 1}},
                    {"$limit": 5},
                ]
            )
        ]
        add_check("coherence", "top 5 tags: SQLite vs MongoDB", top5_tags_sql, top5_tags_mongo)

        top5_followers_sql = [
            (r[0], r[1])
            for r in cur.execute(
                """
                SELECT followee_id, COUNT(*) AS nb
                FROM follows GROUP BY followee_id ORDER BY nb DESC, followee_id ASC LIMIT 5
                """
            ).fetchall()
        ]
        top5_followers_neo = [
            (r["id"], r["nb"])
            for r in nsession.run(
                """
                MATCH (f:User)-[:FOLLOWS]->(u:User)
                RETURN u.id AS id, count(f) AS nb
                ORDER BY nb DESC, id ASC LIMIT 5
                """
            )
        ]
        add_check("coherence", "top 5 abonnés: SQLite vs Neo4j", top5_followers_sql, top5_followers_neo)

        # --- 3. INTÉGRITÉ ---
        orphan_posts_mongo = mdb["posts"].count_documents({"author.id": {"$exists": False}})
        add_check("integrite", "MongoDB posts sans auteur", 0, orphan_posts_mongo)

        orphan_posts_neo = nsession.run(
            "MATCH (p:Post) WHERE NOT (:User)-[:WROTE]->(p) RETURN count(p) AS c"
        ).single()["c"]
        add_check("integrite", "Neo4j :Post sans [:WROTE]", 0, orphan_posts_neo)

        orphan_comments_mongo = list(
            mdb["comments"].aggregate(
                [
                    {"$lookup": {"from": "posts", "localField": "post_id", "foreignField": "_id", "as": "p"}},
                    {"$match": {"p": {"$size": 0}}},
                    {"$count": "c"},
                ]
            )
        )
        add_check(
            "integrite",
            "MongoDB comments avec post_id orphelin",
            0,
            orphan_comments_mongo[0]["c"] if orphan_comments_mongo else 0,
        )

    sql_con.close()
    mongo_client.close()
    neo_driver.close()

    passed_count = sum(1 for c in checks if c["passed"])
    return {
        "validated_at": datetime.now().isoformat(timespec="seconds"),
        "source_db": str(sqlite_path),
        "mongo_db": mongo_db,
        "neo4j_db": neo4j_db,
        "total_checks": len(checks),
        "passed_checks": passed_count,
        "failed_checks": len(checks) - passed_count,
        "all_passed": passed_count == len(checks),
        "duration_sec": round(time.perf_counter() - t0, 3),
        "checks": checks,
    }


def main() -> None:
    root = Path(__file__).resolve().parent.parent
    load_env(root / ".env")

    parser = argparse.ArgumentParser(description="Validation croisée SQLite / MongoDB / Neo4j")
    parser.add_argument("--db", type=Path, default=root / "Data" / "linkit_source_mini.db")
    parser.add_argument("--mongo-uri", default="mongodb://localhost:27017/")
    parser.add_argument("--mongo-db", default="linkit_mini")
    parser.add_argument("--neo4j-uri", default=os.getenv("NEO4J_URI", "bolt://localhost:7687"))
    parser.add_argument("--neo4j-user", default=os.getenv("NEO4J_USER", "neo4j"))
    parser.add_argument("--neo4j-password", default=os.getenv("NEO4J_PASSWORD", ""))
    parser.add_argument("--neo4j-db", default="linkitmini")
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args()

    report = run_validation(
        args.db,
        args.mongo_uri,
        args.mongo_db,
        args.neo4j_uri,
        args.neo4j_user,
        args.neo4j_password,
        args.neo4j_db,
    )

    out_path = args.out or (root / "logs" / f"validation_{args.mongo_db}.json")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")

    print("=" * 72)
    print(f"VALIDATION ({args.mongo_db} / {args.neo4j_db}) : {report['passed_checks']}/{report['total_checks']} contrôles OK ({report['duration_sec']}s)")
    print("=" * 72)
    for c in report["checks"]:
        mark = "OK  " if c["passed"] else "FAIL"
        print(f"  [{mark}] [{c['category']:10s}] {c['name']}")
        if not c["passed"]:
            print(f"         attendu={c['expected']} | obtenu={c['actual']}")
    print(f"\nRapport sauvegardé : {out_path}")

    if not report["all_passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
