#!/usr/bin/env python3
"""
Requêtes Q10 (Hybride) + 4 Variations libres : SQLite vs NoSQL.

Contenu :
- Q10 : Posts populaires (likes >= seuil) écrits par les amis d'amis de u.
- V1  : Variation Q1 — Suggestions distance 2 filtrées sur la même ville que u.
- V2  : Variation Q2 — Influence pondérée (3*abonnés + 2*commentaires_reçus + 1*likes_reçus).
- V3  : Variation Q3 — Plus court chemin combinant FOLLOWS, LIKED et WROTE (profondeur <= 4).
- V4  : Variation Q7 — Likes sur les 30 derniers jours du jeu de données (fenêtre glissante).
"""

from __future__ import annotations

import argparse
import os
import sqlite3
import time
from datetime import datetime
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
# Q10 : Posts populaires (likes >= seuil) écrits par des comptes proches de u
#       (distance 2, hors u et comptes déjà suivis), triés par score, top 10.
# =====================================================================
def q10_sql(cur: sqlite3.Cursor, user_id: int, min_likes: int = 3, limit: int = 10) -> list[tuple]:
    sql = """
    WITH fof AS (
        SELECT DISTINCT f2.followee_id AS uid
        FROM follows f1
        JOIN follows f2 ON f1.followee_id = f2.follower_id
        WHERE f1.follower_id = ?
          AND f2.followee_id != ?
          AND NOT EXISTS (
              SELECT 1 FROM follows f3
              WHERE f3.follower_id = ? AND f3.followee_id = f2.followee_id
          )
    )
    SELECT p.id, p.title, u.id, u.pseudo, COUNT(l.user_id) AS score
    FROM posts p
    JOIN fof ON p.author_id = fof.uid
    JOIN users u ON u.id = p.author_id
    JOIN likes l ON l.post_id = p.id
    GROUP BY p.id, p.title, u.id, u.pseudo
    HAVING COUNT(l.user_id) >= ?
    ORDER BY score DESC, p.id ASC
    LIMIT ?
    """
    return [tuple(r) for r in cur.execute(sql, (user_id, user_id, user_id, min_likes, limit)).fetchall()]


def q10_nosql(nsession, mdb, user_id: int, min_likes: int = 3, limit: int = 10) -> list[tuple]:
    # 1. Neo4j : trouver les amis d'amis (distance 2)
    fof_ids = [
        r["id"]
        for r in nsession.run(
            """
            MATCH (u:User {id: $uid})-[:FOLLOWS]->(:User)-[:FOLLOWS]->(sugg:User)
            WHERE sugg.id <> $uid AND NOT (u)-[:FOLLOWS]->(sugg)
            RETURN DISTINCT sugg.id AS id
            """,
            uid=user_id,
        )
    ]
    if not fof_ids:
        return []
    # 2. MongoDB : filtrer par likes_count >= min_likes (déjà dénormalisé !)
    cursor = (
        mdb["posts"]
        .find(
            {"author.id": {"$in": fof_ids}, "likes_count": {"$gte": min_likes}},
            {"title": 1, "author.id": 1, "author.pseudo": 1, "likes_count": 1},
        )
        .sort([("likes_count", DESCENDING), ("_id", 1)])
        .limit(limit)
    )
    return [
        (d["_id"], d.get("title"), d["author"]["id"], d["author"]["pseudo"], d["likes_count"])
        for d in cursor
    ]


# =====================================================================
# V1 (Variation Q1) : Suggestions distance 2 dans la MÊME VILLE que u
#                     (en excluant city IS NULL pour ne pas relier des inconnus)
# =====================================================================
def v1_sql(cur: sqlite3.Cursor, user_id: int, limit: int = 10) -> list[tuple]:
    sql = """
    SELECT u2.id, u2.pseudo, u2.city, COUNT(DISTINCT f1.followee_id) AS common_links
    FROM users u1
    JOIN follows f1 ON f1.follower_id = u1.id
    JOIN follows f2 ON f1.followee_id = f2.follower_id
    JOIN users u2 ON u2.id = f2.followee_id
    WHERE u1.id = ?
      AND u1.city IS NOT NULL
      AND u2.city = u1.city
      AND f2.followee_id != ?
      AND NOT EXISTS (
          SELECT 1 FROM follows f3
          WHERE f3.follower_id = ? AND f3.followee_id = f2.followee_id
      )
    GROUP BY u2.id, u2.pseudo, u2.city
    ORDER BY common_links DESC, u2.id ASC
    LIMIT ?
    """
    return [tuple(r) for r in cur.execute(sql, (user_id, user_id, user_id, limit)).fetchall()]


def v1_neo4j(session, user_id: int, limit: int = 10) -> list[tuple]:
    cypher = """
    MATCH (u:User {id: $uid})-[:FOLLOWS]->(ami:User)-[:FOLLOWS]->(sugg:User)
    WHERE u.city IS NOT NULL
      AND sugg.city = u.city
      AND sugg.id <> $uid
      AND NOT (u)-[:FOLLOWS]->(sugg)
    RETURN sugg.id AS id, sugg.pseudo AS pseudo, sugg.city AS city, count(DISTINCT ami) AS common_links
    ORDER BY common_links DESC, id ASC
    LIMIT $limit
    """
    return [
        (r["id"], r["pseudo"], r["city"], r["common_links"])
        for r in session.run(cypher, uid=user_id, limit=limit)
    ]


# =====================================================================
# V2 (Variation Q2) : Influence pondérée
#     score = 3 * nb_abonnés + 2 * nb_commentaires_valides_reçus + 1 * nb_likes_reçus
#     (Hybride Neo4j + MongoDB ou SQLite multi-tables)
# =====================================================================
def v2_sql(cur: sqlite3.Cursor, limit: int = 10) -> list[tuple]:
    sql = """
    WITH fol AS (
        SELECT followee_id AS uid, COUNT(*) AS nb_f FROM follows GROUP BY followee_id
    ),
    lks AS (
        SELECT p.author_id AS uid, COUNT(*) AS nb_l
        FROM posts p JOIN likes l ON l.post_id = p.id GROUP BY p.author_id
    ),
    coms AS (
        SELECT p.author_id AS uid, COUNT(*) AS nb_c
        FROM posts p JOIN comments c ON c.post_id = p.id
        WHERE c.content IS NOT NULL AND TRIM(c.content) != ''
        GROUP BY p.author_id
    )
    SELECT u.id, u.pseudo,
           (3 * COALESCE(f.nb_f, 0) + 2 * COALESCE(c.nb_c, 0) + COALESCE(l.nb_l, 0)) AS weighted_score
    FROM users u
    LEFT JOIN fol f ON f.uid = u.id
    LEFT JOIN coms c ON c.uid = u.id
    LEFT JOIN lks l ON l.uid = u.id
    ORDER BY weighted_score DESC, u.id ASC
    LIMIT ?
    """
    return [tuple(r) for r in cur.execute(sql, (limit,)).fetchall()]


def v2_nosql(nsession, mdb, limit: int = 10) -> list[tuple]:
    # 1. Neo4j : nb abonnés par user
    followers_map = {
        r["id"]: r["nb"]
        for r in nsession.run(
            "MATCH (u:User) OPTIONAL MATCH (f:User)-[:FOLLOWS]->(u) RETURN u.id AS id, count(f) AS nb"
        )
    }
    # 2. MongoDB : likes_count par auteur + commentaires non-vides reçus par auteur
    likes_map = {
        d["_id"]: d["nb_l"]
        for d in mdb["posts"].aggregate(
            [{"$group": {"_id": "$author.id", "nb_l": {"$sum": "$likes_count"}}}]
        )
    }
    coms_map = {
        d["_id"]: d["nb_c"]
        for d in mdb["comments"].aggregate(
            [
                {"$match": {"is_empty": False}},
                {"$lookup": {"from": "posts", "localField": "post_id", "foreignField": "_id", "as": "p"}},
                {"$group": {"_id": {"$first": "$p.author.id"}, "nb_c": {"$sum": 1}}},
            ]
        )
    }
    scored = []
    for u in mdb["users"].find({}, {"pseudo": 1}):
        uid = u["_id"]
        score = 3 * followers_map.get(uid, 0) + 2 * coms_map.get(uid, 0) + likes_map.get(uid, 0)
        scored.append((uid, u["pseudo"], score))
    scored.sort(key=lambda x: (-x[2], x[0]))
    return scored[:limit]


# =====================================================================
# V3 (Variation Q3) : Chemin combinant FOLLOWS et LIKED/WROTE (profondeur <= 4)
#     On cherche s'il existe un chemin non-orienté entre User A et User B
#     via FOLLOWS ou LIKED/WROTE.
# =====================================================================
def v3_sql(cur: sqlite3.Cursor, src: int, dst: int, max_depth: int = 4) -> int | None:
    sql = """
    WITH RECURSIVE
    edges(u, v) AS (
        SELECT follower_id, followee_id FROM follows
        UNION
        SELECT followee_id, follower_id FROM follows
        UNION
        SELECT l.user_id, p.author_id FROM likes l JOIN posts p ON l.post_id = p.id
        UNION
        SELECT p.author_id, l.user_id FROM likes l JOIN posts p ON l.post_id = p.id
    ),
    bfs(node, depth) AS (
        SELECT ?, 0
        UNION
        SELECT e.v, bfs.depth + 1
        FROM bfs JOIN edges e ON e.u = bfs.node
        WHERE bfs.depth < ?
    )
    SELECT MIN(depth) FROM bfs WHERE node = ? AND depth > 0
    """
    return cur.execute(sql, (src, max_depth, dst)).fetchone()[0]


def v3_neo4j(session, src: int, dst: int, max_depth: int = 4) -> int | None:
    # Dans Neo4j, (:User)-[:LIKED]->(:Post)<-[:WROTE]-(:User) fait 2 sauts d'arêtes
    # pour 1 saut "auteur <-> liker", donc on compare l'existence d'un chemin mixte.
    cypher = f"""
    MATCH p = shortestPath((a:User {{id: $src}})-[:FOLLOWS|LIKED|WROTE*1..{int(max_depth * 2)}]-(b:User {{id: $dst}}))
    RETURN length(p) AS raw_len
    """
    rec = session.run(cypher, src=src, dst=dst).single()
    return rec["raw_len"] if rec else None


# =====================================================================
# V4 (Variation Q7) : Likes sur les 30 derniers jours du dataset
#                     (du 2026-09-21 au 2026-10-21) regroupés par jour
# =====================================================================
def v4_sql(cur: sqlite3.Cursor, since_iso: str = "2026-09-21") -> list[tuple]:
    sql = """
    SELECT substr(created_at, 1, 10) AS day, COUNT(*) AS nb
    FROM likes
    WHERE created_at >= ?
    GROUP BY day
    ORDER BY day ASC
    """
    return [tuple(r) for r in cur.execute(sql, (since_iso,)).fetchall()]


def v4_mongo(mdb, since_iso: str = "2026-09-21") -> list[tuple]:
    since_dt = datetime.strptime(since_iso, "%Y-%m-%d")
    pipeline = [
        {"$match": {"created_at": {"$gte": since_dt}}},
        {
            "$group": {
                "_id": {"$dateToString": {"format": "%Y-%m-%d", "date": "$created_at"}},
                "nb": {"$sum": 1},
            }
        },
        {"$sort": {"_id": 1}},
    ]
    return [(d["_id"], d["nb"]) for d in mdb["likes"].aggregate(pipeline)]


def main() -> None:
    root = Path(__file__).resolve().parent.parent
    load_env(root / ".env")

    parser = argparse.ArgumentParser(description="Test Q10 + Variations (SQLite vs NoSQL)")
    parser.add_argument("--db", type=Path, default=root / "Data" / "linkit_source_mini.db")
    parser.add_argument("--mongo-db", default="linkit_mini")
    parser.add_argument("--neo4j-db", default="linkitmini")
    parser.add_argument("--user-id", type=int, default=1)
    parser.add_argument("--target-id", type=int, default=50)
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
            ("Q10 - Posts populaires amis d'amis (min_likes=3)", lambda: q10_sql(cur, args.user_id), lambda: q10_nosql(nsession, mdb, args.user_id), True),
            ("V1  - Suggestions distance 2 même ville", lambda: v1_sql(cur, args.user_id), lambda: v1_neo4j(nsession, args.user_id), True),
            ("V2  - Influence pondérée (3F + 2C + 1L)", lambda: v2_sql(cur), lambda: v2_nosql(nsession, mdb), True),
            ("V3  - Chemin mixte FOLLOWS+LIKED+WROTE (1->50)", lambda: v3_sql(cur, args.user_id, args.target_id), lambda: v3_neo4j(nsession, args.user_id, args.target_id), False),
            ("V4  - Likes 30 derniers jours par semaine", lambda: v4_sql(cur), lambda: v4_mongo(mdb), True),
        ]

        for label, fn_sql, fn_nosql, strict_eq in tests:
            t0 = time.perf_counter()
            res_sql = fn_sql()
            ms_sql = (time.perf_counter() - t0) * 1000

            t0 = time.perf_counter()
            res_nosql = fn_nosql()
            ms_nosql = (time.perf_counter() - t0) * 1000

            print(f"\n=== {label} ===")
            if strict_eq:
                print(f"  Identique SQL == NoSQL : {'OUI' if res_sql == res_nosql else 'NON !'}")
            else:
                print(f"  Chemin trouvé -> SQL: {res_sql} saut(s) | Neo4j (arêtes): {res_nosql}")
            print(f"  Temps (1 run) -> SQLite: {ms_sql:.2f} ms | NoSQL: {ms_nosql:.2f} ms")
            if isinstance(res_nosql, list):
                print("  Aperçu top 3 :", res_nosql[:3])

    sql_con.close()
    mongo_client.close()
    neo_driver.close()


if __name__ == "__main__":
    main()
