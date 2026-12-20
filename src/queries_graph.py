#!/usr/bin/env python3
"""
Requêtes Graphe Q1 à Q4 : SQLite vs Neo4j.

Chaque requête est écrite deux fois (SQL et Cypher), exécutée sur la mini base,
et on vérifie automatiquement que SQLite et Neo4j renvoient exactement les mêmes résultats.
"""

from __future__ import annotations

import argparse
import os
import sqlite3
import time
from pathlib import Path

from neo4j import GraphDatabase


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
# Q1 : Suggestions de contacts à distance 2 (amis d'amis),
#      en excluant u et les comptes déjà suivis par u.
# =====================================================================
def q1_sql(cur: sqlite3.Cursor, user_id: int, limit: int = 10) -> list[tuple]:
    sql = """
    SELECT u2.id, u2.pseudo, COUNT(DISTINCT f1.followee_id) AS common_links
    FROM follows f1
    JOIN follows f2 ON f1.followee_id = f2.follower_id
    JOIN users u2 ON u2.id = f2.followee_id
    WHERE f1.follower_id = ?
      AND f2.followee_id != ?
      AND NOT EXISTS (
          SELECT 1 FROM follows f3
          WHERE f3.follower_id = ? AND f3.followee_id = f2.followee_id
      )
    GROUP BY u2.id, u2.pseudo
    ORDER BY common_links DESC, u2.id ASC
    LIMIT ?
    """
    return [tuple(r) for r in cur.execute(sql, (user_id, user_id, user_id, limit)).fetchall()]


def q1_neo4j(session, user_id: int, limit: int = 10) -> list[tuple]:
    cypher = """
    MATCH (u:User {id: $uid})-[:FOLLOWS]->(ami:User)-[:FOLLOWS]->(sugg:User)
    WHERE sugg.id <> $uid AND NOT (u)-[:FOLLOWS]->(sugg)
    RETURN sugg.id AS id, sugg.pseudo AS pseudo, count(DISTINCT ami) AS common_links
    ORDER BY common_links DESC, id ASC
    LIMIT $limit
    """
    return [(r["id"], r["pseudo"], r["common_links"]) for r in session.run(cypher, uid=user_id, limit=limit)]


# =====================================================================
# Q2 : Classement par influence.
#      Mesure retenue : score = 2 * nb_abonnés + nb_likes_reçus
#      (combine portée structurelle du réseau et engagement sur les posts)
# =====================================================================
def q2_sql(cur: sqlite3.Cursor, limit: int = 10) -> list[tuple]:
    sql = """
    WITH followers_cnt AS (
        SELECT followee_id AS uid, COUNT(*) AS nb_followers
        FROM follows GROUP BY followee_id
    ),
    likes_cnt AS (
        SELECT p.author_id AS uid, COUNT(*) AS nb_likes
        FROM posts p JOIN likes l ON l.post_id = p.id
        GROUP BY p.author_id
    )
    SELECT u.id, u.pseudo,
           COALESCE(f.nb_followers, 0) AS followers,
           COALESCE(l.nb_likes, 0) AS likes_received,
           (2 * COALESCE(f.nb_followers, 0) + COALESCE(l.nb_likes, 0)) AS score
    FROM users u
    LEFT JOIN followers_cnt f ON f.uid = u.id
    LEFT JOIN likes_cnt l ON l.uid = u.id
    ORDER BY score DESC, u.id ASC
    LIMIT ?
    """
    return [tuple(r) for r in cur.execute(sql, (limit,)).fetchall()]


def q2_neo4j(session, limit: int = 10) -> list[tuple]:
    cypher = """
    MATCH (u:User)
    OPTIONAL MATCH (f:User)-[:FOLLOWS]->(u)
    WITH u, count(DISTINCT f) AS followers
    OPTIONAL MATCH (u)-[:WROTE]->(p:Post)
    WITH u, followers, coalesce(sum(p.likes_count), 0) AS likes_received
    RETURN u.id AS id, u.pseudo AS pseudo, followers, likes_received,
           (2 * followers + likes_received) AS score
    ORDER BY score DESC, id ASC
    LIMIT $limit
    """
    return [
        (r["id"], r["pseudo"], r["followers"], r["likes_received"], r["score"])
        for r in session.run(cypher, limit=limit)
    ]


# =====================================================================
# Q3 : Existe-t-il un chemin de follows de A vers B (profondeur bornée <= 5) ?
#      Si oui, donner la plus courte longueur trouvée.
# =====================================================================
def q3_sql(cur: sqlite3.Cursor, src: int, dst: int, max_depth: int = 5) -> int | None:
    sql = """
    WITH RECURSIVE bfs(node, depth) AS (
        SELECT ?, 0
        UNION
        SELECT f.followee_id, bfs.depth + 1
        FROM bfs
        JOIN follows f ON f.follower_id = bfs.node
        WHERE bfs.depth < ?
    )
    SELECT MIN(depth) FROM bfs WHERE node = ? AND depth > 0
    """
    return cur.execute(sql, (src, max_depth, dst)).fetchone()[0]


def q3_neo4j(session, src: int, dst: int, max_depth: int = 5) -> int | None:
    # Profondeur bornée injectée en entier validé (Cypher exige un littéral pour *1..N)
    depth = int(max_depth)
    cypher = f"""
    MATCH p = shortestPath((a:User {{id: $src}})-[:FOLLOWS*1..{depth}]->(b:User {{id: $dst}}))
    RETURN length(p) AS len
    """
    rec = session.run(cypher, src=src, dst=dst).single()
    return rec["len"] if rec else None


# =====================================================================
# Q4 : Classement des comptes par nombre d'abonnés.
# =====================================================================
def q4_sql(cur: sqlite3.Cursor, limit: int = 10) -> list[tuple]:
    sql = """
    SELECT u.id, u.pseudo, COUNT(f.follower_id) AS nb_followers
    FROM users u
    LEFT JOIN follows f ON f.followee_id = u.id
    GROUP BY u.id, u.pseudo
    ORDER BY nb_followers DESC, u.id ASC
    LIMIT ?
    """
    return [tuple(r) for r in cur.execute(sql, (limit,)).fetchall()]


def q4_neo4j(session, limit: int = 10) -> list[tuple]:
    cypher = """
    MATCH (u:User)
    OPTIONAL MATCH (f:User)-[:FOLLOWS]->(u)
    RETURN u.id AS id, u.pseudo AS pseudo, count(f) AS nb_followers
    ORDER BY nb_followers DESC, id ASC
    LIMIT $limit
    """
    return [(r["id"], r["pseudo"], r["nb_followers"]) for r in session.run(cypher, limit=limit)]


def main() -> None:
    root = Path(__file__).resolve().parent.parent
    load_env(root / ".env")

    parser = argparse.ArgumentParser(description="Test Q1-Q4 (SQLite vs Neo4j)")
    parser.add_argument("--db", type=Path, default=root / "Data" / "linkit_source_mini.db")
    parser.add_argument("--neo4j-db", default="linkitmini")
    parser.add_argument("--user-id", type=int, default=1)
    parser.add_argument("--target-id", type=int, default=50)
    args = parser.parse_args()

    sql_con = sqlite3.connect(str(args.db))
    sql_con.execute("PRAGMA query_only = ON")
    cur = sql_con.cursor()

    driver = GraphDatabase.driver(
        os.getenv("NEO4J_URI", "bolt://localhost:7687"),
        auth=(os.getenv("NEO4J_USER", "neo4j"), os.getenv("NEO4J_PASSWORD", "")),
    )

    with driver.session(database=args.neo4j_db) as nsession:
        tests = [
            ("Q1 - Suggestions distance 2 (u=1)", lambda: q1_sql(cur, args.user_id), lambda: q1_neo4j(nsession, args.user_id)),
            ("Q2 - Classement influence", lambda: q2_sql(cur), lambda: q2_neo4j(nsession)),
            ("Q3 - Plus court chemin (1 -> 50)", lambda: q3_sql(cur, args.user_id, args.target_id), lambda: q3_neo4j(nsession, args.user_id, args.target_id)),
            ("Q4 - Top abonnés", lambda: q4_sql(cur), lambda: q4_neo4j(nsession)),
        ]

        for label, fn_sql, fn_neo in tests:
            t0 = time.perf_counter()
            res_sql = fn_sql()
            ms_sql = (time.perf_counter() - t0) * 1000

            t0 = time.perf_counter()
            res_neo = fn_neo()
            ms_neo = (time.perf_counter() - t0) * 1000

            same = res_sql == res_neo
            print(f"\n=== {label} ===")
            print(f"  Identique SQL == Neo4j : {'OUI' if same else 'NON !'}")
            print(f"  Temps (1 run) -> SQLite: {ms_sql:.2f} ms | Neo4j: {ms_neo:.2f} ms")
            if isinstance(res_neo, list):
                print("  Aperçu top 3 :", res_neo[:3])
            else:
                print("  Résultat     :", res_neo)

    sql_con.close()
    driver.close()


if __name__ == "__main__":
    main()
