#!/usr/bin/env python3
"""
Migration ETL : SQLite -> Neo4j.

Ce script suit exactement la même logique que 02_migrate_mongo.py :
1. EXTRACT   : lit users, posts, follows et likes depuis SQLite.
2. TRANSFORM : convertit les dates texte en objets datetime, compte les likes par post.
3. LOAD      : réinitialise la base Neo4j cible, pose les contraintes/index, puis
               insère nœuds et relations par paquets (UNWIND) pour aller vite.
4. TRACE     : enregistre un rapport JSON dans logs/ avec les compteurs et durées.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import time
from datetime import datetime
from pathlib import Path

from neo4j import GraphDatabase


def load_env(env_path: Path) -> None:
    """Charge les variables du fichier .env"""
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        os.environ.setdefault(key.strip(), val.strip())


def parse_dt(value: str | None) -> datetime | None:
    """Convertit une date texte SQLite en datetime Python (accepté nativement par Neo4j)."""
    if value is None or not str(value).strip():
        return None
    text = str(value).strip()
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    raise ValueError(f"Format de date non reconnu : {value!r}")


def run_in_batches(session, query: str, rows: list[dict], batch_size: int = 5000) -> None:
    """Envoie une liste de dictionnaires à Neo4j par paquets avec UNWIND."""
    for i in range(0, len(rows), batch_size):
        batch = rows[i : i + batch_size]
        session.run(query, rows=batch).consume()


def ensure_database(driver, db_name: str) -> str:
    """
    Crée la base cible (Neo4j Enterprise / multi-bases) si elle n'existe pas.
    Si l'instance ne supporte pas le multi-bases (Community), bascule sur 'neo4j'.
    """
    if not re.fullmatch(r"[a-zA-Z0-9_]+", db_name):
        raise ValueError(f"Nom de base Neo4j invalide : {db_name!r}")
    if db_name == "neo4j":
        return "neo4j"
    try:
        with driver.session(database="system") as sys_session:
            sys_session.run(f"CREATE DATABASE `{db_name}` IF NOT EXISTS WAIT").consume()
        return db_name
    except Exception as exc:
        print(f"[Info] Multi-bases indisponible ({exc}), utilisation de la base par défaut 'neo4j'.")
        return "neo4j"


def migrate_to_neo4j(
    sqlite_path: Path,
    neo4j_uri: str,
    neo4j_user: str,
    neo4j_password: str,
    db_name: str,
    batch_size: int = 5000,
) -> dict:
    t_start = time.perf_counter()
    run_id = datetime.now().strftime("%Y%m%d_%H%M%S")

    # 1. Connexion SQLite (lecture seule) et Neo4j
    sql_con = sqlite3.connect(str(sqlite_path))
    sql_con.execute("PRAGMA query_only = ON")
    sql_con.row_factory = sqlite3.Row
    cur = sql_con.cursor()

    driver = GraphDatabase.driver(neo4j_uri, auth=(neo4j_user, neo4j_password))
    driver.verify_connectivity()
    target_db = ensure_database(driver, db_name)

    stats: dict = {
        "run_id": run_id,
        "source_db": str(sqlite_path),
        "target_neo4j_db": target_db,
        "started_at": datetime.now().isoformat(timespec="seconds"),
        "entities": {},
    }

    with driver.session(database=target_db) as session:
        # 2. Nettoyage complet pour garantir l'idempotence (relançable à volonté)
        t0 = time.perf_counter()
        session.run(
            "MATCH (n) CALL (n) { DETACH DELETE n } IN TRANSACTIONS OF 10000 ROWS"
        ).consume()
        stats["cleanup_duration_sec"] = round(time.perf_counter() - t0, 3)

        # 3. Contraintes d'unicité et index (accélère les MATCH lors du chargement et des requêtes)
        session.run("CREATE CONSTRAINT user_id_unique IF NOT EXISTS FOR (u:User) REQUIRE u.id IS UNIQUE").consume()
        session.run("CREATE CONSTRAINT post_id_unique IF NOT EXISTS FOR (p:Post) REQUIRE p.id IS UNIQUE").consume()
        session.run("CREATE INDEX user_city_idx IF NOT EXISTS FOR (u:User) ON (u.city)").consume()

        # --- A. NŒUDS :User ---
        t0 = time.perf_counter()
        users = [
            {
                "id": r["id"],
                "pseudo": r["pseudo"],
                "city": r["city"],
                "created_at": parse_dt(r["created_at"]),
            }
            for r in cur.execute("SELECT id, pseudo, city, created_at FROM users")
        ]
        run_in_batches(
            session,
            """
            UNWIND $rows AS row
            CREATE (:User {
                id: row.id,
                pseudo: row.pseudo,
                city: row.city,
                created_at: row.created_at
            })
            """,
            users,
            batch_size,
        )
        created_users = session.run("MATCH (u:User) RETURN count(u) AS c").single()["c"]
        stats["entities"]["User_nodes"] = {
            "read": len(users),
            "created": created_users,
            "duration_sec": round(time.perf_counter() - t0, 3),
        }

        # --- B. NŒUDS :Post + RELATIONS (:User)-[:WROTE]->(:Post) ---
        t0 = time.perf_counter()
        likes_count_by_post = dict(
            cur.execute("SELECT post_id, COUNT(*) FROM likes GROUP BY post_id").fetchall()
        )
        posts = [
            {
                "id": r["id"],
                "author_id": r["author_id"],
                "likes_count": likes_count_by_post.get(r["id"], 0),
                "created_at": parse_dt(r["created_at"]),
            }
            for r in cur.execute("SELECT id, author_id, created_at FROM posts")
        ]
        run_in_batches(
            session,
            """
            UNWIND $rows AS row
            MATCH (u:User {id: row.author_id})
            CREATE (p:Post {
                id: row.id,
                likes_count: row.likes_count,
                created_at: row.created_at
            })
            CREATE (u)-[:WROTE]->(p)
            """,
            posts,
            batch_size,
        )
        created_posts = session.run("MATCH (p:Post) RETURN count(p) AS c").single()["c"]
        created_wrote = session.run("MATCH ()-[r:WROTE]->() RETURN count(r) AS c").single()["c"]
        stats["entities"]["Post_nodes_and_WROTE"] = {
            "read": len(posts),
            "created_posts": created_posts,
            "created_wrote": created_wrote,
            "duration_sec": round(time.perf_counter() - t0, 3),
        }

        # --- C. RELATIONS (:User)-[:FOLLOWS]->(:User) ---
        t0 = time.perf_counter()
        follows = [
            {
                "follower_id": r["follower_id"],
                "followee_id": r["followee_id"],
                "created_at": parse_dt(r["created_at"]),
            }
            for r in cur.execute("SELECT follower_id, followee_id, created_at FROM follows")
        ]
        run_in_batches(
            session,
            """
            UNWIND $rows AS row
            MATCH (u1:User {id: row.follower_id})
            MATCH (u2:User {id: row.followee_id})
            CREATE (u1)-[:FOLLOWS {created_at: row.created_at}]->(u2)
            """,
            follows,
            batch_size,
        )
        created_follows = session.run("MATCH ()-[r:FOLLOWS]->() RETURN count(r) AS c").single()["c"]
        stats["entities"]["FOLLOWS_edges"] = {
            "read": len(follows),
            "created": created_follows,
            "duration_sec": round(time.perf_counter() - t0, 3),
        }

        # --- D. RELATIONS (:User)-[:LIKED]->(:Post) ---
        t0 = time.perf_counter()
        likes = [
            {
                "user_id": r["user_id"],
                "post_id": r["post_id"],
                "created_at": parse_dt(r["created_at"]),
            }
            for r in cur.execute("SELECT user_id, post_id, created_at FROM likes")
        ]
        run_in_batches(
            session,
            """
            UNWIND $rows AS row
            MATCH (u:User {id: row.user_id})
            MATCH (p:Post {id: row.post_id})
            CREATE (u)-[:LIKED {created_at: row.created_at}]->(p)
            """,
            likes,
            batch_size,
        )
        created_likes = session.run("MATCH ()-[r:LIKED]->() RETURN count(r) AS c").single()["c"]
        stats["entities"]["LIKED_edges"] = {
            "read": len(likes),
            "created": created_likes,
            "duration_sec": round(time.perf_counter() - t0, 3),
        }

    stats["total_duration_sec"] = round(time.perf_counter() - t_start, 3)
    stats["status"] = "SUCCESS"

    sql_con.close()
    driver.close()
    return stats


def main() -> None:
    root = Path(__file__).resolve().parent.parent
    load_env(root / ".env")

    parser = argparse.ArgumentParser(description="Migration SQLite -> Neo4j (LinkIt)")
    parser.add_argument("--db", type=Path, default=root / "Data" / "linkit_source_mini.db")
    parser.add_argument("--uri", default=os.getenv("NEO4J_URI", "bolt://localhost:7687"))
    parser.add_argument("--user", default=os.getenv("NEO4J_USER", "neo4j"))
    parser.add_argument("--password", default=os.getenv("NEO4J_PASSWORD", ""))
    parser.add_argument("--neo4j-db", default="linkitmini")
    parser.add_argument("--log-out", type=Path, default=None)
    args = parser.parse_args()

    if not args.password or args.password == "TON_MOT_DE_PASSE":
        raise SystemExit(
            "Mot de passe Neo4j manquant : ouvre .env et remplace TON_MOT_DE_PASSE par ton mot de passe."
        )

    stats = migrate_to_neo4j(args.db, args.uri, args.user, args.password, args.neo4j_db)

    log_path = args.log_out or (root / "logs" / f"neo4j_migration_{stats['target_neo4j_db']}.json")
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_path.write_text(json.dumps(stats, indent=2, default=str, ensure_ascii=False), encoding="utf-8")

    print(f"Migration Neo4j terminée -> base '{stats['target_neo4j_db']}' en {stats['total_duration_sec']}s")
    for name, info in stats["entities"].items():
        print(f"  - {name:22s} : {info}")
    print(f"  - Log sauvegardé : {log_path}")


if __name__ == "__main__":
    main()
