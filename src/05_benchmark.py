#!/usr/bin/env python3
"""
Étape 4 — Benchmark reproductible, plans d'exécution et graphiques comparatifs.

Compare 3 configurations sur Mini BDD (x1) et Grosse BDD (x10) :
1. SQLite brut   : la base source telle que fournie (0 index secondaire).
2. SQLite indexé : copie temporaire avec index secondaires (comparaison équitable).
3. NoSQL cible   : Neo4j (Q1-Q4, V1, V3), MongoDB (Q6-Q9, V4), Hybride (Q5, Q10, V2).

Produits générés :
- logs/benchmark_results.json  (toutes les mesures détaillées)
- logs/benchmark_summary.csv   (tableau synthétique prêt pour le rapport)
- logs/execution_plans.json    (EXPLAIN QUERY PLAN, MongoDB explain, Neo4j PROFILE)
- rapport/figures/*.png        (3 graphiques comparatifs prêts pour le rapport)
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import shutil
import sqlite3
import statistics
import tempfile
import time
from datetime import datetime
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
from neo4j import GraphDatabase
from pymongo import MongoClient

from queries_docs import (
    q5_nosql, q5_sql,
    q6_mongo, q6_sql,
    q7_mongo, q7_sql,
    q8_mongo, q8_sql,
    q9_mongo, q9_sql,
)
from queries_graph import (
    load_env,
    q1_neo4j, q1_sql,
    q2_neo4j, q2_sql,
    q3_neo4j, q3_sql,
    q4_neo4j, q4_sql,
)
from queries_hybrid_and_vars import (
    q10_nosql, q10_sql,
    v1_neo4j, v1_sql,
    v2_nosql, v2_sql,
    v3_neo4j, v3_sql,
    v4_mongo, v4_sql,
)


SECONDARY_INDEXES_SQL = [
    "CREATE INDEX IF NOT EXISTS idx_posts_author_created ON posts(author_id, created_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_comments_post ON comments(post_id)",
    "CREATE INDEX IF NOT EXISTS idx_comments_user ON comments(user_id)",
    "CREATE INDEX IF NOT EXISTS idx_likes_post ON likes(post_id)",
    "CREATE INDEX IF NOT EXISTS idx_likes_created ON likes(created_at)",
    "CREATE INDEX IF NOT EXISTS idx_follows_followee ON follows(followee_id)",
    "CREATE INDEX IF NOT EXISTS idx_post_tags_tag ON post_tags(tag_id)",
    "CREATE INDEX IF NOT EXISTS idx_users_city ON users(city)",
]


def build_indexed_sqlite_copy(src_db: Path, tmp_dir: Path) -> Path:
    """Copie la base SQLite dans un répertoire temporaire et ajoute les index secondaires."""
    dst = tmp_dir / f"{src_db.stem}_indexed.db"
    shutil.copy2(src_db, dst)
    con = sqlite3.connect(str(dst))
    for stmt in SECONDARY_INDEXES_SQL:
        con.execute(stmt)
    con.execute("ANALYZE")
    con.commit()
    con.close()
    return dst


def time_callable(fn, warmup: int = 1, runs: int = 5) -> tuple[dict, object]:
    """Exécute `warmup` tours de chauffe puis `runs` mesures chronométrées (en ms)."""
    last_result = None
    for _ in range(warmup):
        last_result = fn()

    times_ms: list[float] = []
    for _ in range(runs):
        t0 = time.perf_counter()
        last_result = fn()
        times_ms.append((time.perf_counter() - t0) * 1000.0)

    stats = {
        "runs": runs,
        "median_ms": round(statistics.median(times_ms), 3),
        "mean_ms": round(statistics.mean(times_ms), 3),
        "min_ms": round(min(times_ms), 3),
        "max_ms": round(max(times_ms), 3),
        "raw_ms": [round(x, 3) for x in times_ms],
    }
    return stats, last_result


def benchmark_dataset(
    label: str,
    sqlite_path: Path,
    mongo_uri: str,
    mongo_db: str,
    neo4j_uri: str,
    neo4j_user: str,
    neo4j_password: str,
    neo4j_db: str,
    runs: int = 5,
) -> tuple[list[dict], dict]:
    print(f"\n{'=' * 76}")
    print(f"BENCHMARK DATASET : {label.upper()} ({sqlite_path.name} -> {mongo_db} / {neo4j_db})")
    print(f"{'=' * 76}")

    with tempfile.TemporaryDirectory(prefix="linkit_bench_") as tmp:
        indexed_db_path = build_indexed_sqlite_copy(sqlite_path, Path(tmp))

        con_raw = sqlite3.connect(str(sqlite_path))
        con_raw.execute("PRAGMA query_only = ON")
        cur_raw = con_raw.cursor()

        con_idx = sqlite3.connect(str(indexed_db_path))
        con_idx.execute("PRAGMA query_only = ON")
        cur_idx = con_idx.cursor()

        mongo_client = MongoClient(mongo_uri)
        mdb = mongo_client[mongo_db]

        neo_driver = GraphDatabase.driver(neo4j_uri, auth=(neo4j_user, neo4j_password))

        # Paramètres communs représentatifs (u=1 a une ville 'Paris' et des follows dans mini et full)
        uid = 1
        src, dst = 1, 50
        seuil_likes = 3
        v3_depth = 3  # Profondeur 3 sur graphe mixte non-orienté (évite timeout SQLite sur full)

        rows: list[dict] = []
        plans: dict = {}

        with neo_driver.session(database=neo4j_db) as nsession:
            specs = [
                ("Q1", "Suggestions distance 2", "Neo4j", True,
                 lambda c: q1_sql(c, uid), lambda: q1_neo4j(nsession, uid)),
                ("Q2", "Classement influence", "Neo4j", True,
                 lambda c: q2_sql(c), lambda: q2_neo4j(nsession)),
                ("Q3", "Plus court chemin (<=5)", "Neo4j", True,
                 lambda c: q3_sql(c, src, dst, 5), lambda: q3_neo4j(nsession, src, dst, 5)),
                ("Q4", "Top 10 abonnés", "Neo4j", True,
                 lambda c: q4_sql(c), lambda: q4_neo4j(nsession)),
                ("Q5", "Fil comptes suivis", "Hybride", True,
                 lambda c: q5_sql(c, uid), lambda: q5_nosql(nsession, mdb, uid)),
                ("Q6", "Posts par tag", "MongoDB", True,
                 lambda c: q6_sql(c), lambda: q6_mongo(mdb)),
                ("Q7", "Likes par mois", "MongoDB", True,
                 lambda c: q7_sql(c), lambda: q7_mongo(mdb)),
                ("Q8", "Top 10 commentateurs", "MongoDB", True,
                 lambda c: q8_sql(c), lambda: q8_mongo(mdb)),
                ("Q9", "Anomalies de contenu", "MongoDB", True,
                 lambda c: q9_sql(c), lambda: q9_mongo(mdb)),
                ("Q10", "Posts pop. amis d'amis", "Hybride", True,
                 lambda c: q10_sql(c, uid, seuil_likes), lambda: q10_nosql(nsession, mdb, uid, seuil_likes)),
                ("V1", "Var Q1: même ville", "Neo4j", True,
                 lambda c: v1_sql(c, uid), lambda: v1_neo4j(nsession, uid)),
                ("V2", "Var Q2: influence pond.", "Hybride", True,
                 lambda c: v2_sql(c), lambda: v2_nosql(nsession, mdb)),
                ("V3", "Var Q3: chemin mixte", "Neo4j", False,
                 lambda c: v3_sql(c, src, dst, v3_depth), lambda: v3_neo4j(nsession, src, dst, v3_depth)),
                ("V4", "Var Q7: likes 30j/jour", "MongoDB", True,
                 lambda c: v4_sql(c), lambda: v4_mongo(mdb)),
            ]

            for qid, title, engine, strict_eq, fn_sql, fn_nosql in specs:
                # Pour V3 en SQLite sur full, on limite à 3 runs si très lent
                q_runs = 3 if (label == "full" and qid in {"Q3", "V3"}) else runs

                s_raw, r_raw = time_callable(lambda: fn_sql(cur_raw), warmup=1, runs=q_runs)
                s_idx, r_idx = time_callable(lambda: fn_sql(cur_idx), warmup=1, runs=q_runs)
                s_nosql, r_nosql = time_callable(fn_nosql, warmup=1, runs=q_runs)

                eq_ok = (r_raw == r_nosql and r_raw == r_idx) if strict_eq else ((r_raw is not None) == (r_nosql is not None))
                speedup_vs_raw = round(s_raw["median_ms"] / s_nosql["median_ms"], 2) if s_nosql["median_ms"] > 0 else 0.0
                speedup_vs_idx = round(s_idx["median_ms"] / s_nosql["median_ms"], 2) if s_nosql["median_ms"] > 0 else 0.0

                row = {
                    "dataset": label,
                    "query_id": qid,
                    "title": title,
                    "nosql_engine": engine,
                    "results_match": eq_ok,
                    "sqlite_raw": s_raw,
                    "sqlite_indexed": s_idx,
                    "nosql": s_nosql,
                    "speedup_vs_raw": speedup_vs_raw,
                    "speedup_vs_indexed": speedup_vs_idx,
                }
                rows.append(row)

                eq_flag = "OK" if eq_ok else "DIFF!"
                print(
                    f"  {qid:4s} [{engine:7s}] {title:25s} | "
                    f"SQL brut: {s_raw['median_ms']:8.2f} ms | "
                    f"SQL idx: {s_idx['median_ms']:8.2f} ms | "
                    f"NoSQL: {s_nosql['median_ms']:8.2f} ms | "
                    f"x{speedup_vs_raw:5.2f} (brut) | {eq_flag}"
                )

            # Capture de plans d'exécution clés (EXPLAIN QUERY PLAN / explain / PROFILE)
            plans = capture_execution_plans(cur_raw, cur_idx, mdb, nsession, uid, src, dst)

        con_raw.close()
        con_idx.close()
        mongo_client.close()
        neo_driver.close()

    return rows, plans


def capture_execution_plans(cur_raw, cur_idx, mdb, nsession, uid: int, src: int, dst: int) -> dict:
    """Capture des plans d'exécution représentatifs pour illustrer le rapport."""
    plans: dict = {"sqlite_raw": {}, "sqlite_indexed": {}, "mongodb": {}, "neo4j": {}}

    sql_samples = {
        "Q1": (
            """
            SELECT u2.id, u2.pseudo, COUNT(DISTINCT f1.followee_id)
            FROM follows f1
            JOIN follows f2 ON f1.followee_id = f2.follower_id
            JOIN users u2 ON u2.id = f2.followee_id
            WHERE f1.follower_id = ? AND f2.followee_id != ?
              AND NOT EXISTS (SELECT 1 FROM follows f3 WHERE f3.follower_id = ? AND f3.followee_id = f2.followee_id)
            GROUP BY u2.id, u2.pseudo LIMIT 10
            """,
            (uid, uid, uid),
        ),
        "Q3": (
            """
            WITH RECURSIVE bfs(node, depth) AS (
                SELECT ?, 0
                UNION
                SELECT f.followee_id, bfs.depth + 1
                FROM bfs JOIN follows f ON f.follower_id = bfs.node
                WHERE bfs.depth < 5
            )
            SELECT MIN(depth) FROM bfs WHERE node = ? AND depth > 0
            """,
            (src, dst),
        ),
        "Q5": (
            """
            SELECT p.id, p.title, u.pseudo, p.created_at
            FROM posts p JOIN follows f ON p.author_id = f.followee_id
            JOIN users u ON u.id = p.author_id
            WHERE f.follower_id = ? ORDER BY p.created_at DESC LIMIT 20
            """,
            (uid,),
        ),
        "Q6": (
            "SELECT t.name, COUNT(*) FROM post_tags pt JOIN tags t ON pt.tag_id = t.id GROUP BY t.id, t.name",
            (),
        ),
        "Q10": (
            """
            WITH fof AS (
                SELECT DISTINCT f2.followee_id AS uid
                FROM follows f1 JOIN follows f2 ON f1.followee_id = f2.follower_id
                WHERE f1.follower_id = ? AND f2.followee_id != ?
            )
            SELECT p.id, COUNT(l.user_id) AS score
            FROM posts p JOIN fof ON p.author_id = fof.uid
            JOIN likes l ON l.post_id = p.id
            GROUP BY p.id HAVING COUNT(l.user_id) >= 3 ORDER BY score DESC LIMIT 10
            """,
            (uid, uid),
        ),
    }

    for qid, (sql, params) in sql_samples.items():
        plans["sqlite_raw"][qid] = [r[3] for r in cur_raw.execute(f"EXPLAIN QUERY PLAN {sql}", params).fetchall()]
        plans["sqlite_indexed"][qid] = [r[3] for r in cur_idx.execute(f"EXPLAIN QUERY PLAN {sql}", params).fetchall()]

    # MongoDB explain (executionStats) sur Q5 (find indexé) et Q8 (aggregate)
    q5_exp = mdb["posts"].find({"author.id": {"$in": [1, 2, 3, 4, 5]}}).sort("created_at", -1).limit(20).explain()
    plans["mongodb"]["Q5_find"] = {
        "executionTimeMillis": q5_exp.get("executionStats", {}).get("executionTimeMillis"),
        "totalDocsExamined": q5_exp.get("executionStats", {}).get("totalDocsExamined"),
        "totalKeysExamined": q5_exp.get("executionStats", {}).get("totalKeysExamined"),
        "winningPlan": q5_exp.get("queryPlanner", {}).get("winningPlan", {}).get("stage"),
    }

    q8_exp = mdb.command(
        "explain",
        {
            "aggregate": "comments",
            "pipeline": [
                {"$match": {"is_empty": False}},
                {"$group": {"_id": "$user_id", "nb": {"$sum": 1}}},
                {"$sort": {"nb": -1}},
                {"$limit": 10},
            ],
            "cursor": {},
        },
        verbosity="executionStats",
    )
    plans["mongodb"]["Q8_aggregate"] = {
        "stages_summary": [list(s.keys())[0] for s in q8_exp.get("stages", [])],
    }

    # Neo4j PROFILE (total dbHits) sur Q1 et Q3
    def sum_db_hits(profile_node) -> int:
        if profile_node is None:
            return 0
        if isinstance(profile_node, dict):
            total = int(profile_node.get("dbHits", 0) or 0)
            children = profile_node.get("children", []) or []
        else:
            total = int(getattr(profile_node, "db_hits", 0) or 0)
            children = getattr(profile_node, "children", []) or []
        for child in children:
            total += sum_db_hits(child)
        return total

    def get_op(profile_node) -> str | None:
        if not profile_node:
            return None
        return profile_node.get("operatorType") if isinstance(profile_node, dict) else getattr(profile_node, "operator_type", None)

    res_q1 = nsession.run(
        """
        PROFILE
        MATCH (u:User {id: $uid})-[:FOLLOWS]->(ami:User)-[:FOLLOWS]->(sugg:User)
        WHERE sugg.id <> $uid AND NOT (u)-[:FOLLOWS]->(sugg)
        RETURN sugg.id AS id, count(DISTINCT ami) AS c ORDER BY c DESC LIMIT 10
        """,
        uid=uid,
    )
    s_q1 = res_q1.consume()
    plans["neo4j"]["Q1_profile"] = {
        "total_db_hits": sum_db_hits(s_q1.profile),
        "root_operator": get_op(s_q1.profile),
    }

    res_q3 = nsession.run(
        "PROFILE MATCH p = shortestPath((a:User {id: $src})-[:FOLLOWS*1..5]->(b:User {id: $dst})) RETURN length(p)",
        src=src,
        dst=dst,
    )
    s_q3 = res_q3.consume()
    plans["neo4j"]["Q3_profile"] = {
        "total_db_hits": sum_db_hits(s_q3.profile),
        "root_operator": get_op(s_q3.profile),
    }

    return plans


def generate_charts(all_rows: list[dict], out_dir: Path) -> list[Path]:
    """Génère 3 graphiques PNG propres prêts à intégrer dans le rapport."""
    out_dir.mkdir(parents=True, exist_ok=True)
    generated: list[Path] = []

    full_rows = [r for r in all_rows if r["dataset"] == "full"]
    mini_rows = [r for r in all_rows if r["dataset"] == "mini"]

    # --- Graphique 1 : Comparaison SQLite brut vs SQLite indexé vs NoSQL (Grosse BDD, Q1-Q10) ---
    target_rows = full_rows if full_rows else mini_rows
    q1_10 = [r for r in target_rows if r["query_id"].startswith("Q")]
    if q1_10:
        labels = [f"{r['query_id']}\n({r['nosql_engine']})" for r in q1_10]
        y_raw = [r["sqlite_raw"]["median_ms"] for r in q1_10]
        y_idx = [r["sqlite_indexed"]["median_ms"] for r in q1_10]
        y_nosql = [r["nosql"]["median_ms"] for r in q1_10]

        x = np.arange(len(labels))
        w = 0.27

        fig, ax = plt.subplots(figsize=(13, 5.5))
        ax.bar(x - w, y_raw, w, label="SQLite brut (sans index)", color="#d9534f")
        ax.bar(x, y_idx, w, label="SQLite optimisé (avec index)", color="#f0ad4e")
        ax.bar(x + w, y_nosql, w, label="NoSQL (Neo4j / MongoDB / Hybride)", color="#2e86ab")

        ax.set_yscale("log")
        ax.set_ylabel("Temps médian d'exécution (ms, échelle log)")
        ds_title = "Base complète (549k lignes)" if full_rows else "Mini base (55k lignes)"
        ax.set_title(f"Comparatif de performances Q1 à Q10 — {ds_title}")
        ax.set_xticks(x)
        ax.set_xticklabels(labels, fontsize=9)
        ax.grid(axis="y", linestyle="--", alpha=0.4)
        ax.legend()
        fig.tight_layout()
        p1 = out_dir / "01_benchmark_q1_q10.png"
        fig.savefig(p1, dpi=180)
        plt.close(fig)
        generated.append(p1)

    # --- Graphique 2 : Facteur d'accélération (Speedup SQLite brut / NoSQL) sur toutes les requêtes ---
    if target_rows:
        labels = [f"{r['query_id']} ({r['nosql_engine']})" for r in target_rows]
        speedups = [r["speedup_vs_raw"] for r in target_rows]
        colors = ["#2ca02c" if s >= 1.0 else "#c0392b" for s in speedups]

        fig, ax = plt.subplots(figsize=(11, 6))
        y = np.arange(len(labels))
        bars = ax.barh(y, speedups, color=colors)
        ax.axvline(1.0, color="black", linestyle="--", linewidth=1, label="Égalité (x1)")
        ax.set_xscale("log")
        ax.set_yticks(y)
        ax.set_yticklabels(labels, fontsize=9)
        ax.invert_yaxis()
        ax.set_xlabel("Facteur d'accélération (SQLite brut / NoSQL, échelle log — >1 = NoSQL plus rapide)")
        ax.set_title("Gain réel de la migration NoSQL vs SQLite brut (Q1–Q10 & Variations)")
        for bar, val in zip(bars, speedups):
            ax.text(val * 1.08, bar.get_y() + bar.get_height() / 2, f"x{val:.2f}", va="center", fontsize=8)
        ax.grid(axis="x", linestyle="--", alpha=0.4)
        fig.tight_layout()
        p2 = out_dir / "02_speedup_nosql.png"
        fig.savefig(p2, dpi=180)
        plt.close(fig)
        generated.append(p2)

    # --- Graphique 3 : Passage à l'échelle Mini (x1) -> Full (x10) ---
    if mini_rows and full_rows:
        focus = ["Q1", "Q3", "Q5", "Q6", "Q10", "V1", "V3"]
        mini_map = {r["query_id"]: r for r in mini_rows}
        full_map = {r["query_id"]: r for r in full_rows}
        selected = [q for q in focus if q in mini_map and q in full_map]

        if selected:
            sql_growth = [
                full_map[q]["sqlite_raw"]["median_ms"] / max(mini_map[q]["sqlite_raw"]["median_ms"], 0.001)
                for q in selected
            ]
            nosql_growth = [
                full_map[q]["nosql"]["median_ms"] / max(mini_map[q]["nosql"]["median_ms"], 0.001)
                for q in selected
            ]

            x = np.arange(len(selected))
            w = 0.35
            fig, ax = plt.subplots(figsize=(10, 5))
            ax.bar(x - w / 2, sql_growth, w, label="SQLite brut (facteur temps Full / Mini)", color="#d9534f")
            ax.bar(x + w / 2, nosql_growth, w, label="NoSQL (facteur temps Full / Mini)", color="#2e86ab")
            ax.axhline(10.0, color="gray", linestyle=":", label="Croissance linéaire (×10 volume)")
            ax.set_yscale("log")
            ax.set_xticks(x)
            ax.set_xticklabels(selected)
            ax.set_ylabel("Multiplicateur de temps (Full / Mini, échelle log)")
            ax.set_title("Passage à l'échelle : impact d'un volume ×10 (Mini BDD → Grosse BDD)")
            ax.grid(axis="y", linestyle="--", alpha=0.4)
            ax.legend()
            fig.tight_layout()
            p3 = out_dir / "03_scaling_mini_vs_full.png"
            fig.savefig(p3, dpi=180)
            plt.close(fig)
            generated.append(p3)

    return generated


def main() -> None:
    root = Path(__file__).resolve().parent.parent
    load_env(root / ".env")

    parser = argparse.ArgumentParser(description="Benchmark complet SQLite vs NoSQL (LinkIt)")
    parser.add_argument("--dataset", choices=["mini", "full", "both"], default="both")
    parser.add_argument("--runs", type=int, default=5, help="Nombre de répétitions mesurées par requête")
    parser.add_argument("--mongo-uri", default="mongodb://localhost:27017/")
    parser.add_argument("--neo4j-uri", default=os.getenv("NEO4J_URI", "bolt://localhost:7687"))
    parser.add_argument("--neo4j-user", default=os.getenv("NEO4J_USER", "neo4j"))
    parser.add_argument("--neo4j-password", default=os.getenv("NEO4J_PASSWORD", ""))
    args = parser.parse_args()

    all_rows: list[dict] = []
    all_plans: dict = {}

    targets = []
    if args.dataset in ("mini", "both"):
        targets.append(("mini", root / "Data" / "linkit_source_mini.db", "linkit_mini", "linkitmini"))
    if args.dataset in ("full", "both"):
        targets.append(("full", root / "Data" / "linkit_source.db", "linkit", "linkit"))

    for label, db_path, mdb_name, ndb_name in targets:
        rows, plans = benchmark_dataset(
            label,
            db_path,
            args.mongo_uri,
            mdb_name,
            args.neo4j_uri,
            args.neo4j_user,
            args.neo4j_password,
            ndb_name,
            runs=args.runs,
        )
        all_rows.extend(rows)
        all_plans[label] = plans

    logs_dir = root / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)

    # 1. JSON complet
    results_json = logs_dir / "benchmark_results.json"
    results_json.write_text(
        json.dumps(
            {"generated_at": datetime.now().isoformat(timespec="seconds"), "runs": args.runs, "results": all_rows},
            indent=2,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    # 2. CSV synthétique (facile à copier en tableau dans le rapport)
    summary_csv = logs_dir / "benchmark_summary.csv"
    with summary_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "dataset", "query_id", "title", "nosql_engine", "results_match",
            "sqlite_raw_median_ms", "sqlite_idx_median_ms", "nosql_median_ms",
            "speedup_vs_raw", "speedup_vs_indexed",
        ])
        for r in all_rows:
            writer.writerow([
                r["dataset"], r["query_id"], r["title"], r["nosql_engine"], r["results_match"],
                r["sqlite_raw"]["median_ms"], r["sqlite_indexed"]["median_ms"], r["nosql"]["median_ms"],
                r["speedup_vs_raw"], r["speedup_vs_indexed"],
            ])

    # 3. Plans d'exécution
    plans_json = logs_dir / "execution_plans.json"
    plans_json.write_text(json.dumps(all_plans, indent=2, ensure_ascii=False), encoding="utf-8")

    # 4. Graphiques PNG
    charts = generate_charts(all_rows, root / "rapport" / "figures")

    print("\n" + "=" * 76)
    print("BENCHMARK TERMINÉ !")
    print(f"  - Résultats JSON     : {results_json}")
    print(f"  - Tableau CSV        : {summary_csv}")
    print(f"  - Plans d'exécution  : {plans_json}")
    for c in charts:
        print(f"  - Graphique généré   : {c}")


if __name__ == "__main__":
    main()
