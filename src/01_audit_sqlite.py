#!/usr/bin/env python3
"""
Étape 1 — Audit complet de la base SQLite source (LinkIt).

Objectifs pédagogiques et métier :
1. Cartographier le schéma, les volumes et les index existants.
2. Mesurer la qualité des données (NULL, chaînes vides, formats de dates/emails/tags).
3. Vérifier l'intégrité référentielle et la cohérence métier (orphelins, auto-follows,
   doublons, incohérences chronologiques).
4. Mesurer les cardinalités (ex: nb de commentaires/likes/tags par post) afin de guider
   nos choix de modélisation NoSQL à l'Étape 2 (imbrication vs référencement).
"""

from __future__ import annotations

import argparse
import json
import re
import sqlite3
from collections import Counter
from datetime import datetime
from pathlib import Path


def classify_date_format(value: str | None) -> str:
    """Classe une chaîne de date selon son format syntaxique pour détecter l'hétérogénéité."""
    if value is None:
        return "NULL"
    if value == "":
        return "EMPTY"
    if value.strip() == "":
        return "WHITESPACE_ONLY"

    patterns = [
        (r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$", "YYYY-MM-DD HH:MM:SS"),
        (r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}$", "YYYY-MM-DDTHH:MM:SS"),
        (r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$", "YYYY-MM-DDTHH:MM:SSZ"),
        (r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d+$", "YYYY-MM-DD HH:MM:SS.fff"),
        (r"^\d{4}-\d{2}-\d{2}$", "YYYY-MM-DD"),
        (r"^\d{2}/\d{2}/\d{4}$", "DD/MM/YYYY"),
        (r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}(:\d{2})?$", "DD/MM/YYYY HH:MM(:SS)"),
        (r"^\d{2}-\d{2}-\d{4}$", "DD-MM-YYYY"),
        (r"^\d{10}$", "UNIX_TIMESTAMP_SEC"),
    ]
    for regex, label in patterns:
        if re.match(regex, value):
            return label
    return f"OTHER ({value[:25]})"


def summarize_distribution(values: list[int]) -> dict:
    """Calcule min, médiane, moyenne, p95 et max sur une liste d'entiers."""
    if not values:
        return {"count": 0, "min": 0, "median": 0, "avg": 0, "p95": 0, "max": 0}
    s = sorted(values)
    n = len(s)
    mid = n // 2
    median = s[mid] if n % 2 == 1 else (s[mid - 1] + s[mid]) / 2
    p95 = s[min(n - 1, int(n * 0.95))]
    return {
        "count": n,
        "min": s[0],
        "median": round(median, 2),
        "avg": round(sum(s) / n, 2),
        "p95": p95,
        "max": s[-1],
    }


def audit_database(db_path: Path) -> dict:
    # Mode lecture seule (PRAGMA query_only = ON) : on ne modifie JAMAIS la base source !
    con = sqlite3.connect(str(db_path))
    con.execute("PRAGMA query_only = ON")
    con.row_factory = sqlite3.Row
    cur = con.cursor()

    report: dict = {
        "database": str(db_path),
        "file_size_mb": round(db_path.stat().st_size / (1024 * 1024), 2),
        "audited_at": datetime.now().isoformat(timespec="seconds"),
        "tables": {},
        "secondary_indexes": [],
        "missing_values": {},
        "date_formats": {},
        "integrity_and_business_anomalies": {},
        "format_anomalies": {},
        "cardinalities": {},
        "samples": {},
    }

    # 1. Schéma, volumes et index
    tables = [
        r["name"]
        for r in cur.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name != 'sqlite_sequence' ORDER BY name"
        ).fetchall()
    ]
    for t in tables:
        cols = [dict(r) for r in cur.execute(f'PRAGMA table_info("{t}")').fetchall()]
        cnt = cur.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0]
        report["tables"][t] = {
            "row_count": cnt,
            "columns": [{"name": c["name"], "type": c["type"], "notnull": bool(c["notnull"]), "pk": bool(c["pk"])} for c in cols],
        }

    report["secondary_indexes"] = [
        dict(r)
        for r in cur.execute(
            "SELECT name, tbl_name, sql FROM sqlite_master WHERE type='index' AND sql IS NOT NULL"
        ).fetchall()
    ]

    # 2. Valeurs manquantes (NULL, vide "", espaces seuls) pour chaque colonne
    for t, meta in report["tables"].items():
        if meta["row_count"] == 0:
            continue
        t_missing = {}
        for col in meta["columns"]:
            c_name = col["name"]
            c_type = (col["type"] or "").upper()
            n_null = cur.execute(f'SELECT COUNT(*) FROM "{t}" WHERE "{c_name}" IS NULL').fetchone()[0]
            n_empty = 0
            n_ws = 0
            if "TEXT" in c_type or c_type == "":
                n_empty = cur.execute(f'SELECT COUNT(*) FROM "{t}" WHERE "{c_name}" = \'\'').fetchone()[0]
                n_ws = cur.execute(
                    f'SELECT COUNT(*) FROM "{t}" WHERE "{c_name}" IS NOT NULL AND "{c_name}" != \'\' AND TRIM("{c_name}") = \'\''
                ).fetchone()[0]
            if n_null or n_empty or n_ws:
                t_missing[c_name] = {
                    "null": n_null,
                    "empty": n_empty,
                    "whitespace_only": n_ws,
                    "total_missing": n_null + n_empty + n_ws,
                    "pct": round(100.0 * (n_null + n_empty + n_ws) / meta["row_count"], 2),
                }
        if t_missing:
            report["missing_values"][t] = t_missing

    # 3. Analyse des formats de dates
    date_columns = [
        ("users", "created_at"),
        ("posts", "created_at"),
        ("comments", "created_at"),
        ("likes", "created_at"),
        ("follows", "created_at"),
        ("messages", "sent_at"),
    ]
    for t, col in date_columns:
        fmt_counter = Counter()
        min_val, max_val = None, None
        for (val,) in cur.execute(f'SELECT "{col}" FROM "{t}"'):
            fmt = classify_date_format(val)
            fmt_counter[fmt] += 1
            if val:
                if min_val is None or val < min_val:
                    min_val = val
                if max_val is None or val > max_val:
                    max_val = val
        # Regrouper les formats rares si trop nombreux
        top_formats = dict(fmt_counter.most_common(10))
        report["date_formats"][f"{t}.{col}"] = {
            "formats": top_formats,
            "unique_format_count": len(fmt_counter),
            "min_lex": min_val,
            "max_lex": max_val,
        }

    # 4. Intégrité référentielle & anomalies métier
    anomalies = report["integrity_and_business_anomalies"]

    # PRAGMA foreign_key_check vérifie toutes les FK déclarées même si foreign_keys était OFF
    fk_violations = Counter(r[0] for r in cur.execute("PRAGMA foreign_key_check").fetchall())
    anomalies["foreign_key_violations_by_table"] = dict(fk_violations)

    # Détail des orphelins par relation
    orphan_checks = {
        "posts_orphan_author": "SELECT COUNT(*) FROM posts p LEFT JOIN users u ON p.author_id = u.id WHERE u.id IS NULL",
        "comments_orphan_post": "SELECT COUNT(*) FROM comments c LEFT JOIN posts p ON c.post_id = p.id WHERE p.id IS NULL",
        "comments_orphan_user": "SELECT COUNT(*) FROM comments c LEFT JOIN users u ON c.user_id = u.id WHERE u.id IS NULL",
        "likes_orphan_user": "SELECT COUNT(*) FROM likes l LEFT JOIN users u ON l.user_id = u.id WHERE u.id IS NULL",
        "likes_orphan_post": "SELECT COUNT(*) FROM likes l LEFT JOIN posts p ON l.post_id = p.id WHERE p.id IS NULL",
        "follows_orphan_follower": "SELECT COUNT(*) FROM follows f LEFT JOIN users u ON f.follower_id = u.id WHERE u.id IS NULL",
        "follows_orphan_followee": "SELECT COUNT(*) FROM follows f LEFT JOIN users u ON f.followee_id = u.id WHERE u.id IS NULL",
        "messages_orphan_from": "SELECT COUNT(*) FROM messages m LEFT JOIN users u ON m.from_user = u.id WHERE u.id IS NULL",
        "messages_orphan_to": "SELECT COUNT(*) FROM messages m LEFT JOIN users u ON m.to_user = u.id WHERE u.id IS NULL",
        "post_tags_orphan_post": "SELECT COUNT(*) FROM post_tags pt LEFT JOIN posts p ON pt.post_id = p.id WHERE p.id IS NULL",
        "post_tags_orphan_tag": "SELECT COUNT(*) FROM post_tags pt LEFT JOIN tags t ON pt.tag_id = t.id WHERE t.id IS NULL",
    }
    anomalies["orphans"] = {k: cur.execute(sql).fetchone()[0] for k, sql in orphan_checks.items()}

    # Auto-relations & doublons métier
    business_checks = {
        "self_follows": "SELECT COUNT(*) FROM follows WHERE follower_id = followee_id",
        "self_messages": "SELECT COUNT(*) FROM messages WHERE from_user = to_user",
        "self_likes": "SELECT COUNT(*) FROM likes l JOIN posts p ON l.post_id = p.id WHERE l.user_id = p.author_id",
        "duplicate_emails_case_insensitive": """
            SELECT COUNT(*) FROM (
                SELECT LOWER(TRIM(email)) FROM users WHERE email IS NOT NULL AND TRIM(email) != ''
                GROUP BY LOWER(TRIM(email)) HAVING COUNT(*) > 1
            )
        """,
        "duplicate_pseudos_case_insensitive": """
            SELECT COUNT(*) FROM (
                SELECT LOWER(TRIM(pseudo)) FROM users WHERE pseudo IS NOT NULL
                GROUP BY LOWER(TRIM(pseudo)) HAVING COUNT(*) > 1
            )
        """,
        "duplicate_posts_same_author_title_content": """
            SELECT COUNT(*) FROM (
                SELECT author_id, COALESCE(title,''), content FROM posts
                GROUP BY author_id, COALESCE(title,''), content HAVING COUNT(*) > 1
            )
        """,
        "duplicate_comments_same_post_user_content": """
            SELECT COUNT(*) FROM (
                SELECT post_id, user_id, COALESCE(content,'') FROM comments
                WHERE content IS NOT NULL AND TRIM(content) != ''
                GROUP BY post_id, user_id, content HAVING COUNT(*) > 1
            )
        """,
        "tags_unused": "SELECT COUNT(*) FROM tags t LEFT JOIN post_tags pt ON t.id = pt.tag_id WHERE pt.tag_id IS NULL",
        "tags_case_duplicates": """
            SELECT COUNT(*) FROM (
                SELECT LOWER(TRIM(name)) FROM tags GROUP BY LOWER(TRIM(name)) HAVING COUNT(*) > 1
            )
        """,
        "posts_without_tags": "SELECT COUNT(*) FROM posts p LEFT JOIN post_tags pt ON p.id = pt.post_id WHERE pt.post_id IS NULL",
        "users_without_posts": "SELECT COUNT(*) FROM users u LEFT JOIN posts p ON u.id = p.author_id WHERE p.id IS NULL",
        "users_isolated_no_follows": """
            SELECT COUNT(*) FROM users u
            WHERE NOT EXISTS (SELECT 1 FROM follows f WHERE f.follower_id = u.id OR f.followee_id = u.id)
        """,
    }
    anomalies["business_checks"] = {k: cur.execute(sql).fetchone()[0] for k, sql in business_checks.items()}

    # Anomalies de contenu (directement liées à la Requête 9 !)
    anomalies["content_anomalies_q9"] = {
        "posts_null_or_empty_title": cur.execute(
            "SELECT COUNT(*) FROM posts WHERE title IS NULL OR TRIM(title) = ''"
        ).fetchone()[0],
        "posts_null_or_empty_content": cur.execute(
            "SELECT COUNT(*) FROM posts WHERE content IS NULL OR TRIM(content) = ''"
        ).fetchone()[0],
        "comments_null_or_empty_content": cur.execute(
            "SELECT COUNT(*) FROM comments WHERE content IS NULL OR TRIM(content) = ''"
        ).fetchone()[0],
        "messages_null_or_empty_content": cur.execute(
            "SELECT COUNT(*) FROM messages WHERE content IS NULL OR TRIM(content) = ''"
        ).fetchone()[0],
    }

    # 5. Qualité des formats texte (emails, villes, tags, espaces superflus)
    fmt_anom = report["format_anomalies"]
    email_re = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
    invalid_emails = []
    for (em,) in cur.execute("SELECT email FROM users WHERE email IS NOT NULL AND TRIM(email) != ''"):
        if not email_re.match(em):
            invalid_emails.append(em)
    fmt_anom["invalid_email_count"] = len(invalid_emails)
    fmt_anom["invalid_email_samples"] = invalid_emails[:10]

    # Villes distinctes et casse/espaces
    cities = cur.execute("SELECT city, COUNT(*) as c FROM users GROUP BY city ORDER BY c DESC").fetchall()
    fmt_anom["distinct_cities_raw"] = len(cities)
    fmt_anom["distinct_cities_normalized"] = len(
        { (r["city"] or "").strip().lower() for r in cities if r["city"] and r["city"].strip() }
    )
    fmt_anom["top_15_cities"] = [(r["city"], r["c"]) for r in cities[:15]]

    # Liste complète des 41 tags (petite table, super informatif !)
    tags = cur.execute(
        """
        SELECT t.id, t.name, COUNT(pt.post_id) as nb_posts
        FROM tags t LEFT JOIN post_tags pt ON t.id = pt.tag_id
        GROUP BY t.id, t.name ORDER BY nb_posts DESC
        """
    ).fetchall()
    fmt_anom["all_tags"] = [(r["name"], r["nb_posts"]) for r in tags]

    # Vérifier si certains champs contiennent du JSON, du code, ou des contenus très variables
    post_lens = [r[0] for r in cur.execute("SELECT LENGTH(COALESCE(content,'')) FROM posts").fetchall()]
    comment_lens = [r[0] for r in cur.execute("SELECT LENGTH(COALESCE(content,'')) FROM comments").fetchall()]
    fmt_anom["post_content_length"] = summarize_distribution(post_lens)
    fmt_anom["comment_content_length"] = summarize_distribution(comment_lens)

    # 6. Cardinalités (essentielles pour décider Embedding vs Referencing à l'Étape 2)
    card_queries = {
        "comments_per_post": "SELECT COUNT(c.id) FROM posts p LEFT JOIN comments c ON p.id = c.post_id GROUP BY p.id",
        "likes_per_post": "SELECT COUNT(l.user_id) FROM posts p LEFT JOIN likes l ON p.id = l.post_id GROUP BY p.id",
        "tags_per_post": "SELECT COUNT(pt.tag_id) FROM posts p LEFT JOIN post_tags pt ON p.id = pt.post_id GROUP BY p.id",
        "posts_per_user": "SELECT COUNT(p.id) FROM users u LEFT JOIN posts p ON u.id = p.author_id GROUP BY u.id",
        "followees_per_user_outdegree": "SELECT COUNT(f.followee_id) FROM users u LEFT JOIN follows f ON u.id = f.follower_id GROUP BY u.id",
        "followers_per_user_indegree": "SELECT COUNT(f.follower_id) FROM users u LEFT JOIN follows f ON u.id = f.followee_id GROUP BY u.id",
    }
    for name, sql in card_queries.items():
        vals = [r[0] for r in cur.execute(sql).fetchall()]
        report["cardinalities"][name] = summarize_distribution(vals)

    # 7. Quelques échantillons bruts pour voir la tête des données
    for t in ["users", "posts", "comments", "messages"]:
        rows = cur.execute(f'SELECT * FROM "{t}" LIMIT 3').fetchall()
        report["samples"][t] = [dict(r) for r in rows]

    con.close()
    return report


def print_summary(report: dict) -> None:
    print("=" * 72)
    print(f"AUDIT SQLITE : {Path(report['database']).name} ({report['file_size_mb']} Mo)")
    print("=" * 72)

    print("\n1. VOLUMES & INDEX")
    for t, meta in report["tables"].items():
        print(f"  - {t:15s} : {meta['row_count']:>8,} lignes ({len(meta['columns'])} colonnes)")
    print(f"  - Index secondaires explicites : {len(report['secondary_indexes'])}")

    print("\n2. VALEURS MANQUANTES (NULL / vide / espaces)")
    for t, cols in report["missing_values"].items():
        for col, stats in cols.items():
            print(
                f"  - {t}.{col:12s} : {stats['total_missing']:>6,} ({stats['pct']:>5.2f}%) "
                f"[NULL={stats['null']}, vide={stats['empty']}, espaces={stats['whitespace_only']}]"
            )

    print("\n3. FORMATS DE DATES")
    for col, info in report["date_formats"].items():
        print(f"  - {col:20s} : {info['formats']} (min={info['min_lex']}, max={info['max_lex']})")

    print("\n4. INTÉGRITÉ & ANOMALIES MÉTIER")
    anom = report["integrity_and_business_anomalies"]
    print(f"  - Violations FK (PRAGMA) : {anom['foreign_key_violations_by_table'] or 'Aucune'}")
    orphans_nonzero = {k: v for k, v in anom["orphans"].items() if v > 0}
    print(f"  - Orphelins détectés     : {orphans_nonzero or 'Aucun'}")
    for k, v in anom["business_checks"].items():
        print(f"  - {k:42s} : {v:,}")
    print("  - Anomalies de contenu (Requête 9) :")
    for k, v in anom["content_anomalies_q9"].items():
        print(f"      * {k:34s} : {v:,}")

    print("\n5. FORMATS TEXTE (emails, villes, tags)")
    fmt = report["format_anomalies"]
    print(f"  - Emails invalides : {fmt['invalid_email_count']} (ex: {fmt['invalid_email_samples'][:5]})")
    print(
        f"  - Villes distinctes : {fmt['distinct_cities_raw']} brutes -> "
        f"{fmt['distinct_cities_normalized']} normalisées"
    )
    print(f"  - Top villes : {fmt['top_15_cities'][:10]}")
    print(f"  - Tags (nb={len(fmt['all_tags'])}), 10 premiers : {fmt['all_tags'][:10]}")
    print(f"  - Tags, 10 derniers : {fmt['all_tags'][-10:]}")

    print("\n6. CARDINALITÉS (pour la modélisation Étape 2)")
    for k, d in report["cardinalities"].items():
        print(
            f"  - {k:30s} : min={d['min']}, méd={d['median']}, moy={d['avg']}, p95={d['p95']}, max={d['max']}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Audit complet de la base SQLite LinkIt")
    parser.add_argument(
        "--db",
        type=Path,
        default=Path(__file__).resolve().parent.parent / "Data" / "linkit_source.db",
        help="Chemin vers la base SQLite à auditer",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=Path(__file__).resolve().parent.parent / "logs" / "audit_full.json",
        help="Chemin du rapport JSON généré",
    )
    args = parser.parse_args()

    report = audit_database(args.db)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print_summary(report)
    print(f"\nRapport complet sauvegardé dans : {args.out}")


if __name__ == "__main__":
    main()
