# Migration SQLite vers MongoDB & Neo4j — Cas d'étude *LinkIt*

Projet de **BUT Science des Données (S5, Université de Lille)** : preuve de concept (PoC) de migration d'une base relationnelle unique (**SQLite**) vers une architecture NoSQL polyglotte (**MongoDB** + **Neo4j**), avec validation automatisée et benchmark comparatif.

---

## Objectif & architecture cible

Les deux bases NoSQL sont reliées par un identifiant entier commun (`_id` MongoDB = `id` Neo4j) :

| Brique | Rôle | Données stockées | Requêtes couvertes |
|---|---|---|---|
| **Neo4j** | Relations & parcours multi-sauts | `:User {id, pseudo, city, created_at}`, `:Post {id, likes_count, created_at}`, `[:FOLLOWS]`, `[:WROTE]`, `[:LIKED]` | Q1–Q4, V1, V3 |
| **MongoDB** | Contenus, profils & agrégations | `users`, `posts` (avec `author`, `tags[]`, compteurs, `anomalies`), `comments` (`is_empty`), `likes` (`is_self_like`), `messages`, `migration_logs` | Q6–Q9, V4 |
| **Hybride** | Filtre graphe → lecture documents | Neo4j retourne les IDs, MongoDB récupère les documents | Q5, Q10, V2 |

### Choix de conception clés
- **Anomalies conservées et balisées** (jamais supprimées) : `3 547` titres manquants, `3 626` commentaires vides/NULL, `11` auto-likes, afin de garder Q9 exploitable et des volumes comparables à SQLite.
- **Imbrication maîtrisée** : `tags` (max 4/post) et résumé `author` imbriqués dans `posts` ; `comments` et `likes` gardés en collections dédiées (évite la limite `16 Mo` en production et simplifie Q7/Q8/Q9).
- **Benchmark équitable** : chaque requête est mesurée sur **SQLite brut**, **SQLite indexé** (copie temporaire avec 8 index secondaires + `ANALYZE`, sans modifier la source) et **NoSQL**, avec 1 exécution à blanc puis 5 mesures (3 pour Q3/V3 sur `full`), médiane en ms.

---

## Résultats principaux (`linkit_source.db` — 549 334 lignes)

- **Migration** : MongoDB en **9,79 s**, Neo4j en **85,03 s** (`300 107` dates converties côté MongoDB).
- **Validation** (`src/04_validate.py`) : **21/21 contrôles OK** sur `mini` (`0,70 s`) et sur `full` (`3,58 s`).
- **Parité benchmark** : **28/28** résultats identiques (`SQL == NoSQL`).

| ID | Moteur NoSQL | SQL brut (ms) | SQL indexé (ms) | NoSQL (ms) | Gain vs brut | Gain vs indexé |
|---|---|---:|---:|---:|---:|---:|
| Q1 | Neo4j | 0,75 | 1,25 | 12,07 | ×0,06 | ×0,10 |
| Q2 | Neo4j | 372,13 | 58,19 | 149,89 | **×2,48** | ×0,39 |
| Q3 | Neo4j | 163,15 | 138,32 | 5,08 | **×32,08** | **×27,20** |
| Q4 | Neo4j | 222,64 | 303,17 | 140,58 | **×1,58** | **×2,16** |
| Q5 | Hybride | 328,90 | 0,17 | 6,25 | **×52,64** | ×0,03 |
| Q6 | MongoDB | 59,62 | 7,53 | 63,71 | ×0,94 | ×0,12 |
| Q7 | MongoDB | 55,31 | 38,29 | 66,13 | ×0,84 | ×0,58 |
| Q8 | MongoDB | 84,91 | 200,92 | 113,78 | ×0,75 | **×1,77** |
| Q9 | MongoDB | 44,24 | 48,22 | 29,63 | **×1,49** | **×1,63** |
| Q10 | Hybride | 124,60 | 15,76 | 21,66 | **×5,75** | ×0,73 |
| V1 | Neo4j | 0,42 | 0,43 | 5,79 | ×0,07 | ×0,07 |
| V2 | Hybride | 469,44 | 260,97 | 1 424,09 | ×0,33 | ×0,18 |
| V3 | Neo4j | 908,25 | 1 105,29 | 3,76 | **×241,56** | **×293,96** |
| V4 | MongoDB | 9,89 | 1,88 | 6,15 | **×1,61** | ×0,31 |

**Conclusion rapide** : Neo4j excelle sur les parcours multi-sauts (**Q3 ×32**, **V3 ×242** vs brut et **×294** vs indexé, temps stable entre `mini` et `full` ×10). À l'inverse, un simple indexage SQLite suffit sur des requêtes locales comme **Q5** (`0,17 ms`), et une agrégation globale hybride (**V2**) coûte plus cher qu'un moteur unique.

---

## Structure du dépôt

```text
.
├── src/
│   ├── 01_audit_sqlite.py          # Audit schéma, cardinalités, valeurs manquantes & anomalies
│   ├── 02_migrate_mongo.py         # ETL SQLite -> MongoDB (index + logs)
│   ├── 03_migrate_neo4j.py         # ETL SQLite -> Neo4j (batches UNWIND + contraintes)
│   ├── 04_validate.py              # 21 contrôles (complétude, cohérence, intégrité)
│   ├── 05_benchmark.py             # Benchmark SQLite brut / indexé / NoSQL + plans d'exécution
│   ├── queries_graph.py            # Q1–Q4 (SQLite & Neo4j)
│   ├── queries_docs.py             # Q5–Q9 (SQLite, MongoDB & hybride)
│   └── queries_hybrid_and_vars.py  # Q10 & variations V1–V4
├── notebooks/
│   ├── exploration_mini.ipynb      # Requêtes exploratoires simplifiées sur la mini base
│   └── mes_tests.ipynb             # Brouillon de tests
├── logs/                           # Rapports JSON/CSV (audit, migration, validation, benchmark, plans)
├── rapport/
│   ├── Rapport_Migration.pdf       # Rapport final (6 pages)
│   ├── requetes_sql.txt            # Requêtes SQLite (Q1–Q10, V1–V4)
│   └── requetes_nosql.txt          # Requêtes NoSQL (Q1–Q10, V1–V4)
├── .env.example                    # Modèle de configuration Neo4j (sans mot de passe)
└── .gitignore
```

---

## Reproduire en local

### Prérequis
- Python 3.10+ avec `pymongo`, `neo4j`, `pandas`, `matplotlib`
- **MongoDB** (`mongodb://localhost:27017/`) et **Neo4j** (`bolt://localhost:7687`) lancés localement
- Les bases SQLite sources (`Data/linkit_source_mini.db` et `Data/linkit_source.db`), non versionnées dans ce dépôt

### Configuration & exécution

```bash
cp .env.example .env
# Éditer .env avec votre mot de passe Neo4j local

# 1. Audit de la source
python src/01_audit_sqlite.py --db Data/linkit_source.db

# 2. Migration vers MongoDB & Neo4j
python src/02_migrate_mongo.py --db Data/linkit_source.db --mongo-db linkit
python src/03_migrate_neo4j.py --db Data/linkit_source.db --neo4j-db linkit

# 3. Validation (21 contrôles)
python src/04_validate.py --db Data/linkit_source.db --mongo-db linkit --neo4j-db linkit

# 4. Benchmark complet (mini + full) & plans d'exécution
python src/05_benchmark.py
```

---

## Sécurité & fichiers exclus du dépôt
Les fichiers sensibles ou volumineux sont ignorés via `.gitignore` : `.env`, `Data/*.db`, `exports/` (dumps MongoDB/Neo4j) et `*.zip`.
