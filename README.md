# MongoDB → MySQL Migration Pipeline

A data pipeline that extracts nested documents from MongoDB, flattens them through a pandas transformation layer, and loads them into MySQL with full support for incremental updates, schema evolution, and soft deletes.

---

## Project Structure

```
main.py                        ← entry point
modules/
    config.py                  ← connection settings
    extractor.py               ← MongoDB: connect, discover collections, fetch docs
    transformer.py             ← flatten nested docs, type conversion, synthetic_pk
    pipeline.py                ← orchestration loop over all collections
    loader/
        __init__.py            ← re-exports full loader API
        connection.py          ← pymysql connect, ensure database exists
        schema.py              ← CREATE TABLE, ALTER TABLE, column inspection
        operations.py          ← INSERT, UPDATE, soft-delete, watermark query
        incremental.py         ← full load + all 7 incremental mutation cases
```

---

## Setup

```bash
pip install -r requirements.txt
```

Edit `modules/config.py` with your local credentials:

```python
MONGO_CONFIG = { "host": "localhost", "port": 27017, "database": "source_db" }
MYSQL_CONFIG = { "host": "localhost", "port": 3306,  "database": "target_db", ... }
```

---

## Usage

```bash
# Uses source/target databases defined in config.py
python main.py

# Override source database only
python main.py my_mongo_db

# Override both source and target databases
python main.py my_mongo_db my_mysql_db
```

Collections are **auto-discovered** from MongoDB at runtime — no hardcoding needed. To exclude specific collections, add them to `EXCLUDE_COLLECTIONS` in `config.py`.

---

## How It Works

### Full Load
Triggered when the target MySQL table does not exist or is empty.

1. Fetch all documents from MongoDB
2. Flatten all documents into a union DataFrame
3. Infer column types from the full dataset
4. `CREATE TABLE` with fixed + dynamic columns
5. Batch-INSERT all rows

### Incremental Load
Triggered when the target table already has data.

1. `SELECT MAX(updated_at)` from MySQL as the watermark
2. Query MongoDB: `{ updated_at: { $gt: watermark } }`
3. For each returned document, apply the correct mutation case below

---

## Flattening Rules

| MongoDB value   | Transformation                                    |
|-----------------|---------------------------------------------------|
| `dict`          | Flatten inline — keys joined with `_`             |
| `list`          | Explode — one row per element                     |
| Multiple lists  | Cartesian cross-join into one flat table          |
| Nested list     | Recursive explode at all levels                   |
| `ObjectId`      | `str(val)` → `VARCHAR(255)`                       |
| `bool`          | `int(val)` → `TINYINT(1)`                         |
| `int`           | → `BIGINT`                                        |
| `float`         | → `DOUBLE`                                        |
| `datetime`      | timezone stripped → `DATETIME`                    |
| ISO 8601 string | parsed → `DATETIME` (8 format patterns supported) |
| Remaining nested| `json.dumps()` → `TEXT`                           |

---

## Synthetic PK

Every MySQL row gets a `synthetic_pk` that uniquely identifies it across re-insert cycles.

- No arrays: `{_id}__scalar`
- With arrays: `{_id}__{field1}:{idx1}__{field2}:{idx2}...` (fields sorted alphabetically)

Array index position is the identity of an item. Example:
```
abc123__orders:0__orders_items:1__tags:0
```

---

## MySQL Table Structure

Every migrated table always has these fixed columns:

| Column         | Type            | Purpose                                        |
|----------------|-----------------|------------------------------------------------|
| `id`           | INT AUTO_INC PK | Surrogate key — survives soft-delete cycles    |
| `synthetic_pk` | VARCHAR(768)    | Stable row identity (indexed)                  |
| `_id`          | VARCHAR(255)    | Original MongoDB document id (indexed)         |
| `is_deleted`   | TINYINT(1)      | Soft-delete flag: 0 = active, 1 = deleted      |
| `updated_at`   | DATETIME        | Incremental watermark (indexed)                |
| *(dynamic)*    | inferred        | All flattened document fields                  |

---

## The 7 Incremental Mutation Cases

| # | What changed in MongoDB             | What happens in MySQL                             |
|---|-------------------------------------|---------------------------------------------------|
| 1 | New document inserted               | INSERT all exploded rows                          |
| 2 | New scalar key added                | `ALTER TABLE ADD COLUMN`, backfill NULLs, UPDATE |
| 3 | New element added to an array       | INSERT row(s) for the new synthetic_pk(s)         |
| 4 | Scalar value changed                | UPDATE all rows for that `_id`                    |
| 5 | Array element value changed         | UPDATE that specific synthetic_pk row             |
| 6 | Scalar key removed                  | Soft-delete all rows, re-INSERT with NULL         |
| 7 | Array element removed               | Soft-delete that specific synthetic_pk row        |

**Case 6 detection:** if a column that held non-NULL values for this `_id` in MySQL is now NULL or absent across all incoming rows, it is treated as a scalar deletion.

**Case 7 detection:** any `synthetic_pk` present in active MySQL rows but absent in the new flattened rows is treated as a deleted array element.

---

## Soft Deletes

Rows are never physically removed. `is_deleted = 1` marks a row as deleted. All active-row queries filter on `is_deleted = 0`. Re-inserted rows get new `id` values, preserving the full audit trail.

---

## datetime Handling

`updated_at` (and all datetime fields) can be stored in MongoDB as either native BSON dates or ISO 8601 strings. The pipeline detects which format is used per collection and handles the watermark comparison accordingly — no manual configuration needed.

---

## Schema Evolution

When a document arrives with a field that has no MySQL column yet:

1. `ALTER TABLE ... ADD COLUMN` is executed
2. MySQL automatically sets all existing rows to `NULL` for the new column
3. The incoming document's rows are then processed normally

---

## Extending

- **Exclude a collection:** add its name to `EXCLUDE_COLLECTIONS` in `config.py`
- **Custom type overrides:** edit `_TYPE_MAP` in `modules/transformer.py`
- **Larger insert batches:** increase `INSERT_BATCH_SIZE` in `config.py`
- **Schedule it:** wrap `from modules.pipeline import run; run()` in a cron job or Airflow DAG