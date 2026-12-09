"""Load VK groups into the three repository PostgreSQL layers."""

import argparse
import hashlib
import os
import re
import unicodedata
from collections import Counter
from pathlib import Path

import psycopg
from dotenv import dotenv_values
from openpyxl import load_workbook
from sklearn.model_selection import StratifiedGroupKFold

ROOT = Path(__file__).resolve().parents[3]
RAW_DIR = ROOT / "data/raw/vk_groups_dataset"
SOURCE = RAW_DIR / "vk_groups_dataset.xlsx"
SEED = 2026
HEADERS = ("ID_группы", "Название", "ID_города", "Город", "Описание", "Признак")
TOKEN = re.compile(r"[^\W_]+", re.UNICODE)
LATIN = re.compile(r"[a-z]")
# Get data.ipynb, groups.search. Include both classes and terms from unrun queries.
QUERY_PREFIXES = (
    "достав", "пицц", "суш", "бургер", "ролл", "обед", "шашлык", "пирог",
    "кулинар", "кейтер", "pizz", "sushi", "burger", "roll", "deliver", "cater", "food",
    "новост", "юмор", "мем", "фотограф", "фото", "спорт", "книг", "книж", "фильм",
    "музык", "путешеств", "искусств", "news", "humor", "humour", "meme", "photo",
    "sport", "book", "film", "movie", "music", "travel",
)
QUERY_EXACT = frozenset({"еда", "еды", "еду", "едой", "еде", "дом", "дома", "на", "art"})
DELIVERY_TITLE_WORDS = frozenset(
    {"доставка", "еды", "пицца", "суши", "бургеры", "роллы", "еда", "дом", "обедов"}
)


def connect():
    settings = dotenv_values(ROOT / ".env") | os.environ
    return psycopg.connect(
        host=settings.get("POSTGRES_HOST") or "127.0.0.1",
        port=settings.get("POSTGRES_PORT") or "5434",
        dbname=settings.get("POSTGRES_DB"),
        user=settings.get("POSTGRES_USER"),
        password=settings.get("POSTGRES_PASSWORD"),
    )


def read_source(path):
    workbook = load_workbook(path, read_only=True, data_only=True)
    try:
        records = iter(workbook["Sheet1"].values)
        if next(records, None) != HEADERS:
            raise ValueError(f"Unexpected columns in {path.name}")
        raw = []
        for number, row in enumerate(records, start=2):
            vk_group_id, _, city_id, _, _, y = row
            if type(vk_group_id) is not int or type(y) is not int or y not in (0, 1):
                raise ValueError(f"Invalid ID or label at source row {number}")
            if city_id is not None and type(city_id) is not int:
                raise ValueError(f"Invalid city ID at source row {number}")
            raw.append((number, *row))
        if not raw:
            raise ValueError(f"No data in {path.name}")
        return raw
    finally:
        workbook.close()


def tokens(text):
    text = unicodedata.normalize("NFKC", text).casefold().replace("ё", "е")
    return TOKEN.findall(text)


def is_query_word(word):
    return word in QUERY_EXACT or word.startswith(QUERY_PREFIXES)


def prepare_layers(raw):
    first_by_id = {}
    labels_by_id = {}
    counts_by_id = Counter()
    for _, vk_group_id, title, _, _, description, y in raw:
        counts_by_id[vk_group_id] += 1
        labels_by_id.setdefault(vk_group_id, set()).add(y)
        first_by_id.setdefault(vk_group_id, (title or "", description or "", y))

    normalized = {
        key: " ".join(tokens(f"{title} {description}"))
        for key, (title, description, _) in first_by_id.items()
    }
    text_counts = Counter(normalized.values())
    cleaned = []
    features = []
    for key, (title, description, y) in first_by_id.items():
        text = normalized[key]
        missing = not description.strip()
        clean_title = [word for word in tokens(title) if not is_query_word(word)]
        clean_description = [
            word for word in tokens(description) if not is_query_word(word)
        ]
        clean_words = clean_title + clean_description
        masked = " ".join(clean_words)
        group_key = masked or f"\0{key}"
        group_hash = hashlib.sha256(group_key.encode("utf-8")).hexdigest()
        alphabetic = sum(char.isalpha() for char in masked)
        latin_ratio = len(LATIN.findall(masked)) / alphabetic if alphabetic else 0.0
        features.append((
            key, masked, len(masked), len(clean_words), not missing,
            len(" ".join(clean_description)), latin_ratio, y, group_hash,
        ))
        cleaned.append((
            key, title, description, missing, text, masked, counts_by_id[key] - 1,
            len(labels_by_id[key]) > 1, text_counts[text] > 1, y,
        ))

    labels = [row[-2] for row in features]
    groups = [row[-1] for row in features]
    splitter = StratifiedGroupKFold(n_splits=5, shuffle=True, random_state=SEED)
    for train, test in splitter.split(groups, labels, groups):
        test_share = len(test) / len(features)
        train_y1 = sum(labels[index] for index in train) / len(train)
        test_y1 = sum(labels[index] for index in test) / len(test)
        if 0.19 <= test_share <= 0.21 and abs(train_y1 - test_y1) <= 0.01:
            test_groups = {groups[index] for index in test}
            split_features = [
                (*row, "test" if row[-1] in test_groups else "train") for row in features
            ]
            return cleaned, split_features
    raise ValueError("No fold meets the holdout size and class balance requirements")


def load(raw, cleaned, features):
    with connect() as connection, connection.cursor() as cursor:
        cursor.execute((ROOT / "sql/vk_groups/schema.sql").read_text(encoding="utf-8"))
        cursor.execute(
            "LOCK TABLE raw.vk_groups, cleaned.vk_groups, features.vk_groups_features "
            "IN SHARE ROW EXCLUSIVE MODE"
        )
        cursor.execute(
            "DELETE FROM features.vk_groups_features;"
            "DELETE FROM cleaned.vk_groups;"
            "DELETE FROM raw.vk_groups"
        )
        with cursor.copy(
            "COPY raw.vk_groups (source_row, vk_group_id, title, city_id, city, description, y) "
            "FROM STDIN"
        ) as copy:
            for row in raw:
                copy.write_row(row)
        with cursor.copy(
            "COPY cleaned.vk_groups (vk_group_id, title, description, description_missing, "
            "normalized_text, text_without_queries, duplicate_id_count, id_label_conflict, "
            "duplicate_normalized_text, y) FROM STDIN"
        ) as copy:
            for row in cleaned:
                copy.write_row(row)
        with cursor.copy(
            "COPY features.vk_groups_features (vk_group_id, text_without_queries, "
            "text_length, word_count, has_description, description_length, latin_letter_ratio, "
            "y, group_hash, split) FROM STDIN"
        ) as copy:
            for row in features:
                copy.write_row(row)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=SOURCE)
    args = parser.parse_args()
    raw = read_source(args.source)
    cleaned, features = prepare_layers(raw)
    load(raw, cleaned, features)
    print(f"raw={len(raw)} cleaned={len(cleaned)} features={len(features)}")
    print(dict(sorted(Counter((row[-1], row[-3]) for row in features).items())))


if __name__ == "__main__":
    main()
