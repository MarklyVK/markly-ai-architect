CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS cleaned;
CREATE SCHEMA IF NOT EXISTS features;

CREATE TABLE IF NOT EXISTS raw.vk_groups (
    source_row integer PRIMARY KEY,
    vk_group_id bigint NOT NULL,
    title text,
    city_id bigint,
    city text,
    description text,
    y smallint NOT NULL CHECK (y IN (0, 1))
);

CREATE TABLE IF NOT EXISTS cleaned.vk_groups (
    vk_group_id bigint PRIMARY KEY,
    title text NOT NULL,
    description text NOT NULL,
    description_missing boolean NOT NULL,
    normalized_text text NOT NULL,
    text_without_queries text NOT NULL,
    duplicate_id_count integer NOT NULL CHECK (duplicate_id_count >= 0),
    id_label_conflict boolean NOT NULL,
    duplicate_normalized_text boolean NOT NULL,
    y smallint NOT NULL CHECK (y IN (0, 1))
);

CREATE TABLE IF NOT EXISTS features.vk_groups_features (
    vk_group_id bigint PRIMARY KEY,
    text_without_queries text NOT NULL,
    text_length integer NOT NULL CHECK (text_length >= 0),
    word_count integer NOT NULL CHECK (word_count >= 0),
    has_description boolean NOT NULL,
    description_length integer NOT NULL CHECK (description_length >= 0),
    latin_letter_ratio double precision NOT NULL CHECK (latin_letter_ratio BETWEEN 0 AND 1),
    y smallint NOT NULL CHECK (y IN (0, 1)),
    group_hash text NOT NULL CHECK (length(group_hash) = 64),
    split text NOT NULL CHECK (split IN ('train', 'test'))
);
