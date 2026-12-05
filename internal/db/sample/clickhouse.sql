CREATE TABLE IF NOT EXISTS sample_input (
    label String,
    amount String
)
ENGINE = MergeTree
ORDER BY label
