INSERT INTO sample_input (label, amount)
SELECT label, amount
FROM (
    SELECT
        concat('item-', leftPad(toString(number + 1), 4, '0')) AS label,
        toString(number + 1) AS amount
    FROM numbers(1000)
)
WHERE label NOT IN (SELECT label FROM sample_input)
