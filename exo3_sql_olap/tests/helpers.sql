-- Session helpers shared by the test files. run_tests.sh sends this file before each of them.
-- Every passed check adds one row to test_check, which each file counts in its last line.

CREATE TEMPORARY TABLE test_check (label text NOT NULL);

CREATE FUNCTION pg_temp.assert_true(label text, condition boolean)
RETURNS void
LANGUAGE plpgsql
AS $$
BEGIN
    IF condition IS NOT TRUE THEN
        RAISE EXCEPTION 'check failed: %', label;
    END IF;
    INSERT INTO test_check VALUES (label);
END;
$$;

-- Compares two queries as multisets and reports the rows that differ.
CREATE FUNCTION pg_temp.assert_same_rows(label text, expected_rows text, actual_rows text)
RETURNS void
LANGUAGE plpgsql
AS $$
DECLARE
    missing text;
    unexpected text;
BEGIN
    EXECUTE format(
        'SELECT string_agg(difference::text, '', '') FROM ((%s) EXCEPT ALL (%s)) AS difference',
        expected_rows, actual_rows
    ) INTO missing;
    EXECUTE format(
        'SELECT string_agg(difference::text, '', '') FROM ((%s) EXCEPT ALL (%s)) AS difference',
        actual_rows, expected_rows
    ) INTO unexpected;
    IF missing IS NOT NULL OR unexpected IS NOT NULL THEN
        RAISE EXCEPTION 'check failed: %. Missing: %. Unexpected: %', label, missing, unexpected;
    END IF;
    INSERT INTO test_check VALUES (label);
END;
$$;

-- Runs a statement that must fail with the given SQLSTATE. The expected name is the violated
-- constraint for check, foreign key, and unique violations, the column for a NOT NULL
-- violation, and NULL when the error names neither. Other errors are not caught.
CREATE FUNCTION pg_temp.expect_rejected(
    label text,
    statement text,
    expected_state text,
    expected_name text
)
RETURNS void
LANGUAGE plpgsql
AS $$
DECLARE
    actual_state text;
    actual_constraint text;
    actual_column text;
    actual_name text;
BEGIN
    BEGIN
        EXECUTE statement;
    EXCEPTION
        WHEN integrity_constraint_violation OR generated_always THEN
            GET STACKED DIAGNOSTICS
                actual_state = RETURNED_SQLSTATE,
                actual_constraint = CONSTRAINT_NAME,
                actual_column = COLUMN_NAME;
            actual_name := CASE
                WHEN actual_state = '23502' THEN actual_column
                ELSE nullif(actual_constraint, '')
            END;
            IF actual_state <> expected_state OR actual_name IS DISTINCT FROM expected_name THEN
                RAISE EXCEPTION 'check failed: %. Rejected with % %, expected % %',
                    label, actual_state, actual_name, expected_state, expected_name;
            END IF;
            INSERT INTO test_check VALUES (label);
            RETURN;
    END;
    RAISE EXCEPTION 'check failed: %. Accepted, expected % %', label, expected_state, expected_name;
END;
$$;
