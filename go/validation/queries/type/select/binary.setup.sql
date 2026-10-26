CREATE TABLE test_binary (
    idx INTEGER,
    res BINARY
);

INSERT INTO test_binary (idx, res) VALUES
    (1, X'e38193e38293e381abe381a1e381afe38081e4b896e7958cefbc81'),
    (2, X'00'),
    (3, X'deadbeef'),
    (4, X''),
    (5, NULL);
