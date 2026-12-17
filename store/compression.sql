SELECT add_compression_policy('events', INTERVAL '7 days', if_not_exists => TRUE);

-- or force-compress now instead of waiting for the job:
-- SELECT compress_chunk(c) FROM show_chunks('events', older_than => INTERVAL '7 days') c;