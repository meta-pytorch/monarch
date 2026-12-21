Call `job.enable_telemetry()` before `job.state()` or `monarch apply`.

```bash
monarch query 'SHOW TABLES'
monarch query 'DESCRIBE actors'
monarch query --format jsonl 'SELECT * FROM actor_failures LIMIT 10'
monarch profile --time 10s
```

Results load into memory. Use `LIMIT` or aggregates.
For saved data, pass `monarch query --dir "$PERSIST_DIR/$APPLY_ID" 'SHOW TABLES'`.
