"""Immutable raw source ingestion into PostgreSQL Bronze."""
from __future__ import annotations
import json
from pathlib import Path
from pipelines.common import RAW_ROOT, EXPECTED_FILES, load_rows, canonical_hash, task_record

def build_bronze(conn, run_id: str, raw_root: Path=RAW_ROOT) -> dict:
    read=0; inserted=0
    for rel in EXPECTED_FILES:
        rows=load_rows(Path(raw_root)/rel)
        for index,row in enumerate(rows,1):
            read+=1
            source_id=row.get('source_row_id') or row.get('event_id') or row.get('order_id') or row.get('product_id') or row.get('customer_id')
            checksum=canonical_hash(row)
            # xmax = 0 only for a newly inserted row; a rerun just refreshes last_seen_run_id.
            is_new=conn.execute('''INSERT INTO bronze.source_records
              (source_file,source_row_number,source_record_id,payload,payload_checksum,ingestion_run_id,last_seen_run_id)
              VALUES (%s,%s,%s,%s::jsonb,%s,%s,%s)
              ON CONFLICT(source_file,source_row_number,payload_checksum) DO UPDATE SET last_seen_run_id=EXCLUDED.last_seen_run_id
              RETURNING (xmax = 0)''',
              (rel,index,str(source_id) if source_id is not None else None,json.dumps(row),checksum,run_id,run_id)).fetchone()[0]
            inserted+=1 if is_new else 0
    task_record(conn,run_id,'load_bronze','SUCCESS',read,read,0)
    return {'records_read':read,'records_inserted':inserted,'records_already_present':read-inserted}