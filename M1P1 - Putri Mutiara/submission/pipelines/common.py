"""Shared helpers for the local, reproducible retail analytics pipeline."""
from __future__ import annotations
import csv, hashlib, json, os, uuid
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any
from shared.db import connect, PROJECT_ROOT, apply_sql_file

RAW_ROOT = PROJECT_ROOT / 'data' / 'raw'
SCHEMA_ROOT = PROJECT_ROOT / 'database' / 'schemas'
EXPECTED_FILES = [
 'operational/customers.json','operational/customer_profiles.json','operational/customer_addresses.json',
 'operational/products.json','operational/product_categories.json','operational/stores.json',
 'operational/sales_channels.json','operational/promotions.json','operational/orders.json',
 'operational/order_items.json','operational/order_promotions.json','events/payment_events.json',
 'events/refund_events.json','events/return_events.json','events/support_events.json','events/web_events.json',
 'inventory/inventory_snapshots.csv','reference/campaign_spend.csv','reference/city_reference.json']

def sha256_bytes(data: bytes) -> str: return hashlib.sha256(data).hexdigest()
def canonical_hash(row: Any) -> str: return sha256_bytes(json.dumps(row,sort_keys=True,separators=(',',':'),default=str).encode())
def parse_ts(value: Any):
    if not value: return None
    try:
        dt=datetime.fromisoformat(str(value).replace('Z','+00:00'))
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    except (ValueError,TypeError): return None

def load_rows(path: Path) -> list[dict[str,Any]]:
    if path.suffix.lower()=='.csv':
        with path.open(encoding='utf-8-sig',newline='') as f: return list(csv.DictReader(f))
    data=json.loads(path.read_text(encoding='utf-8'))
    if not isinstance(data,list): raise ValueError(f'{path}: root JSON must be an array')
    return data

# Source contract. No separate contract document ships with the project, so this
# mirrors the columns present in the raw snapshot. Types: str, int, decimal, ts, date.
# A trailing '?' marks a nullable column.
_EVENT = {'event_id':'str','event_type':'str','occurred_at_utc':'ts','ingested_at_utc':'ts'}
_VALIDITY = {'valid_from_utc':'ts','valid_to_utc':'ts'}
SOURCE_CONTRACT = {
 'customers':{'customer_id':'str','created_at_utc':'ts','city_id':'str','customer_segment':'str'},
 'customer_profiles':{'source_row_id':'str','customer_id':'str','city_id':'str','customer_segment':'str',**_VALIDITY},
 'customer_addresses':{'source_row_id':'str','address_id':'str','customer_id':'str','city_id':'str',**_VALIDITY},
 'products':{'product_id':'str','product_name':'str','sku':'str','unit_price':'decimal'},
 'product_categories':{'source_row_id':'str','product_id':'str','category_id':'str','category_name':'str',**_VALIDITY},
 'stores':{'store_id':'str','store_name':'str','city_id':'str','location_type':'str'},
 'sales_channels':{'channel_id':'str','channel_name':'str'},
 'promotions':{'promotion_id':'str','promotion_code':'str','promotion_type':'str','discount_rate':'decimal','start_date':'date','end_date':'date'},
 'orders':{'order_id':'str','customer_id':'str','ordered_at_utc':'ts','updated_at_utc':'ts','status':'str','sales_channel':'str','shipping_revenue':'decimal','store_id':'str?'},
 'order_items':{'order_item_id':'str','order_id':'str','product_id':'str','quantity':'int','unit_price':'decimal','item_discount_amount':'decimal'},
 'order_promotions':{'source_row_id':'str','order_id':'str','promotion_id':'str','discount_amount':'decimal'},
 'payment_events':{**_EVENT,'payload.order_id':'str','payload.payment_id':'str','payload.amount':'decimal'},
 'refund_events':{**_EVENT,'payload.order_id':'str','payload.refund_id':'str','payload.amount':'decimal'},
 'return_events':{**_EVENT,'payload.order_id':'str','payload.return_id':'str'},
 'support_events':{**_EVENT,'payload.order_id':'str','payload.customer_id':'str','payload.ticket_id':'str'},
 'web_events':{**_EVENT,'payload.order_id':'str','payload.customer_id':'str','payload.session_id':'str','payload.channel':'str','payload.campaign_id':'str?'},
 'inventory_snapshots':{'product_id':'str','location_id':'str','snapshot_date':'date','available_quantity':'int','reserved_quantity':'int','unit_cost':'decimal'},
 'campaign_spend':{'spend_date':'date','campaign_id':'str','channel':'str','spend_amount':'decimal'},
 'city_reference':{'city_id':'str','city_name':'str','country':'str'},
}

def dataset_name(rel: str) -> str: return rel.rsplit('/',1)[-1].rsplit('.',1)[0]

def _columns(row: dict) -> set:
    cols=set(row)
    payload=row.get('payload')
    if isinstance(payload,dict): cols|={f'payload.{k}' for k in payload}
    return cols

def _structure_errors(rel: str, rows: list) -> list[str]:
    """File-level structure only; bad values in single rows are rejected in Silver."""
    if not rows: return [f'{rel}: empty dataset']
    if any(not isinstance(r,dict) for r in rows): return [f'{rel}: non-object row']
    # csv.DictReader stores surplus fields under key None and fills short rows with None.
    if rel.endswith('.csv'):
        bad=[i for i,r in enumerate(rows,1) if None in r or any(v is None for v in r.values())]
        if bad: return [f'{rel}: column count mismatch at data rows {bad[:5]}']
    present=set()
    for r in rows: present|=_columns(r)
    absent=sorted(set(SOURCE_CONTRACT[dataset_name(rel)])-present)
    return [f'{rel}: missing required columns {absent}'] if absent else []

def validate_raw(root: Path=RAW_ROOT) -> dict:
    """Validate the raw snapshot structurally before anything is loaded.

    There is no manifest.json: the raw data is not stored with a manifest in Drive (confirmed by the
    mentor), so nothing is generated or checked against one. Integrity evidence is instead computed
    from the files themselves (size, sha256, record_count) and returned for the run log. Files in the
    raw folder that are not part of the contract are reported in ``unexpected_files`` but never loaded.
    """
    root=Path(root)
    missing=[]; unreadable=[]; invalid=[]; files=[]
    for rel in EXPECTED_FILES:
        p=root/rel
        if not p.is_file(): missing.append(rel); continue
        try:
            rows=load_rows(p); raw=p.read_bytes()
        except Exception as exc: unreadable.append(f'{rel}: {exc}'); continue
        invalid.extend(_structure_errors(rel,rows))
        files.append({'path':rel,'size_bytes':len(raw),'sha256':sha256_bytes(raw),'record_count':len(rows)})
    if missing or unreadable or invalid:
        raise RuntimeError('Raw validation failed: '+json.dumps({'missing':missing,'unreadable':unreadable,'invalid':invalid}))
    expected=set(EXPECTED_FILES)
    unexpected=sorted(str(p.relative_to(root)).replace(os.sep,'/') for p in root.rglob('*')
                      if p.is_file() and p.suffix.lower() in {'.json','.csv'} and str(p.relative_to(root)).replace(os.sep,'/') not in expected)
    return {'files':len(files),'records':sum(f['record_count'] for f in files),'inventory':files,'unexpected_files':unexpected}

def initialize_schemas(conn):
    for name in ('ops.sql','bronze.sql','silver.sql','gold.sql'):
        apply_sql_file(conn,SCHEMA_ROOT/name)

def start_run(conn, run_id: str, input_path: str, airflow_dag_id: str|None=None, airflow_run_id: str|None=None):
    conn.execute("""INSERT INTO ops.pipeline_runs(run_id,input_path,status,airflow_dag_id,airflow_run_id) VALUES (%s,%s,'RUNNING',%s,%s)
      ON CONFLICT(run_id) DO UPDATE SET status='RUNNING',finished_at=NULL,error=NULL,
        airflow_dag_id=COALESCE(EXCLUDED.airflow_dag_id,ops.pipeline_runs.airflow_dag_id),
        airflow_run_id=COALESCE(EXCLUDED.airflow_run_id,ops.pipeline_runs.airflow_run_id)""",(run_id,input_path,airflow_dag_id,airflow_run_id))

def begin_task(conn, run_id: str, name: str):
    """Open a RUNNING task row so the stage in progress is visible (and survives a rollback when committed)."""
    # An attempt that never recorded a result (killed worker) must not stay RUNNING forever.
    conn.execute("UPDATE ops.pipeline_tasks SET finished_at=now(),status='FAILED',error='Attempt ended without a recorded result' WHERE run_id=%s AND task_name=%s AND status='RUNNING'",(run_id,name))
    conn.execute("INSERT INTO ops.pipeline_tasks(run_id,task_name,status) VALUES (%s,%s,'RUNNING')",(run_id,name))
    # A retried or resumed stage means the run is active again; earlier failures stay in their task rows.
    conn.execute("UPDATE ops.pipeline_runs SET status='RUNNING',finished_at=NULL,error=NULL,current_stage=%s WHERE run_id=%s",(name,run_id))

def finish_run(conn, run_id: str, status: str, error: str|None=None):
    conn.execute('UPDATE ops.pipeline_runs SET finished_at=now(),status=%s,error=%s WHERE run_id=%s',(status,error,run_id))
    # Copy Silver record counts onto the run; stays 0 when Silver did not complete.
    for column in ('records_read','records_accepted','records_rejected'):
        conn.execute(f"""UPDATE ops.pipeline_runs SET {column}=COALESCE((SELECT {column} FROM ops.pipeline_tasks
          WHERE run_id=%s AND task_name='build_silver' AND status='SUCCESS' ORDER BY task_id DESC LIMIT 1),0) WHERE run_id=%s""",(run_id,run_id))

def record_failure(conn, run_id: str, task_name: str, exc: Exception):
    """Persist a task failure after the caller has rolled back its transaction."""
    message=str(exc)[:4000]
    # The run row may not exist yet (failure before start_run); a missing row must not hide the failure.
    conn.execute("INSERT INTO ops.pipeline_runs(run_id,input_path,status) VALUES (%s,'unknown','RUNNING') ON CONFLICT(run_id) DO NOTHING",(run_id,))
    task_record(conn,run_id,task_name,'FAILED',error=message)
    conn.execute('UPDATE ops.pipeline_runs SET current_stage=%s WHERE run_id=%s',(task_name,run_id))
    finish_run(conn,run_id,'FAILED',message)

def task_record(conn, run_id, name, status, read=0, accepted=0, rejected=0, error=None):
    """Close the RUNNING row opened by begin_task; insert a finished row when none is open."""
    closed=conn.execute("""UPDATE ops.pipeline_tasks SET finished_at=now(),status=%s,records_read=%s,records_accepted=%s,records_rejected=%s,error=%s
      WHERE task_id=(SELECT task_id FROM ops.pipeline_tasks WHERE run_id=%s AND task_name=%s AND status='RUNNING' ORDER BY task_id DESC LIMIT 1)
      RETURNING task_id""",(status,read,accepted,rejected,error,run_id,name)).fetchall()
    if not closed:
        conn.execute('INSERT INTO ops.pipeline_tasks(run_id,task_name,finished_at,status,records_read,records_accepted,records_rejected,error) VALUES (%s,%s,now(),%s,%s,%s,%s,%s)',(run_id,name,status,read,accepted,rejected,error))

def require_quality_gate(conn, run_id: str):
    """Gold may only be built from a Silver snapshot that this run's quality gate has passed."""
    ok=conn.execute("""SELECT EXISTS(SELECT 1 FROM ops.pipeline_tasks g WHERE g.run_id=%s AND g.task_name='quality_gate' AND g.status='SUCCESS'
      AND g.finished_at >= COALESCE((SELECT max(s.finished_at) FROM ops.pipeline_tasks s WHERE s.run_id=%s AND s.task_name='build_silver' AND s.status='SUCCESS'),'-infinity'::timestamptz))""",(run_id,run_id)).fetchone()[0]
    if not ok: raise RuntimeError('Gold build refused: quality_gate has not passed for the current Silver snapshot of this run')

def record_check(conn, run_id, layer, name, passed, observed=None, expected=None, details=None):
    conn.execute('INSERT INTO ops.quality_checks(run_id,layer,check_name,passed,observed_value,expected_value,details) VALUES (%s,%s,%s,%s,%s,%s,%s::jsonb)',(run_id,layer,name,passed,None if observed is None else str(observed),None if expected is None else str(expected),json.dumps(details or {})))

def new_run_id(): return str(uuid.uuid4())