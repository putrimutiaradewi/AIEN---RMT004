"""Typed/normalized Silver projection with deterministic dedup and rejects.

Transformation decisions
- silver.records keeps every accepted record with its Bronze lineage. From it, 19 physical typed tables
  (silver.orders, silver.order_items, silver.payment_events, ...; see database/schemas/silver.sql) are filled
  by silver.refresh_typed_tables() in the same transaction. They carry real column types (timestamptz,
  numeric, integer, date), primary keys, foreign keys, a quantity check and the Bronze lineage columns, so
  PostgreSQL itself enforces uniqueness and referential integrity on top of the rejection rules below.
- Duplicates: latest updated_at/ingested_at wins, content hash breaks ties; losers go to
  silver.rejected_records as DUPLICATE.
- Business rule: a refund event for an order that has no accepted PAYMENT_CAPTURED event is rejected
  (REFUND_WITHOUT_CAPTURED_PAYMENT). Money cannot be returned for an order that was never paid, so such
  refunds must not turn a cancelled/unpaid order into negative revenue. The raw event stays in Bronze and
  in silver.rejected_records as evidence.
"""
from __future__ import annotations
import json
from datetime import date
from decimal import Decimal, InvalidOperation
from pipelines.common import SOURCE_CONTRACT, dataset_name, task_record, parse_ts, canonical_hash, record_check

KEY_FIELDS={'customers':'customer_id','customer_profiles':'source_row_id','customer_addresses':'source_row_id','products':'product_id','product_categories':'source_row_id','stores':'store_id','sales_channels':'channel_id','promotions':'promotion_id','orders':'order_id','order_items':'order_item_id','payment_events':'event_id','refund_events':'event_id','return_events':'event_id','support_events':'event_id','web_events':'event_id','city_reference':'city_id'}
COMPOSITE_KEYS={'inventory_snapshots':('product_id','location_id','snapshot_date'),'campaign_spend':('spend_date','channel','campaign_id'),'order_promotions':('order_id','promotion_id')}
TIME_FIELDS={'occurred_at_utc','ingested_at_utc','ordered_at_utc','updated_at_utc','created_at_utc','valid_from_utc','valid_to_utc'}
UPPER_FIELDS={'status','event_type','sales_channel','channel','channel_id','payment_status','order_status'}
# Parents are validated first so children only reference accepted records.
LOAD_ORDER={'customers':0,'products':0,'promotions':0,'orders':1,'refund_events':3}  # refunds last: payments must be known first

def _normalize(row):
    out={}
    for key,value in row.items():
        if isinstance(value,dict): value=_normalize(value)
        elif isinstance(value,str):
            value=value.strip() or None
            if value and key.lower() in UPPER_FIELDS: value=value.upper()
            if value and key in TIME_FIELDS:
                parsed=parse_ts(value)
                # Unparseable values stay as-is so validation can reject them.
                if parsed: value=parsed.isoformat().replace('+00:00','Z')
        out[key]=value
    return out

def _convert(value,kind):
    """Return the typed JSON value, or raise ValueError."""
    if kind=='str':
        if isinstance(value,(dict,list)): raise ValueError
        return str(value)
    if kind=='ts':
        if not parse_ts(value): raise ValueError
        return value
    if kind=='date': return date.fromisoformat(str(value)).isoformat()
    if isinstance(value,bool): raise ValueError
    try: number=Decimal(str(value))
    except InvalidOperation: raise ValueError from None
    if not number.is_finite(): raise ValueError
    if kind=='int':
        if number!=number.to_integral_value(): raise ValueError
        return int(number)
    return float(number)

def _apply_contract(dataset,row):
    """Type-convert row in place; return a rejection tuple or None."""
    codes={'int':'INVALID_INTEGER','decimal':'INVALID_NUMERIC','ts':'INVALID_TIMESTAMP','date':'INVALID_DATE','str':'INVALID_TEXT'}
    for path,spec in SOURCE_CONTRACT[dataset].items():
        target=row; field=path
        if path.startswith('payload.'):
            target=row.get('payload'); field=path.split('.',1)[1]
            if not isinstance(target,dict): return ('INVALID_PAYLOAD','payload harus berupa object')
        kind=spec.rstrip('?'); value=target.get(field)
        if value is None:
            if spec.endswith('?'): continue
            return ('MISSING_REQUIRED',f'{path} wajib diisi')
        try: target[field]=_convert(value,kind)
        except ValueError: return (codes[kind],f'{path} bukan {kind} yang valid')
    return None

def _key(dataset,row,source_row):
    if dataset in COMPOSITE_KEYS: return '|'.join(str(row.get(k,'')) for k in COMPOSITE_KEYS[dataset])
    value=row.get(KEY_FIELDS.get(dataset,''))
    return str(value or row.get('source_row_id') or f'{dataset}:{source_row}')

def _reason(dataset,row,known):
    reason=_apply_contract(dataset,row)
    if reason: return reason
    if dataset=='order_items' and row['quantity']<0: return ('NEGATIVE_QUANTITY','Quantity tidak boleh negatif')
    refs=row.get('payload') if dataset.endswith('_events') else row
    if dataset in {'orders','customer_profiles','customer_addresses'} or dataset in {'support_events','web_events'}:
        if refs['customer_id'] not in known['customers']: return ('MISSING_CUSTOMER','Customer reference tidak ditemukan')
    if dataset in {'order_items','order_promotions'} or dataset.endswith('_events'):
        if refs['order_id'] not in known['orders']: return ('MISSING_ORDER','Order reference tidak ditemukan')
    if dataset in {'order_items','product_categories','inventory_snapshots'}:
        if refs['product_id'] not in known['products']: return ('MISSING_PRODUCT','Product reference tidak ditemukan')
    if dataset=='order_promotions' and refs['promotion_id'] not in known['promotions']:
        return ('MISSING_PROMOTION','Promotion reference tidak ditemukan')
    if dataset=='refund_events' and refs['order_id'] not in known['captured_orders']:
        return ('REFUND_WITHOUT_CAPTURED_PAYMENT','Refund untuk order tanpa payment captured')
    return None

def build_silver(conn, run_id: str) -> dict:
    # Only the snapshot loaded by this run; older Bronze versions remain as evidence.
    raw=conn.execute('SELECT bronze_id,source_file,source_row_number,source_record_id,payload::text FROM bronze.source_records WHERE last_seen_run_id=%s ORDER BY source_file,source_row_number',(run_id,)).fetchall()
    rows=[]
    for bid,source_file,rownum,source_id,payload in raw:
        item=json.loads(payload) if isinstance(payload,str) else payload
        rows.append((dataset_name(source_file),source_file,rownum,source_id,bid,item))
    rows.sort(key=lambda r:LOAD_ORDER.get(r[0],2))
    known={'customers':set(),'products':set(),'orders':set(),'promotions':set(),'captured_orders':set()}
    winners={}; rejects=[]
    for dataset,source_file,rownum,source_id,bid,original in rows:
        row=_normalize(original)
        reason=_reason(dataset,row,known)
        if reason:
            rejects.append((dataset,source_file,rownum,source_id,reason[0],reason[1],original)); continue
        key=_key(dataset,row,rownum)
        if dataset in known: known[dataset].add(key)
        if dataset=='payment_events' and row.get('event_type')=='PAYMENT_CAPTURED': known['captured_orders'].add(row['payload']['order_id'])
        # Latest version wins; the content hash breaks ties deterministically.
        version=(str(row.get('updated_at_utc') or row.get('ingested_at_utc') or row.get('valid_from_utc') or ''),canonical_hash(row))
        candidate=(version,dataset,source_file,rownum,source_id,bid,row,key,original)
        current=winners.get((dataset,key))
        if current is None: winners[(dataset,key)]=candidate; continue
        loser=candidate
        if version>current[0]: winners[(dataset,key)]=candidate; loser=current
        rejects.append((loser[1],loser[2],loser[3],loser[4],'DUPLICATE',f'Duplikat business key {key}',loser[8]))
    # Silver is fully derived from Bronze, so rebuild it to drop stale winners and rejects.
    conn.execute('TRUNCATE silver.records,silver.rejected_records')
    for dataset,source_file,rownum,source_id,code,reason,original in rejects:
        conn.execute('''INSERT INTO silver.rejected_records(dataset,source_file,source_row_number,source_record_id,reason_code,reason,payload,pipeline_run_id)
          VALUES (%s,%s,%s,%s,%s,%s,%s::jsonb,%s)''',(dataset,source_file,rownum,source_id,code,reason,json.dumps(original),run_id))
    for version,dataset,source_file,rownum,source_id,bid,row,key,_ in winners.values():
        occurred=None
        for field in ('occurred_at_utc','ordered_at_utc','created_at_utc','valid_from_utc'):
            occurred=parse_ts(row.get(field))
            if occurred: break
        conn.execute('''INSERT INTO silver.records(dataset,business_key,source_record_id,source_file,source_row_number,source_bronze_id,payload,occurred_at,record_hash,pipeline_run_id)
          VALUES (%s,%s,%s,%s,%s,%s,%s::jsonb,%s,%s,%s)''',
          (dataset,key,source_id,source_file,rownum,bid,json.dumps(row),occurred,version[1],run_id))
    # Typed projection of the records just loaded; same transaction, so both always describe one snapshot.
    conn.execute('SELECT silver.refresh_typed_tables()')
    duplicates=sum(1 for r in rejects if r[4]=='DUPLICATE')
    record_check(conn,run_id,'silver','deterministic_deduplication',True,duplicates,'duplicates logged in silver.rejected_records',{'deduplicated':duplicates})
    task_record(conn,run_id,'build_silver','SUCCESS',len(rows),len(winners),len(rejects))
    return {'records_read':len(rows),'records_accepted':len(winners),'records_rejected':len(rejects),'duplicates_deduplicated':duplicates}