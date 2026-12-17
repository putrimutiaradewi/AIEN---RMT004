"""Build the fixed Gold contract from Silver-only inputs, preserving table grain.

Metric definitions (the course README does not define them, so these are explicit working assumptions)
- resolved order: an order whose status is no longer PLACED or PENDING (status is upper-cased in Silver).
  Used only as the denominator of return_rate.
- refund_rate: orders with a captured payment and refunded_amount > 0, divided by orders with a captured
  payment, on the order date.
- return_rate: resolved orders with at least one return event, divided by resolved orders.
- repeat_customer_rate: customers ordering that day whose first-ever order is on an earlier date, divided
  by customers ordering that day.
- active_customers: distinct customers with at least one order placed that day.
- support_contact_rate: distinct SUPPORT_TICKET_CREATED tickets created that day, divided by orders placed
  that day. Tickets and orders are bucketed by their own dates, so the value is NOT bounded by 1.
- conversion_rate (channel_campaign_daily): distinct attributed PURCHASE orders divided by distinct
  PAGE_VIEW sessions of the same date/channel/campaign; NULL when there were no page views.
- data_freshness_utc: timestamp of the newest business event (orders and *_events) in Silver, i.e. how
  current the data is, not when the pipeline ran.
- refunded_units (product_daily): refund events carry only an amount, so units are derived. An order's
  refunded units are round-half-up(order_units * refund / order_value) with
  order_value = gross - discounts + shipping (the ratio is capped at 1). They are spread over the order's
  lines in proportion to each line's value (equivalently its quantity share) with the largest-remainder
  method, never exceeding a line's quantity, so the line totals always equal the order total.
"""
from __future__ import annotations
import json
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pipelines.common import task_record, record_check, finish_run, require_quality_gate

GOLD_TABLES=('order_360','customer_daily','product_daily','channel_campaign_daily','executive_kpis_daily')
CENT=Decimal('0.01')

def _d(v):
    try: return Decimal(str(v or 0))
    except (InvalidOperation,ValueError,TypeError): return Decimal('0')
def _date(v):
    if not v: return None
    try: return datetime.fromisoformat(str(v).replace('Z','+00:00')).date()
    except ValueError: return None

def _allocate(total, weights):
    """Split total by weight; the last line takes the rounding remainder so nothing is lost."""
    if not weights: return []
    basis=sum(weights,Decimal(0))
    shares=[(total*w/basis).quantize(CENT) if basis else Decimal(0) for w in weights[:-1]]
    return shares+[total-sum(shares,Decimal(0))]

def _allocate_units(total, quantities):
    """Spread an integer unit total over lines by their (fractional) share; exact sum, capped at quantity.

    Largest-remainder method: floor of each exact share, then the leftover units go to the lines with the
    largest fractional part (ties: earlier line first, so the result is deterministic).
    """
    if not quantities or total<=0: return [0]*len(quantities)
    basis=sum(quantities,Decimal(0))
    if basis<=0: return [0]*len(quantities)
    exact=[Decimal(total)*q/basis for q in quantities]
    units=[int(x) for x in exact]
    leftover=int(total)-sum(units)
    order=sorted(range(len(quantities)),key=lambda i:(-(exact[i]-units[i]),i))
    for i in order:
        if leftover<=0: break
        if units[i]<quantities[i]: units[i]+=1; leftover-=1
    return units

def _refund_units(refund, order_value, quantities):
    """Per-line refunded units for one order, derived from the refunded money (see module docstring)."""
    qty_total=sum(quantities,Decimal(0))
    if refund<=0 or order_value<=0 or qty_total<=0: return [0]*len(quantities)
    ratio_units=min(refund,order_value)*qty_total/order_value  # == qty * min(refund/value, 1)
    total=int((ratio_units+Decimal('0.5')).to_integral_value(rounding='ROUND_FLOOR'))
    return _allocate_units(min(total,int(qty_total)),quantities)

def _silver(conn):
    result=defaultdict(list)
    for dataset,payload in conn.execute('SELECT dataset,payload::text FROM silver.records ORDER BY dataset,business_key').fetchall():
        result[dataset].append(json.loads(payload) if isinstance(payload,str) else payload)
    return result

def _reconciliation_checks():
    """(name, Gold-side SQL, independently derived expected SQL)."""
    def silver(expr,dataset,extra=''):
        return f"(SELECT COALESCE(SUM({expr}),0) FROM silver.records WHERE dataset='{dataset}'{extra})"
    def gold(column,table,extra=''):
        return f"(SELECT COALESCE(SUM({column}),0) FROM gold.{table}{extra})"
    num=lambda key: f"(payload->>'{key}')::numeric"
    amount="(payload->'payload'->>'amount')::numeric"

    units=silver(num('quantity'),'order_items')
    gross=silver(f"{num('unit_price')}*{num('quantity')}",'order_items')
    discount=f"({silver(num('item_discount_amount'),'order_items')}+{silver(num('discount_amount'),'order_promotions')})"
    shipping=silver(num('shipping_revenue'),'orders')
    captured=silver(amount,'payment_events'," AND payload->>'event_type'='PAYMENT_CAPTURED'")
    refunds=silver(amount,'refund_events'," AND payload->>'event_type'='REFUND_COMPLETED'")
    net=f"({gross}-{discount}+{shipping}-{refunds})"
    orders="(SELECT COUNT(*) FROM silver.records WHERE dataset='orders')"

    checks=[
      ('order_count_order_360',"(SELECT COUNT(*) FROM gold.order_360)",orders),
      ('order_count_customer_daily',gold('order_count','customer_daily'),orders),
      ('order_count_executive',gold('total_orders','executive_kpis_daily'),orders),
      ('units_order_360',gold('unit_quantity','order_360'),units),
      ('units_customer_daily',gold('unit_quantity','customer_daily'),units),
      ('units_product_daily',gold('units_sold','product_daily'),units),
      ('discount_order_360',gold('discount_amount','order_360'),discount),
      ('shipping_order_360',gold('shipping_revenue','order_360'),shipping),
      ('captured_order_360',gold('captured_payment_amount','order_360'),captured),
      ('refund_order_360',gold('refunded_amount','order_360'),refunds),
      ('refund_customer_daily',gold('refund_amount','customer_daily'),refunds),
      ('net_formula_violations',"(SELECT COUNT(*) FROM gold.order_360 WHERE abs(net_revenue-(gross_merchandise_value-discount_amount+shipping_revenue-refunded_amount))>0.01)",'0'),
      # Orders with no accepted line cannot be assigned to a product.
      ('net_product_daily',gold('net_revenue','product_daily'),gold('net_revenue','order_360',' WHERE item_count>0')),
      ('campaign_spend',gold('campaign_spend','channel_campaign_daily'),silver(num('spend_amount'),'campaign_spend')),
      ('campaign_attributed_orders',gold('attributed_orders','channel_campaign_daily'),
         "(SELECT COUNT(DISTINCT payload->'payload'->>'order_id') FROM silver.records WHERE dataset='web_events' AND payload->>'event_type'='PURCHASE' AND payload->'payload'->>'campaign_id' IS NOT NULL)"),
      ('inventory_available',gold('available_inventory','product_daily'),silver(num('available_quantity'),'inventory_snapshots')),
      ('inventory_reserved',gold('reserved_inventory','product_daily'),silver(num('reserved_quantity'),'inventory_snapshots')),
      ('refund_units_within_units_sold',"(SELECT COUNT(*) FROM gold.product_daily WHERE refunded_units<0 OR refunded_units>units_sold)",'0'),
      ('refund_units_product_daily',gold('refunded_units','product_daily'),
         "(SELECT COALESCE(SUM(floor(unit_quantity*LEAST(refunded_amount,gross_merchandise_value-discount_amount+shipping_revenue)/(gross_merchandise_value-discount_amount+shipping_revenue)+0.5)),0) FROM gold.order_360 WHERE item_count>0 AND unit_quantity>0 AND refunded_amount>0 AND gross_merchandise_value-discount_amount+shipping_revenue>0)"),
      ('support_contacts',gold('support_contacts','customer_daily'),
         "(SELECT COUNT(*) FROM (SELECT DISTINCT payload->'payload'->>'customer_id',left(payload->>'occurred_at_utc',10),payload->'payload'->>'ticket_id' FROM silver.records WHERE dataset='support_events' AND payload->>'event_type'='SUPPORT_TICKET_CREATED') t)"),
    ]
    for table,column in (('order_360','gross_merchandise_value'),('customer_daily','gross_revenue'),('product_daily','gross_revenue'),('executive_kpis_daily','gross_revenue')):
        checks.append((f'gross_{table}',gold(column,table),gross))
    for table in ('order_360','customer_daily','executive_kpis_daily'):
        checks.append((f'net_{table}',gold('net_revenue',table),net))
    return checks

def _reconcile(conn, run_id: str):
    results=[]
    for name,observed_sql,expected_sql in _reconciliation_checks():
        observed,expected=conn.execute(f'SELECT {observed_sql},{expected_sql}').fetchone()
        results.append((name,observed,expected,abs(Decimal(str(observed))-Decimal(str(expected)))<=CENT))
    failed=[f'{n}: Gold={o}, expected={e}' for n,o,e,ok in results if not ok]
    if failed: conn.rollback()  # discard the bad Gold build, then persist the evidence
    for name,observed,expected,ok in results:
        difference=abs(Decimal(str(observed))-Decimal(str(expected)))
        details={'tolerance':'0.01','difference':str(difference)}
        if not ok: details['failure_reason']=f'Gold value {observed} differs from the independent Silver-derived value {expected} by {difference}'
        record_check(conn,run_id,'gold',name,ok,observed,expected,details)
    if failed:
        conn.commit()
        raise RuntimeError('Gold reconciliation failed: '+'; '.join(failed))

def build_gold(conn, run_id: str) -> dict:
    require_quality_gate(conn,run_id)  # never build Gold from a Silver snapshot that has not passed the gate
    s=_silver(conn)
    orders={x['order_id']:x for x in s['orders']}
    items_by_order=defaultdict(list)
    for item in s['order_items']: items_by_order[item['order_id']].append(item)
    promos_by_order=defaultdict(list)
    for promo in s['order_promotions']: promos_by_order[promo['order_id']].append(promo)
    captured=defaultdict(Decimal); refunds=defaultdict(Decimal)
    for event in s['payment_events']:
        # Split payments are separate events, so each captured event is added once.
        if event.get('event_type')=='PAYMENT_CAPTURED': captured[event['payload']['order_id']]+=_d(event['payload']['amount'])
    for event in s['refund_events']:
        if event.get('event_type')=='REFUND_COMPLETED': refunds[event['payload']['order_id']]+=_d(event['payload']['amount'])
    returns=defaultdict(list)
    for event in s['return_events']: returns[event['payload']['order_id']].append(event)
    support_daily=defaultdict(set)
    for event in s['support_events']:
        if event.get('event_type')=='SUPPORT_TICKET_CREATED':
            day=_date(event.get('occurred_at_utc'))
            if day: support_daily[(event['payload']['customer_id'],day)].add(event['payload']['ticket_id'])

    first_order={}; first_order_date={}
    for oid,o in sorted(orders.items(),key=lambda kv:(str(kv[1].get('ordered_at_utc','')),kv[0])):
        first_order.setdefault(o['customer_id'],oid)
        first_order_date.setdefault(o['customer_id'],_date(o.get('ordered_at_utc')))
    def is_repeat(cid,day): return cid in first_order_date and first_order_date[cid]<day

    order_rows={}
    customer_day=defaultdict(lambda:{'orders':set(),'units':0,'gross':Decimal(0),'net':Decimal(0),'refund':Decimal(0),'returns':set(),'channels':defaultdict(int),'new':False})
    product_day=defaultdict(lambda:{'units':0,'orders':set(),'gross':Decimal(0),'net':Decimal(0),'refund_units':0,'promos':set()})
    for oid,o in orders.items():
        dt=_date(o.get('ordered_at_utc'))
        if not dt: continue
        lines=sorted(items_by_order.get(oid,[]),key=lambda i:i['order_item_id'])
        promos=promos_by_order.get(oid,[])
        line_gross=[_d(i.get('unit_price'))*_d(i.get('quantity')) for i in lines]
        gross=sum(line_gross,Decimal(0))
        item_discount=sum((_d(i.get('item_discount_amount')) for i in lines),Decimal(0))
        promo_discount=sum((_d(p.get('discount_amount')) for p in promos),Decimal(0))
        discount=item_discount+promo_discount
        ship=_d(o.get('shipping_revenue')); refund=refunds.get(oid,Decimal(0)); net=gross-discount+ship-refund
        qty=sum(int(i.get('quantity') or 0) for i in lines)
        paid=captured.get(oid,Decimal(0))
        return_events=returns.get(oid,[])
        return_status='CLOSED' if any(e.get('event_type')=='RETURN_CLOSED' for e in return_events) else ('IN_PROGRESS' if return_events else 'NONE')
        channel=str(o.get('sales_channel') or 'UNKNOWN').upper()
        order_rows[oid]={'order_id':oid,'customer_id':o['customer_id'],'date':dt,'channel':channel,'store':o.get('store_id'),'gross':gross,'discount':discount,'ship':ship,'captured':paid,'refund':refund,'net':net,'item_count':len(lines),'qty':qty,'status':str(o.get('status') or 'UNKNOWN').upper(),'payment_status':'CAPTURED' if paid>0 else 'NOT_CAPTURED','return_status':return_status,'promo_count':len(promos)}

        # Order-level amounts are allocated by line gross to avoid fan-out.
        line_promo=_allocate(promo_discount,line_gross)
        line_ship=_allocate(ship,line_gross)
        line_refund=_allocate(refund,line_gross)
        line_refund_units=_refund_units(refund,gross-discount+ship,[_d(i.get('quantity')) for i in lines])
        for item,amount,promo,shipping,refunded,refunded_units in zip(lines,line_gross,line_promo,line_ship,line_refund,line_refund_units):
            p=product_day[(item['product_id'],dt)]
            p['units']+=int(item.get('quantity') or 0); p['orders'].add(oid); p['gross']+=amount
            p['net']+=amount-_d(item.get('item_discount_amount'))-promo+shipping-refunded; p['refund_units']+=refunded_units
            p['promos'].update(x.get('promotion_id') for x in promos)

        c=customer_day[(o['customer_id'],dt)]
        c['orders'].add(oid); c['units']+=qty; c['gross']+=gross; c['net']+=net; c['refund']+=refund; c['channels'][channel]+=1
        if first_order.get(o['customer_id'])==oid: c['new']=True
        if return_events: c['returns'].add(oid)
    # A support contact on a day without orders still belongs to that customer-day.
    for key in support_daily: customer_day[key]

    conn.execute('TRUNCATE gold.order_360,gold.customer_daily,gold.product_daily,gold.channel_campaign_daily,gold.executive_kpis_daily')
    for oid,r in order_rows.items():
        conn.execute('''INSERT INTO gold.order_360 VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
          (oid,r['customer_id'],r['date'],r['channel'],r['store'],r['gross'],r['discount'],r['ship'],r['captured'],r['refund'],r['net'],r['item_count'],r['qty'],r['status'],r['payment_status'],r['return_status'],r['promo_count'],first_order.get(r['customer_id'])==oid,run_id))

    for (cid,dt),v in customer_day.items():
        # Most used channel; ties resolve alphabetically.
        channel=max(sorted(v['channels']),key=v['channels'].get) if v['channels'] else None
        conn.execute('''INSERT INTO gold.customer_daily VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
          (cid,dt,len(v['orders']),v['units'],v['gross'],v['net'],v['refund'],len(v['returns']),len(support_daily.get((cid,dt),set())),channel,v['new'],is_repeat(cid,dt),run_id))

    inventory=defaultdict(lambda:{'available':0,'reserved':0})
    for x in s['inventory_snapshots']:
        dt=_date(x.get('snapshot_date'))
        if dt:
            a=inventory[(x['product_id'],dt)]; a['available']+=int(x.get('available_quantity') or 0); a['reserved']+=int(x.get('reserved_quantity') or 0)
    all_product_keys=set(product_day)|set(inventory)
    for pid,dt in all_product_keys:
        v=product_day[(pid,dt)]; inv=inventory.get((pid,dt)); category=None
        versions=[x for x in s['product_categories'] if x.get('product_id')==pid and (_date(x.get('valid_from_utc')) or dt)<=dt<=(_date(x.get('valid_to_utc')) or dt)]
        if versions: category=max(versions,key=lambda x:(str(x.get('valid_from_utc','')),str(x.get('source_row_id',''))))['category_name']
        available=inv['available'] if inv else None; reserved=inv['reserved'] if inv else None
        conn.execute('''INSERT INTO gold.product_daily VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
          (pid,dt,category,v['units'],len(v['orders']),v['gross'],v['net'],v['refund_units'],available,reserved,(available<=0 if available is not None else None),len(v['promos']),run_id))

    # Campaign attribution is isolated at date/channel/campaign grain before order facts are joined.
    spend=defaultdict(Decimal)
    for x in s['campaign_spend']:
        dt=_date(x.get('spend_date'))
        if dt: spend[(dt,str(x.get('channel') or '').upper(),str(x.get('campaign_id') or ''))]+=_d(x.get('spend_amount'))
    attributed=defaultdict(set); pageviews=defaultdict(set)
    for e in s['web_events']:
        p=e.get('payload') or {}; dt=_date(e.get('occurred_at_utc')); camp=p.get('campaign_id')
        if not dt or not camp: continue
        key=(dt,str(p.get('channel') or '').upper(),str(camp))
        if e.get('event_type')=='PAGE_VIEW': pageviews[key].add(p.get('session_id') or e.get('event_id'))
        if e.get('event_type')=='PURCHASE' and p.get('order_id'): attributed[key].add(p['order_id'])
    campaign_keys=set(spend)|set(attributed)|set(pageviews)
    for key in campaign_keys:
        dt,ch,camp=key; rows=[order_rows[oid] for oid in attributed.get(key,()) if oid in order_rows]
        gross=sum((r['gross'] for r in rows),Decimal(0)); net=sum((r['net'] for r in rows),Decimal(0)); ref=sum((r['refund'] for r in rows),Decimal(0))
        sp=spend.get(key,Decimal(0)); views=len(pageviews.get(key,()))
        conn.execute('''INSERT INTO gold.channel_campaign_daily VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
          (dt,ch,camp,sp,len(rows),len({r['customer_id'] for r in rows}),gross,net,ref,(net/sp) if sp else None,(Decimal(len(rows))/Decimal(views)) if views else None,run_id))

    orders_by_date=defaultdict(list)
    for r in order_rows.values(): orders_by_date[r['date']].append(r)
    dates=sorted(set(orders_by_date)|{k[1] for k in product_day})
    def ratio(part,whole): return Decimal(part)/Decimal(whole) if whole else Decimal(0)
    # Freshness = newest business event in Silver (orders and *_events); the load time is not a freshness signal.
    freshness=conn.execute("SELECT max(occurred_at) FROM silver.records WHERE dataset='orders' OR right(dataset,7)='_events'").fetchone()[0] or datetime.now(timezone.utc)
    tickets_by_date=defaultdict(set)
    for e in s['support_events']:
        if e.get('event_type')=='SUPPORT_TICKET_CREATED':
            d=_date(e.get('occurred_at_utc'))
            if d: tickets_by_date[d].add(e['payload']['ticket_id'])
    for dt in dates:
        day=orders_by_date.get(dt,[])
        total=len(day); gross=sum((r['gross'] for r in day),Decimal(0)); net=sum((r['net'] for r in day),Decimal(0))
        # refund_rate, return_rate and repeat_customer_rate use numerators that are subsets of their denominators;
        # support_contact_rate does not (see module docstring).
        paid=[r for r in day if r['captured']>0]
        resolved=[r for r in day if r['status'] not in {'PLACED','PENDING'}]
        custs={r['customer_id'] for r in day}
        stock=[v for (_,idate),v in inventory.items() if idate==dt]
        conn.execute('''INSERT INTO gold.executive_kpis_daily VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
          (dt,total,gross,net,(net/total if total else 0),
           ratio(sum(1 for r in paid if r['refund']>0),len(paid)),
           ratio(sum(1 for r in resolved if r['return_status']!='NONE'),len(resolved)),
           ratio(sum(1 for c in custs if is_repeat(c,dt)),len(custs)),
           ratio(sum(1 for v in stock if v['available']<=0),len(stock)),
           len(custs),ratio(len(tickets_by_date.get(dt,())),total),freshness,run_id))

    _reconcile(conn,run_id)
    task_record(conn,run_id,'build_gold','SUCCESS',len(orders),len(order_rows),len(orders)-len(order_rows))
    net_total=sum((r['net'] for r in order_rows.values()),Decimal(0))
    return {'orders':len(order_rows),'customer_daily':len(customer_day),'product_daily':len(all_product_keys),'campaign_daily':len(campaign_keys),'executive_daily':len(dates),'net_revenue':str(net_total)}

def validate_gold(conn, run_id: str) -> dict:
    """Final step: every contract table must be populated before the run is marked SUCCESS."""
    counts={t:conn.execute(f'SELECT COUNT(*) FROM gold.{t}').fetchone()[0] for t in GOLD_TABLES}
    # Every Gold row must have been written by this run (Gold is rebuilt with TRUNCATE, so anything else is stale).
    foreign={t:conn.execute(f'SELECT COUNT(*) FROM gold.{t} WHERE pipeline_run_id<>%s',(run_id,)).fetchone()[0] for t in GOLD_TABLES}
    empty=[t for t,n in counts.items() if n==0]
    stale=[t for t,n in foreign.items() if n]
    details={'row_counts':counts,'rows_from_other_runs':foreign}
    if empty or stale:
        reasons=([f'empty tables: {", ".join(empty)}'] if empty else [])+([f'rows from other runs in: {", ".join(stale)}'] if stale else [])
        details['failure_reason']='; '.join(reasons)
    record_check(conn,run_id,'gold','gold_tables_populated_by_run',not (empty or stale),sum(counts.values()),'five non-empty Gold tables written by this run',details)
    if empty or stale:
        conn.commit()  # keep the check evidence; the caller rolls back on the exception
        if empty: raise RuntimeError(f'Gold tables are empty: {", ".join(empty)}')
        raise RuntimeError(f'Gold tables contain rows from other runs: {", ".join(stale)}')
    task_record(conn,run_id,'validate_gold_and_record','SUCCESS',sum(counts.values()),sum(counts.values()),0)
    finish_run(conn,run_id,'SUCCESS')
    return counts