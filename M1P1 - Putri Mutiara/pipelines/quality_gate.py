"""Blocking data quality checks between Silver and Gold.

Business-rule decisions
- Captured payment must equal the order value (items - item discounts - promotions + shipping, floored at 0).
  Orders that have a rejected order line are excluded: their payment legitimately covers the rejected line.
- Total completed refunds of an order must not exceed its captured payments, and a refund requires a
  captured payment (Silver rejects the latter; the gate re-verifies it).
- The typed Silver tables must mirror silver.records: same row count per dataset and same key totals.
- A CANCELLED order with a captured payment is reported as a WARNING (recorded in ops.quality_checks,
  not blocking): the order stays in Gold with order_status=CANCELLED, exactly as the Gold contract defines.
"""
from pipelines.common import record_check, task_record

TYPED_TABLES=('customers','customer_profiles','customer_addresses','products','product_categories','stores','sales_channels','promotions','orders','order_items','order_promotions','payment_events','refund_events','return_events','support_events','web_events','inventory_snapshots','campaign_spend','city_reference')
# One row per dataset: typed-table count vs silver.records count; every mismatch counts as one violation.
TYPED_COUNT_SQL=("SELECT COALESCE(SUM(CASE WHEN COALESCE(t.n,0)=COALESCE(r.n,0) THEN 0 ELSE 1 END),0) FROM ("
  +" UNION ALL ".join(f"SELECT '{t}' AS d, COUNT(*) AS n FROM silver.{t}" for t in TYPED_TABLES)
  +") t FULL JOIN (SELECT dataset AS d, COUNT(*) AS n FROM silver.records GROUP BY 1) r ON r.d=t.d")
def _sum_pair(typed, record):  # 1 when the typed total differs from the JSON total
    return f"(CASE WHEN COALESCE(({typed}),0)=COALESCE(({record}),0) THEN 0 ELSE 1 END)"
_rec=lambda expr,ds,extra='': f"SELECT SUM({expr}) FROM silver.records WHERE dataset='{ds}'{extra}"
TYPED_VALUE_SQL="SELECT "+"+".join([
  _sum_pair("SELECT SUM(quantity) FROM silver.order_items",_rec("(payload->>'quantity')::numeric",'order_items')),
  _sum_pair("SELECT SUM(unit_price*quantity-item_discount_amount) FROM silver.order_items",_rec("(payload->>'unit_price')::numeric*(payload->>'quantity')::numeric-(payload->>'item_discount_amount')::numeric",'order_items')),
  _sum_pair("SELECT SUM(amount) FROM silver.payment_events WHERE event_type='PAYMENT_CAPTURED'",_rec("(payload->'payload'->>'amount')::numeric",'payment_events'," AND payload->>'event_type'='PAYMENT_CAPTURED'")),
  _sum_pair("SELECT SUM(amount) FROM silver.refund_events WHERE event_type='REFUND_COMPLETED'",_rec("(payload->'payload'->>'amount')::numeric",'refund_events'," AND payload->>'event_type'='REFUND_COMPLETED'")),
  _sum_pair("SELECT SUM(shipping_revenue) FROM silver.orders",_rec("(payload->>'shipping_revenue')::numeric",'orders')),
  _sum_pair("SELECT SUM(spend_amount) FROM silver.campaign_spend",_rec("(payload->>'spend_amount')::numeric",'campaign_spend')),
])

# (name, what a violation means, SQL returning the number of violating records; 0 means PASS)
CHECKS=[
  ('silver_orders_present','Silver contains no accepted orders',"SELECT CASE WHEN EXISTS(SELECT 1 FROM silver.records WHERE dataset='orders') THEN 0 ELSE 1 END"),
  ('silver_unique_business_keys','business keys that appear more than once per dataset',"SELECT COUNT(*) FROM (SELECT dataset,business_key FROM silver.records GROUP BY 1,2 HAVING COUNT(*)>1) d"),
  ('accepted_quantity_nonnegative','accepted order_items with a missing or negative quantity',"SELECT COUNT(*) FROM silver.records WHERE dataset='order_items' AND COALESCE((payload->>'quantity')::numeric,-1)<0"),
  ('order_item_order_reference','accepted order_items whose order is not in Silver',"SELECT COUNT(*) FROM silver.records i LEFT JOIN silver.records o ON o.dataset='orders' AND o.business_key=i.payload->>'order_id' WHERE i.dataset='order_items' AND o.silver_id IS NULL"),
  ('order_item_product_reference','accepted order_items whose product is not in Silver',"SELECT COUNT(*) FROM silver.records i LEFT JOIN silver.records p ON p.dataset='products' AND p.business_key=i.payload->>'product_id' WHERE i.dataset='order_items' AND p.silver_id IS NULL"),
  ('order_promotion_order_reference','accepted order_promotions whose order is not in Silver',"SELECT COUNT(*) FROM silver.records i LEFT JOIN silver.records o ON o.dataset='orders' AND o.business_key=i.payload->>'order_id' WHERE i.dataset='order_promotions' AND o.silver_id IS NULL"),
  ('order_customer_reference','accepted orders whose customer is not in Silver',"SELECT COUNT(*) FROM silver.records o LEFT JOIN silver.records c ON c.dataset='customers' AND c.business_key=o.payload->>'customer_id' WHERE o.dataset='orders' AND c.silver_id IS NULL"),
  ('event_order_reference','accepted events whose order is not in Silver',"SELECT COUNT(*) FROM silver.records e LEFT JOIN silver.records o ON o.dataset='orders' AND o.business_key=e.payload->'payload'->>'order_id' WHERE right(e.dataset,7)='_events' AND o.silver_id IS NULL"),
  ('accepted_rejected_disjoint','source rows present in both silver.records and silver.rejected_records',"SELECT COUNT(*) FROM silver.records a JOIN silver.rejected_records r USING (dataset,source_file,source_row_number)"),
  ('single_campaign_attribution_per_order','orders attributed to more than one campaign/channel/day by PURCHASE events',"""SELECT COUNT(*) FROM (SELECT payload->'payload'->>'order_id' FROM silver.records
          WHERE dataset='web_events' AND payload->>'event_type'='PURCHASE' AND payload->'payload'->>'campaign_id' IS NOT NULL
          GROUP BY 1 HAVING COUNT(DISTINCT concat_ws('|',payload->'payload'->>'campaign_id',payload->'payload'->>'channel',left(payload->>'occurred_at_utc',10)))>1) d"""),
  ('captured_payment_matches_order_value','orders whose captured payments differ from the order value (revenue mismatch)',"""SELECT COUNT(*) FROM (
          SELECT GREATEST(COALESCE(i.v,0)-COALESCE(p.d,0)+o.shipping_revenue,0) AS expected, c.captured
          FROM silver.orders o
          JOIN (SELECT order_id,SUM(amount) AS captured FROM silver.payment_events WHERE event_type='PAYMENT_CAPTURED' GROUP BY 1) c ON c.order_id=o.order_id
          LEFT JOIN (SELECT order_id,SUM(unit_price*quantity-item_discount_amount) AS v FROM silver.order_items GROUP BY 1) i ON i.order_id=o.order_id
          LEFT JOIN (SELECT order_id,SUM(discount_amount) AS d FROM silver.order_promotions GROUP BY 1) p ON p.order_id=o.order_id
          WHERE NOT EXISTS (SELECT 1 FROM silver.rejected_records r WHERE r.dataset='order_items' AND r.payload->>'order_id'=o.order_id AND r.reason_code<>'DUPLICATE')) t
        WHERE abs(expected-captured)>0.01"""),
  ('refund_not_exceeding_captured','orders whose completed refunds exceed captured payments (refund mismatch)',"""SELECT COUNT(*) FROM (SELECT order_id,SUM(amount) AS refunded FROM silver.refund_events WHERE event_type='REFUND_COMPLETED' GROUP BY 1) r
        LEFT JOIN (SELECT order_id,SUM(amount) AS captured FROM silver.payment_events WHERE event_type='PAYMENT_CAPTURED' GROUP BY 1) c ON c.order_id=r.order_id
        WHERE r.refunded>COALESCE(c.captured,0)+0.01"""),
  ('refund_requires_captured_payment','accepted refund events for orders without any captured payment',"""SELECT COUNT(*) FROM silver.refund_events r
        WHERE NOT EXISTS (SELECT 1 FROM silver.payment_events p WHERE p.order_id=r.order_id AND p.event_type='PAYMENT_CAPTURED')"""),
  ('silver_typed_tables_match_records','typed Silver tables whose row count differs from silver.records for their dataset (19 tables)',TYPED_COUNT_SQL),
  ('silver_typed_values_match_records','typed Silver tables whose key totals (quantity, line value, payments, refunds, shipping, spend) differ from the JSON payload totals in silver.records',TYPED_VALUE_SQL),
  ('cancelled_order_with_captured_payment','CANCELLED orders that still have a captured payment (warning, not blocking)',"""SELECT COUNT(DISTINCT o.order_id) FROM silver.orders o JOIN silver.payment_events p ON p.order_id=o.order_id AND p.event_type='PAYMENT_CAPTURED' WHERE o.status='CANCELLED'"""),
]

# Recorded in ops.quality_checks but never block Gold.
WARNING_ONLY={'cancelled_order_with_captured_payment'}

def quality_gate(conn, run_id: str) -> dict:
    results=[(name,desc,conn.execute(sql).fetchone()[0],0) for name,desc,sql in CHECKS]
    # Every Bronze row of this snapshot must be either accepted or rejected.
    bronze=conn.execute('SELECT COUNT(*) FROM bronze.source_records WHERE last_seen_run_id=%s',(run_id,)).fetchone()[0]
    accepted=conn.execute('SELECT COUNT(*) FROM silver.records').fetchone()[0]
    rejected=conn.execute('SELECT COUNT(*) FROM silver.rejected_records').fetchone()[0]
    results.append(('bronze_silver_completeness','Bronze snapshot rows not accounted for as accepted or rejected in Silver (observed = accepted + rejected)',accepted+rejected,bronze))
    failed=[]
    for name,desc,observed,expected in results:
        passed=observed==expected
        affected=0 if passed else abs(observed-expected)
        details={'description':desc,'affected_records':affected}
        if name in WARNING_ONLY:
            details['severity']='WARNING'
            record_check(conn,run_id,'silver',name,passed,observed,expected,details); continue
        if not passed:
            details['failure_reason']=f'{affected} record(s): {desc}' if name!='silver_orders_present' else desc
            failed.append(f'{name}: observed={observed}, expected={expected}')
        record_check(conn,run_id,'silver',name,passed,observed,expected,details)
    if failed:
        conn.commit()  # keep the check evidence; the caller rolls back on the exception
        raise RuntimeError('Quality gate failed: '+'; '.join(failed))
    # Stage statistics describe records, not the number of checks: Bronze rows read, Silver accepted, Silver rejected.
    task_record(conn,run_id,'quality_gate','SUCCESS',bronze,accepted,rejected)
    return {'checks_passed':len(results),'records_checked':bronze,'rejected_records':rejected}
