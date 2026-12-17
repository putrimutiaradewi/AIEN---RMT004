CREATE SCHEMA IF NOT EXISTS silver;
CREATE TABLE IF NOT EXISTS silver.records (
 silver_id BIGSERIAL PRIMARY KEY, dataset TEXT NOT NULL, business_key TEXT NOT NULL,
 source_record_id TEXT, source_file TEXT NOT NULL, source_row_number BIGINT NOT NULL,
 source_bronze_id BIGINT, payload JSONB NOT NULL, occurred_at TIMESTAMPTZ,
 record_hash TEXT NOT NULL, pipeline_run_id TEXT NOT NULL, transformed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 UNIQUE(dataset, source_file, source_row_number)
);
CREATE INDEX IF NOT EXISTS idx_silver_dataset_key ON silver.records(dataset,business_key);
CREATE INDEX IF NOT EXISTS idx_silver_run ON silver.records(pipeline_run_id);
CREATE TABLE IF NOT EXISTS silver.rejected_records (
 rejected_id BIGSERIAL PRIMARY KEY, dataset TEXT NOT NULL, source_file TEXT NOT NULL,
 source_row_number BIGINT NOT NULL, source_record_id TEXT, reason_code TEXT NOT NULL,
 reason TEXT NOT NULL, payload JSONB NOT NULL, pipeline_run_id TEXT NOT NULL,
 rejected_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 UNIQUE(dataset, source_file, source_row_number, reason_code)
);


-- ============================================================================
-- Typed Silver tables: one physical table per source dataset, 19 in total.
--   * silver.records           lineage-preserving store of every accepted record (JSONB payload + Bronze lineage)
--   * silver.rejected_records  every rejected/duplicate record with its reason code
--   * silver.<dataset>         typed projection of silver.records (timestamptz, numeric, integer, date),
--                              with primary key, foreign keys and checks enforced by PostgreSQL
-- The typed tables are (re)filled by silver.refresh_typed_tables(), which build_silver calls in the same
-- transaction as the load of silver.records, so both always describe the same snapshot. The quality gate
-- re-verifies row counts and key totals between them.
-- Lineage columns on every typed table: silver_id, business_key, source_record_id, source_file,
-- source_row_number, source_bronze_id (-> bronze.source_records.bronze_id), pipeline_run_id.
-- NOTE: no percent signs in this file: it is executed through a driver that treats them specially.
-- ============================================================================

-- Earlier versions exposed these names as views; replace them with real tables.
DO $$
DECLARE r record;
BEGIN
  FOR r IN SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
           WHERE n.nspname = 'silver' AND c.relkind = 'v' LOOP
    EXECUTE 'DROP VIEW silver.' || quote_ident(r.relname) || ' CASCADE';
  END LOOP;
END $$;

CREATE TABLE IF NOT EXISTS silver.customers (
  silver_id BIGINT NOT NULL,
  business_key TEXT PRIMARY KEY,
  source_record_id TEXT,
  source_file TEXT NOT NULL,
  source_row_number BIGINT NOT NULL,
  source_bronze_id BIGINT,
  pipeline_run_id TEXT NOT NULL,
  customer_id TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL,
  city_id TEXT NOT NULL,
  customer_segment TEXT NOT NULL,
  UNIQUE (customer_id)
);
CREATE TABLE IF NOT EXISTS silver.products (
  silver_id BIGINT NOT NULL,
  business_key TEXT PRIMARY KEY,
  source_record_id TEXT,
  source_file TEXT NOT NULL,
  source_row_number BIGINT NOT NULL,
  source_bronze_id BIGINT,
  pipeline_run_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  product_name TEXT NOT NULL,
  sku TEXT NOT NULL,
  unit_price NUMERIC NOT NULL,
  UNIQUE (product_id)
);
CREATE TABLE IF NOT EXISTS silver.promotions (
  silver_id BIGINT NOT NULL,
  business_key TEXT PRIMARY KEY,
  source_record_id TEXT,
  source_file TEXT NOT NULL,
  source_row_number BIGINT NOT NULL,
  source_bronze_id BIGINT,
  pipeline_run_id TEXT NOT NULL,
  promotion_id TEXT NOT NULL,
  promotion_code TEXT NOT NULL,
  promotion_type TEXT NOT NULL,
  discount_rate NUMERIC NOT NULL,
  start_date DATE NOT NULL,
  end_date DATE NOT NULL,
  UNIQUE (promotion_id)
);
CREATE TABLE IF NOT EXISTS silver.stores (
  silver_id BIGINT NOT NULL,
  business_key TEXT PRIMARY KEY,
  source_record_id TEXT,
  source_file TEXT NOT NULL,
  source_row_number BIGINT NOT NULL,
  source_bronze_id BIGINT,
  pipeline_run_id TEXT NOT NULL,
  store_id TEXT NOT NULL,
  store_name TEXT NOT NULL,
  city_id TEXT NOT NULL,
  location_type TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS silver.sales_channels (
  silver_id BIGINT NOT NULL,
  business_key TEXT PRIMARY KEY,
  source_record_id TEXT,
  source_file TEXT NOT NULL,
  source_row_number BIGINT NOT NULL,
  source_bronze_id BIGINT,
  pipeline_run_id TEXT NOT NULL,
  channel_id TEXT NOT NULL,
  channel_name TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS silver.city_reference (
  silver_id BIGINT NOT NULL,
  business_key TEXT PRIMARY KEY,
  source_record_id TEXT,
  source_file TEXT NOT NULL,
  source_row_number BIGINT NOT NULL,
  source_bronze_id BIGINT,
  pipeline_run_id TEXT NOT NULL,
  city_id TEXT NOT NULL,
  city_name TEXT NOT NULL,
  country TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS silver.customer_profiles (
  silver_id BIGINT NOT NULL,
  business_key TEXT PRIMARY KEY,
  source_record_id TEXT,
  source_file TEXT NOT NULL,
  source_row_number BIGINT NOT NULL,
  source_bronze_id BIGINT,
  pipeline_run_id TEXT NOT NULL,
  source_row_id TEXT NOT NULL,
  customer_id TEXT NOT NULL,
  city_id TEXT NOT NULL,
  customer_segment TEXT NOT NULL,
  valid_from TIMESTAMPTZ NOT NULL,
  valid_to TIMESTAMPTZ NOT NULL,
  FOREIGN KEY (customer_id) REFERENCES silver.customers(customer_id)
);
CREATE INDEX IF NOT EXISTS idx_silver_customer_profiles_customer_id ON silver.customer_profiles(customer_id);
CREATE TABLE IF NOT EXISTS silver.customer_addresses (
  silver_id BIGINT NOT NULL,
  business_key TEXT PRIMARY KEY,
  source_record_id TEXT,
  source_file TEXT NOT NULL,
  source_row_number BIGINT NOT NULL,
  source_bronze_id BIGINT,
  pipeline_run_id TEXT NOT NULL,
  source_row_id TEXT NOT NULL,
  address_id TEXT NOT NULL,
  customer_id TEXT NOT NULL,
  city_id TEXT NOT NULL,
  valid_from TIMESTAMPTZ NOT NULL,
  valid_to TIMESTAMPTZ NOT NULL,
  FOREIGN KEY (customer_id) REFERENCES silver.customers(customer_id)
);
CREATE INDEX IF NOT EXISTS idx_silver_customer_addresses_customer_id ON silver.customer_addresses(customer_id);
CREATE TABLE IF NOT EXISTS silver.product_categories (
  silver_id BIGINT NOT NULL,
  business_key TEXT PRIMARY KEY,
  source_record_id TEXT,
  source_file TEXT NOT NULL,
  source_row_number BIGINT NOT NULL,
  source_bronze_id BIGINT,
  pipeline_run_id TEXT NOT NULL,
  source_row_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  category_id TEXT NOT NULL,
  category_name TEXT NOT NULL,
  valid_from TIMESTAMPTZ NOT NULL,
  valid_to TIMESTAMPTZ NOT NULL,
  FOREIGN KEY (product_id) REFERENCES silver.products(product_id)
);
CREATE INDEX IF NOT EXISTS idx_silver_product_categories_product_id ON silver.product_categories(product_id);
CREATE TABLE IF NOT EXISTS silver.orders (
  silver_id BIGINT NOT NULL,
  business_key TEXT PRIMARY KEY,
  source_record_id TEXT,
  source_file TEXT NOT NULL,
  source_row_number BIGINT NOT NULL,
  source_bronze_id BIGINT,
  pipeline_run_id TEXT NOT NULL,
  order_id TEXT NOT NULL,
  customer_id TEXT NOT NULL,
  ordered_at TIMESTAMPTZ NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL,
  status TEXT NOT NULL,
  sales_channel TEXT NOT NULL,
  shipping_revenue NUMERIC NOT NULL,
  store_id TEXT,
  UNIQUE (order_id),
  FOREIGN KEY (customer_id) REFERENCES silver.customers(customer_id)
);
CREATE INDEX IF NOT EXISTS idx_silver_orders_customer_id ON silver.orders(customer_id);
CREATE TABLE IF NOT EXISTS silver.order_items (
  silver_id BIGINT NOT NULL,
  business_key TEXT PRIMARY KEY,
  source_record_id TEXT,
  source_file TEXT NOT NULL,
  source_row_number BIGINT NOT NULL,
  source_bronze_id BIGINT,
  pipeline_run_id TEXT NOT NULL,
  order_item_id TEXT NOT NULL,
  order_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  quantity INTEGER NOT NULL,
  unit_price NUMERIC NOT NULL,
  item_discount_amount NUMERIC NOT NULL,
  CHECK (quantity >= 0),
  FOREIGN KEY (order_id) REFERENCES silver.orders(order_id),
  FOREIGN KEY (product_id) REFERENCES silver.products(product_id)
);
CREATE INDEX IF NOT EXISTS idx_silver_order_items_order_id ON silver.order_items(order_id);
CREATE INDEX IF NOT EXISTS idx_silver_order_items_product_id ON silver.order_items(product_id);
CREATE TABLE IF NOT EXISTS silver.order_promotions (
  silver_id BIGINT NOT NULL,
  business_key TEXT PRIMARY KEY,
  source_record_id TEXT,
  source_file TEXT NOT NULL,
  source_row_number BIGINT NOT NULL,
  source_bronze_id BIGINT,
  pipeline_run_id TEXT NOT NULL,
  source_row_id TEXT NOT NULL,
  order_id TEXT NOT NULL,
  promotion_id TEXT NOT NULL,
  discount_amount NUMERIC NOT NULL,
  FOREIGN KEY (order_id) REFERENCES silver.orders(order_id),
  FOREIGN KEY (promotion_id) REFERENCES silver.promotions(promotion_id)
);
CREATE INDEX IF NOT EXISTS idx_silver_order_promotions_order_id ON silver.order_promotions(order_id);
CREATE TABLE IF NOT EXISTS silver.inventory_snapshots (
  silver_id BIGINT NOT NULL,
  business_key TEXT PRIMARY KEY,
  source_record_id TEXT,
  source_file TEXT NOT NULL,
  source_row_number BIGINT NOT NULL,
  source_bronze_id BIGINT,
  pipeline_run_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  location_id TEXT NOT NULL,
  snapshot_date DATE NOT NULL,
  available_quantity INTEGER NOT NULL,
  reserved_quantity INTEGER NOT NULL,
  unit_cost NUMERIC NOT NULL,
  FOREIGN KEY (product_id) REFERENCES silver.products(product_id)
);
CREATE INDEX IF NOT EXISTS idx_silver_inventory_snapshots_product_id ON silver.inventory_snapshots(product_id);
CREATE TABLE IF NOT EXISTS silver.campaign_spend (
  silver_id BIGINT NOT NULL,
  business_key TEXT PRIMARY KEY,
  source_record_id TEXT,
  source_file TEXT NOT NULL,
  source_row_number BIGINT NOT NULL,
  source_bronze_id BIGINT,
  pipeline_run_id TEXT NOT NULL,
  spend_date DATE NOT NULL,
  campaign_id TEXT NOT NULL,
  channel TEXT NOT NULL,
  spend_amount NUMERIC NOT NULL
);
CREATE TABLE IF NOT EXISTS silver.payment_events (
  silver_id BIGINT NOT NULL,
  business_key TEXT PRIMARY KEY,
  source_record_id TEXT,
  source_file TEXT NOT NULL,
  source_row_number BIGINT NOT NULL,
  source_bronze_id BIGINT,
  pipeline_run_id TEXT NOT NULL,
  event_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  occurred_at TIMESTAMPTZ NOT NULL,
  ingested_at TIMESTAMPTZ NOT NULL,
  order_id TEXT NOT NULL,
  payment_id TEXT NOT NULL,
  amount NUMERIC NOT NULL,
  FOREIGN KEY (order_id) REFERENCES silver.orders(order_id)
);
CREATE INDEX IF NOT EXISTS idx_silver_payment_events_order_id ON silver.payment_events(order_id);
CREATE TABLE IF NOT EXISTS silver.refund_events (
  silver_id BIGINT NOT NULL,
  business_key TEXT PRIMARY KEY,
  source_record_id TEXT,
  source_file TEXT NOT NULL,
  source_row_number BIGINT NOT NULL,
  source_bronze_id BIGINT,
  pipeline_run_id TEXT NOT NULL,
  event_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  occurred_at TIMESTAMPTZ NOT NULL,
  ingested_at TIMESTAMPTZ NOT NULL,
  order_id TEXT NOT NULL,
  refund_id TEXT NOT NULL,
  amount NUMERIC NOT NULL,
  FOREIGN KEY (order_id) REFERENCES silver.orders(order_id)
);
CREATE INDEX IF NOT EXISTS idx_silver_refund_events_order_id ON silver.refund_events(order_id);
CREATE TABLE IF NOT EXISTS silver.return_events (
  silver_id BIGINT NOT NULL,
  business_key TEXT PRIMARY KEY,
  source_record_id TEXT,
  source_file TEXT NOT NULL,
  source_row_number BIGINT NOT NULL,
  source_bronze_id BIGINT,
  pipeline_run_id TEXT NOT NULL,
  event_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  occurred_at TIMESTAMPTZ NOT NULL,
  ingested_at TIMESTAMPTZ NOT NULL,
  order_id TEXT NOT NULL,
  return_id TEXT NOT NULL,
  FOREIGN KEY (order_id) REFERENCES silver.orders(order_id)
);
CREATE INDEX IF NOT EXISTS idx_silver_return_events_order_id ON silver.return_events(order_id);
CREATE TABLE IF NOT EXISTS silver.support_events (
  silver_id BIGINT NOT NULL,
  business_key TEXT PRIMARY KEY,
  source_record_id TEXT,
  source_file TEXT NOT NULL,
  source_row_number BIGINT NOT NULL,
  source_bronze_id BIGINT,
  pipeline_run_id TEXT NOT NULL,
  event_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  occurred_at TIMESTAMPTZ NOT NULL,
  ingested_at TIMESTAMPTZ NOT NULL,
  order_id TEXT NOT NULL,
  customer_id TEXT NOT NULL,
  ticket_id TEXT NOT NULL,
  reason TEXT,
  FOREIGN KEY (order_id) REFERENCES silver.orders(order_id),
  FOREIGN KEY (customer_id) REFERENCES silver.customers(customer_id)
);
CREATE INDEX IF NOT EXISTS idx_silver_support_events_order_id ON silver.support_events(order_id);
CREATE INDEX IF NOT EXISTS idx_silver_support_events_customer_id ON silver.support_events(customer_id);
CREATE TABLE IF NOT EXISTS silver.web_events (
  silver_id BIGINT NOT NULL,
  business_key TEXT PRIMARY KEY,
  source_record_id TEXT,
  source_file TEXT NOT NULL,
  source_row_number BIGINT NOT NULL,
  source_bronze_id BIGINT,
  pipeline_run_id TEXT NOT NULL,
  event_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  occurred_at TIMESTAMPTZ NOT NULL,
  ingested_at TIMESTAMPTZ NOT NULL,
  order_id TEXT NOT NULL,
  customer_id TEXT NOT NULL,
  session_id TEXT NOT NULL,
  channel TEXT NOT NULL,
  campaign_id TEXT,
  FOREIGN KEY (order_id) REFERENCES silver.orders(order_id),
  FOREIGN KEY (customer_id) REFERENCES silver.customers(customer_id)
);
CREATE INDEX IF NOT EXISTS idx_silver_web_events_order_id ON silver.web_events(order_id);
CREATE INDEX IF NOT EXISTS idx_silver_web_events_customer_id ON silver.web_events(customer_id);

-- Parents are inserted before children so every foreign key is satisfied.
CREATE OR REPLACE FUNCTION silver.refresh_typed_tables() RETURNS void LANGUAGE plpgsql AS $fn$
BEGIN
  TRUNCATE silver.customers, silver.products, silver.promotions, silver.stores, silver.sales_channels, silver.city_reference, silver.customer_profiles, silver.customer_addresses, silver.product_categories, silver.orders, silver.order_items, silver.order_promotions, silver.inventory_snapshots, silver.campaign_spend, silver.payment_events, silver.refund_events, silver.return_events, silver.support_events, silver.web_events;
  INSERT INTO silver.customers (silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id, customer_id, created_at, city_id, customer_segment)
  SELECT silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id,
         payload->>'customer_id',
         (payload->>'created_at_utc')::timestamptz,
         payload->>'city_id',
         payload->>'customer_segment'
  FROM silver.records WHERE dataset = 'customers';
  INSERT INTO silver.products (silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id, product_id, product_name, sku, unit_price)
  SELECT silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id,
         payload->>'product_id',
         payload->>'product_name',
         payload->>'sku',
         (payload->>'unit_price')::numeric
  FROM silver.records WHERE dataset = 'products';
  INSERT INTO silver.promotions (silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id, promotion_id, promotion_code, promotion_type, discount_rate, start_date, end_date)
  SELECT silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id,
         payload->>'promotion_id',
         payload->>'promotion_code',
         payload->>'promotion_type',
         (payload->>'discount_rate')::numeric,
         (payload->>'start_date')::date,
         (payload->>'end_date')::date
  FROM silver.records WHERE dataset = 'promotions';
  INSERT INTO silver.stores (silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id, store_id, store_name, city_id, location_type)
  SELECT silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id,
         payload->>'store_id',
         payload->>'store_name',
         payload->>'city_id',
         payload->>'location_type'
  FROM silver.records WHERE dataset = 'stores';
  INSERT INTO silver.sales_channels (silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id, channel_id, channel_name)
  SELECT silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id,
         payload->>'channel_id',
         payload->>'channel_name'
  FROM silver.records WHERE dataset = 'sales_channels';
  INSERT INTO silver.city_reference (silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id, city_id, city_name, country)
  SELECT silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id,
         payload->>'city_id',
         payload->>'city_name',
         payload->>'country'
  FROM silver.records WHERE dataset = 'city_reference';
  INSERT INTO silver.customer_profiles (silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id, source_row_id, customer_id, city_id, customer_segment, valid_from, valid_to)
  SELECT silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id,
         payload->>'source_row_id',
         payload->>'customer_id',
         payload->>'city_id',
         payload->>'customer_segment',
         (payload->>'valid_from_utc')::timestamptz,
         (payload->>'valid_to_utc')::timestamptz
  FROM silver.records WHERE dataset = 'customer_profiles';
  INSERT INTO silver.customer_addresses (silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id, source_row_id, address_id, customer_id, city_id, valid_from, valid_to)
  SELECT silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id,
         payload->>'source_row_id',
         payload->>'address_id',
         payload->>'customer_id',
         payload->>'city_id',
         (payload->>'valid_from_utc')::timestamptz,
         (payload->>'valid_to_utc')::timestamptz
  FROM silver.records WHERE dataset = 'customer_addresses';
  INSERT INTO silver.product_categories (silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id, source_row_id, product_id, category_id, category_name, valid_from, valid_to)
  SELECT silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id,
         payload->>'source_row_id',
         payload->>'product_id',
         payload->>'category_id',
         payload->>'category_name',
         (payload->>'valid_from_utc')::timestamptz,
         (payload->>'valid_to_utc')::timestamptz
  FROM silver.records WHERE dataset = 'product_categories';
  INSERT INTO silver.orders (silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id, order_id, customer_id, ordered_at, updated_at, status, sales_channel, shipping_revenue, store_id)
  SELECT silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id,
         payload->>'order_id',
         payload->>'customer_id',
         (payload->>'ordered_at_utc')::timestamptz,
         (payload->>'updated_at_utc')::timestamptz,
         payload->>'status',
         payload->>'sales_channel',
         (payload->>'shipping_revenue')::numeric,
         payload->>'store_id'
  FROM silver.records WHERE dataset = 'orders';
  INSERT INTO silver.order_items (silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id, order_item_id, order_id, product_id, quantity, unit_price, item_discount_amount)
  SELECT silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id,
         payload->>'order_item_id',
         payload->>'order_id',
         payload->>'product_id',
         (payload->>'quantity')::integer,
         (payload->>'unit_price')::numeric,
         (payload->>'item_discount_amount')::numeric
  FROM silver.records WHERE dataset = 'order_items';
  INSERT INTO silver.order_promotions (silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id, source_row_id, order_id, promotion_id, discount_amount)
  SELECT silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id,
         payload->>'source_row_id',
         payload->>'order_id',
         payload->>'promotion_id',
         (payload->>'discount_amount')::numeric
  FROM silver.records WHERE dataset = 'order_promotions';
  INSERT INTO silver.inventory_snapshots (silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id, product_id, location_id, snapshot_date, available_quantity, reserved_quantity, unit_cost)
  SELECT silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id,
         payload->>'product_id',
         payload->>'location_id',
         (payload->>'snapshot_date')::date,
         (payload->>'available_quantity')::integer,
         (payload->>'reserved_quantity')::integer,
         (payload->>'unit_cost')::numeric
  FROM silver.records WHERE dataset = 'inventory_snapshots';
  INSERT INTO silver.campaign_spend (silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id, spend_date, campaign_id, channel, spend_amount)
  SELECT silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id,
         (payload->>'spend_date')::date,
         payload->>'campaign_id',
         payload->>'channel',
         (payload->>'spend_amount')::numeric
  FROM silver.records WHERE dataset = 'campaign_spend';
  INSERT INTO silver.payment_events (silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id, event_id, event_type, occurred_at, ingested_at, order_id, payment_id, amount)
  SELECT silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id,
         payload->>'event_id',
         payload->>'event_type',
         (payload->>'occurred_at_utc')::timestamptz,
         (payload->>'ingested_at_utc')::timestamptz,
         payload->'payload'->>'order_id',
         payload->'payload'->>'payment_id',
         (payload->'payload'->>'amount')::numeric
  FROM silver.records WHERE dataset = 'payment_events';
  INSERT INTO silver.refund_events (silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id, event_id, event_type, occurred_at, ingested_at, order_id, refund_id, amount)
  SELECT silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id,
         payload->>'event_id',
         payload->>'event_type',
         (payload->>'occurred_at_utc')::timestamptz,
         (payload->>'ingested_at_utc')::timestamptz,
         payload->'payload'->>'order_id',
         payload->'payload'->>'refund_id',
         (payload->'payload'->>'amount')::numeric
  FROM silver.records WHERE dataset = 'refund_events';
  INSERT INTO silver.return_events (silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id, event_id, event_type, occurred_at, ingested_at, order_id, return_id)
  SELECT silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id,
         payload->>'event_id',
         payload->>'event_type',
         (payload->>'occurred_at_utc')::timestamptz,
         (payload->>'ingested_at_utc')::timestamptz,
         payload->'payload'->>'order_id',
         payload->'payload'->>'return_id'
  FROM silver.records WHERE dataset = 'return_events';
  INSERT INTO silver.support_events (silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id, event_id, event_type, occurred_at, ingested_at, order_id, customer_id, ticket_id, reason)
  SELECT silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id,
         payload->>'event_id',
         payload->>'event_type',
         (payload->>'occurred_at_utc')::timestamptz,
         (payload->>'ingested_at_utc')::timestamptz,
         payload->'payload'->>'order_id',
         payload->'payload'->>'customer_id',
         payload->'payload'->>'ticket_id',
         payload->'payload'->>'reason'
  FROM silver.records WHERE dataset = 'support_events';
  INSERT INTO silver.web_events (silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id, event_id, event_type, occurred_at, ingested_at, order_id, customer_id, session_id, channel, campaign_id)
  SELECT silver_id, business_key, source_record_id, source_file, source_row_number, source_bronze_id, pipeline_run_id,
         payload->>'event_id',
         payload->>'event_type',
         (payload->>'occurred_at_utc')::timestamptz,
         (payload->>'ingested_at_utc')::timestamptz,
         payload->'payload'->>'order_id',
         payload->'payload'->>'customer_id',
         payload->'payload'->>'session_id',
         payload->'payload'->>'channel',
         payload->'payload'->>'campaign_id'
  FROM silver.records WHERE dataset = 'web_events';
END
$fn$;
