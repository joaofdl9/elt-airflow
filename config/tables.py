"""
Table lists for dynamic DAG generation.

Each list contains tables to be ingested with specific load strategies.
"""

# Full load - Manual execution (on-demand)
TABLES_FULL_MANUAL = (
    'orders',
    'order_items',
    'invoices',
    'invoice_items',
    'payments',
    'shipments',
    'customers',
    'customer_addresses',
    'products',
    'product_categories',
    'inventory_movements',
    'stock_levels',
    'suppliers',
    'purchase_orders',
    'purchase_order_items',
)

# Full load - Daily automated (1 AM)
TABLES_FULL_AUTO = (
    'countries',
    'states',
    'cities',
    'zip_codes',
    'product_categories',
    'customer_types',
    'payment_methods',
    'shipping_methods',
    'tax_rates',
    'currencies',
    'exchange_rates',
    'employees',
    'departments',
    'cost_centers',
    'warehouses',
    'suppliers',
)

# Incremental load - Near real-time (every 5 minutes)
TABLES_INCREMENTAL_NRT = (
    'orders',
    'order_items',
    'invoices',
    'invoice_items',
    'payments',
    'shipments',
    'inventory_movements',
    'stock_levels',
    'customer_interactions',
    'support_tickets',
)

# Analytical transformations
TABLES_TRANSFORMATIONS = (
    "fact_sales",
    "fact_inventory",
    "fact_payments",
    "fact_shipments",
    "fact_customer_metrics",
    "dim_customer",
    "dim_product",
    "dim_date",
    "dim_location",
)
