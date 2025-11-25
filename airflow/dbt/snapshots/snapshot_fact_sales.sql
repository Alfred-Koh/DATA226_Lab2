{% snapshot fact_sales_snapshot %}

{{ config(
    target_schema='snapshot',
    unique_key='SNAPSHOT_ID',
    strategy='check',
    check_cols=['quantity', 'unit_price', 'is_cancellation', 'net_sales']
) }}

select
    snapshot_id,
    invoice_no,
    stock_code,
    invoice_date,
    invoice_day,
    quantity,
    unit_price,
    net_sales,
    is_cancellation
from {{ ref('fact_sales') }}

{% endsnapshot %}

