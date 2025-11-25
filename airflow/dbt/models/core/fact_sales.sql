with base as (
    select
        invoice_no,
        stock_code,
        customer_id,
        quantity,
        unit_price,
        sales_amount,
        invoice_date,
        is_cancellation,
        to_date(invoice_date) as invoice_day
    from {{ ref('stg_retail_orders') }}
)

select
    invoice_no,
    stock_code,
    customer_id,
    invoice_day,
    invoice_date,
    quantity,
    unit_price,
    sales_amount,
    md5(invoice_no || stock_code || invoice_date) as snapshot_id,
    case 
        when is_cancellation then -abs(sales_amount)
        else sales_amount
    end as net_sales,
    is_cancellation
from base

