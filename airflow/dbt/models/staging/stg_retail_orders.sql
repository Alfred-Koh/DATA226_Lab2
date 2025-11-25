with source as (
    select
        cast(invoice_no as string) as invoice_no,
        cast(stock_code as string) as stock_code,
        description,
        cast(quantity as int) as quantity,
        cast(invoice_date as timestamp) as invoice_date,
        cast(unit_price as decimal(10,2)) as unit_price,
        cast(customer_id as string) as customer_id,
        upper(country) as country
    from {{ source('raw', 'retail_orders') }}
),

cleaned as (
    select
        invoice_no,
        stock_code,
        description,
        quantity,
        invoice_date,
        unit_price,
        customer_id,
        country,
        invoice_no ilike 'C%' as is_cancellation,
        quantity * unit_price as sales_amount
    from source
)

select * from cleaned
