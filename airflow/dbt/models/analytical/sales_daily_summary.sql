select
    invoice_day,
    sum(net_sales) as total_sales,
    sum(quantity) as total_quantity,
    count(distinct invoice_no) as number_transactions
from {{ ref('fact_sales') }}
group by invoice_day
order by invoice_day
