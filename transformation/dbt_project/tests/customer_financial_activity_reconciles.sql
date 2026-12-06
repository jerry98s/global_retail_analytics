-- Compare to the totals captured by the same query, even if Finance has since advanced.
with audit as (
    select
        count(case when attribution_status = 'anonymous' then 1 end) as anonymous_rows,
        count(case when attribution_status = 'unmapped' then 1 end) as unmapped_rows,
        count(distinct finance_release_id) as releases,
        count(case when refund_adjusted_spend <> sales_before_refunds - recognized_refund_amount then 1 end)
            as invalid_spend_rows,
        sum(sales_before_refunds) as sales,
        sum(recognized_refund_amount) as refunds,
        sum(purchase_frequency) as purchases,
        max(total_sales_before_refunds) as expected_sales,
        max(total_refund_amount) as expected_refunds,
        max(total_purchase_frequency) as expected_purchases
    from {{ ref('int_customer_financial_activity') }}
)
select *
from audit
where anonymous_rows <> 1 or unmapped_rows <> 1 or releases > 1 or invalid_spend_rows > 0
   or (
       releases = 1
       and (sales <> expected_sales or refunds <> expected_refunds or purchases <> expected_purchases)
   )
