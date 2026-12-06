-- Full-snapshot equality checks and the ticket grain required for additive frequency.
with expected_purchases as (
    select
        date_key, trim(loyalty_id) as loyalty_id, count(distinct transaction_id) as transaction_count,
        sum(quantity_sold) as units_sold, sum(gross_revenue) as gross_revenue,
        sum(net_revenue) as net_revenue, sum(gross_margin) as gross_margin
    from {{ ref('fact_sales') }}
    where not is_voided and nullif(trim(loyalty_id), '') is not null
    group by date_key, trim(loyalty_id)
),
expected_refunds as (
    select
        date_key, original_loyalty_id as loyalty_id, count(distinct return_id) as refund_transaction_count,
        sum(quantity_returned) as units_returned, sum(refund_amount) as refund_amount
    from {{ ref('fact_returns') }}
    where is_refund_recognized and original_loyalty_id is not null
    group by date_key, original_loyalty_id
),
purchases_missing as (
    select * from expected_purchases
    except select * from {{ ref('loyalty_purchase_daily') }}
),
purchases_extra as (
    select * from {{ ref('loyalty_purchase_daily') }}
    except select * from expected_purchases
),
refunds_missing as (
    select * from expected_refunds
    except select * from {{ ref('loyalty_refunds_daily') }}
),
refunds_extra as (
    select * from {{ ref('loyalty_refunds_daily') }}
    except select * from expected_refunds
),
inconsistent_tickets as (
    select transaction_id
    from {{ ref('fact_sales') }}
    group by transaction_id
    having count(distinct date_key) <> 1
        or count(distinct store_key) <> 1
        or count(distinct nullif(trim(loyalty_id), '')) > 1
        or (
            count(nullif(trim(loyalty_id), '')) > 0
            and count(nullif(trim(loyalty_id), '')) < count(*)
        )
),
unmatched_returns as (
    select r.return_id
    from {{ ref('fact_returns') }} r
    left join {{ ref('fact_sales') }} s
      on r.original_transaction_id = s.transaction_id
     and r.original_line_item_number = s.line_item_number
    where r.is_refund_recognized
      and (
          s.transaction_id is null
          or (r.original_loyalty_id is null and nullif(trim(s.loyalty_id), '') is not null)
          or (r.original_loyalty_id is not null and nullif(trim(s.loyalty_id), '') is null)
          or r.original_loyalty_id <> trim(s.loyalty_id)
      )
)
select 'missing_or_changed_purchase' as issue, loyalty_id as identifier from purchases_missing
union all select 'extra_purchase', loyalty_id from purchases_extra
union all select 'missing_or_changed_refund', loyalty_id from refunds_missing
union all select 'extra_refund', loyalty_id from refunds_extra
union all select 'inconsistent_ticket', transaction_id from inconsistent_tickets
union all select 'refund_loyalty_mismatch', return_id from unmatched_returns
union all
select 'invalid_finance_release', cast(null as varchar)
where (select count(*) from {{ ref('pos_financial_publication') }}) <> 1
