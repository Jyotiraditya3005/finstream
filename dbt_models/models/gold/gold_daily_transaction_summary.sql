{{
    config(
        materialized  = 'table',
        cluster_by    = ['summary_date', 'account_id'],
        tags          = ['gold', 'aggregations', 'serving'],
        meta = {
            'owner': 'analytics-engineering',
            'description': 'Daily transaction summary per account — primary serving mart',
            'consumers': ['FastAPI', 'Snowflake Dashboards', 'Risk Team']
        }
    )
}}

/*
  Gold: Daily Transaction Summary
  ─────────────────────────────────
  Powers the FastAPI /metrics/account/{id}/daily endpoint.
  Clustered by (summary_date, account_id) for sub-second Snowflake queries
  on 50M+ row transaction datasets.
*/

with

silver as (
    select * from {{ ref('silver_transactions') }}
    where processing_date >= dateadd('day', -{{ var('lookback_days') }}, current_date())
      and status != 'FAILED'
),

daily_agg as (
    select
        account_id,
        processing_date                                   as summary_date,
        currency,

        -- Volume metrics
        count(*)                                          as transaction_count,
        sum(amount_usd)                                   as total_volume_usd,
        avg(amount_usd)                                   as avg_transaction_usd,
        median(amount_usd)                                as median_transaction_usd,
        max(amount_usd)                                   as max_transaction_usd,
        min(amount_usd)                                   as min_transaction_usd,
        stddev(amount_usd)                                as stddev_transaction_usd,

        -- Transaction type breakdown
        count_if(transaction_type = 'PURCHASE')           as purchase_count,
        count_if(transaction_type = 'TRANSFER')           as transfer_count,
        count_if(transaction_type = 'WITHDRAWAL')         as withdrawal_count,
        count_if(transaction_type = 'DEPOSIT')            as deposit_count,
        sum_if(amount_usd, transaction_type = 'PURCHASE') as purchase_volume_usd,
        sum_if(amount_usd, transaction_type = 'TRANSFER') as transfer_volume_usd,

        -- Channel breakdown
        count_if(channel = 'ONLINE')                      as online_txn_count,
        count_if(channel = 'POS')                         as pos_txn_count,
        count_if(channel = 'ATM')                         as atm_txn_count,

        -- Risk metrics
        avg(composite_risk_score)                         as avg_risk_score,
        max(composite_risk_score)                         as max_risk_score,
        count_if(risk_tier = 'HIGH')                      as high_risk_count,
        count_if(risk_tier = 'CRITICAL')                  as critical_risk_count,
        count_if(risk_tier in ('HIGH', 'CRITICAL'))       as elevated_risk_count,
        sum_if(amount_usd, risk_tier in ('HIGH','CRITICAL')) as elevated_risk_volume_usd,

        -- Status breakdown
        count_if(status = 'COMPLETED')                    as completed_count,
        count_if(status = 'REVERSED')                     as reversed_count,
        count_if(status = 'PENDING')                      as pending_count,

        -- Behavioural features
        count_if(is_weekend)                              as weekend_txn_count,
        count_if(is_business_hours)                       as business_hours_count,
        count(distinct merchant_category)                 as unique_merchant_categories,
        count(distinct country_code)                      as unique_countries,
        count(distinct merchant_id)                       as unique_merchants,
        max(amount_usd) - min(amount_usd)                 as amount_range_usd,

        -- Velocity: txns per hour (aggregated across day)
        count(*) / 24.0                                   as txn_velocity_per_hour,

        -- Pipeline metadata
        max(silver_loaded_at)                             as last_silver_load,
        current_timestamp()                               as gold_loaded_at,
        '{{ invocation_id }}'                             as dbt_run_id

    from silver
    group by 1, 2, 3
),

final as (
    select
        md5(account_id || '::' || summary_date::varchar) as summary_id,
        *
    from daily_agg
)

select * from final
