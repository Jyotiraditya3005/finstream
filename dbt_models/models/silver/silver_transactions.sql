{{
    config(
        materialized      = 'incremental',
        unique_key        = 'transaction_id',
        incremental_strategy = 'merge',
        cluster_by        = ['account_id', 'processing_date'],
        on_schema_change  = 'sync_all_columns',
        tags              = ['silver', 'transactions', 'core'],
        meta = {
            'owner': 'data-engineering',
            'description': 'Cleansed, deduplicated, and enriched financial transactions',
            'sla': '5 minutes'
        }
    )
}}

/*
  Silver Transactions Model
  ────────────────────────
  Source   : BRONZE.raw_transactions (Delta Lake via Snowflake external table)
  Purpose  : Deduplication, currency normalisation, risk enrichment
  Tests    : 100% coverage on all critical fields (see schema.yml)
  Latency  : SLA = 5 minutes from Kafka ingestion
*/

with

source as (
    select * from {{ source('bronze', 'raw_transactions') }}
    {% if is_incremental() %}
        where processing_date >= dateadd('day', -1, current_date())   -- 1-day overlap for late arrivals
          and ingestion_dt    >  (select max(ingestion_dt) from {{ this }})
    {% endif %}
),

deduplicated as (
    select *,
        row_number() over (
            partition by transaction_id
            order by kafka_ingestion_ts desc, kafka_offset desc
        ) as _dedup_rank
    from source
    where transaction_id is not null
      and amount         is not null
      and amount         >  0
      and user_id        is not null
),

valid_only as (
    select * from deduplicated
    where _dedup_rank = 1
),

fx_normalised as (
    select
        *,
        case currency
            when 'USD' then amount
            when 'EUR' then round(amount * 1.08, 4)
            when 'GBP' then round(amount * 1.26, 4)
            when 'INR' then round(amount * 0.012, 4)
            when 'JPY' then round(amount * 0.0067, 4)
            when 'AUD' then round(amount * 0.65, 4)
            when 'CAD' then round(amount * 0.74, 4)
            else amount
        end as amount_usd,

        case currency
            when 'USD' then 1.0
            when 'EUR' then 1.08
            when 'GBP' then 1.26
            when 'INR' then 0.012
            when 'JPY' then 0.0067
            when 'AUD' then 0.65
            when 'CAD' then 0.74
            else null
        end as fx_rate_to_usd

    from valid_only
),

risk_enriched as (
    select
        *,
        -- MCC-based base risk
        case merchant_category
            when 'GROCERY'       then 0.05
            when 'RESTAURANT'    then 0.08
            when 'GAS_STATION'   then 0.12
            when 'ELECTRONICS'   then 0.25
            when 'TRAVEL'        then 0.20
            when 'HEALTHCARE'    then 0.05
            when 'ENTERTAINMENT' then 0.15
            when 'RETAIL'        then 0.10
            when 'SUBSCRIPTION'  then 0.07
            when 'FINANCIAL'     then 0.40
            else 0.15
        end as mcc_risk_score,

        -- Composite risk: 70% ML score, 30% MCC base
        round(
            coalesce(risk_score, 0.0) * 0.7 +
            case merchant_category
                when 'GROCERY'       then 0.05
                when 'RESTAURANT'    then 0.08
                when 'GAS_STATION'   then 0.12
                when 'ELECTRONICS'   then 0.25
                when 'TRAVEL'        then 0.20
                when 'HEALTHCARE'    then 0.05
                when 'ENTERTAINMENT' then 0.15
                when 'RETAIL'        then 0.10
                when 'SUBSCRIPTION'  then 0.07
                when 'FINANCIAL'     then 0.40
                else 0.15
            end * 0.3,
            4
        ) as composite_risk_score,

        -- Temporal features
        hour(event_ts)                 as txn_hour,
        dayofweek(event_ts)            as txn_day_of_week,
        dayofweek(event_ts) in (1, 7)  as is_weekend,
        hour(event_ts) between 9 and 17 as is_business_hours,

        -- Amount tier
        case
            when amount_usd < 10    then 'MICRO'
            when amount_usd < 100   then 'SMALL'
            when amount_usd < 1000  then 'MEDIUM'
            when amount_usd < 10000 then 'LARGE'
            else 'WHALE'
        end as amount_tier,

        -- Latency SLA flag
        (kafka_ingestion_ts - event_timestamp) as ingestion_latency_ms,
        (kafka_ingestion_ts - event_timestamp) > {{ var('sla_latency_threshold_ms') }}
            as exceeded_sla

    from fx_normalised
),

final as (
    select
        -- identifiers
        transaction_id,
        user_id,
        account_id,
        merchant_id,

        -- financials
        amount,
        currency,
        amount_usd,
        fx_rate_to_usd,

        -- transaction attributes
        transaction_type,
        channel,
        status,
        merchant_category,
        mcc_risk_score,
        country_code,

        -- risk
        risk_score,
        composite_risk_score,
        case
            when composite_risk_score < 0.2  then 'LOW'
            when composite_risk_score < 0.5  then 'MEDIUM'
            when composite_risk_score < 0.75 then 'HIGH'
            else 'CRITICAL'
        end as risk_tier,

        -- device / network
        ip_address,
        device_fingerprint,

        -- temporal
        event_ts,
        processing_date,
        txn_hour,
        txn_day_of_week,
        is_weekend,
        is_business_hours,
        amount_tier,

        -- pipeline metadata
        kafka_ingestion_ts,
        ingestion_latency_ms,
        exceeded_sla,
        ingestion_dt,
        schema_version,
        current_timestamp()  as silver_loaded_at,
        '{{ invocation_id }}' as dbt_run_id

    from risk_enriched
)

select * from final
