{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['symbol', 'hour'],
    partition_by={
      'field': 'hour',
      'data_type': 'timestamp',
      'granularity': 'day',
    },
    cluster_by=['symbol'],
    partition_expiration_days=7,
  )
}}

with src as (

  select *
  from {{ ref('stg_trades') }}

  {% if is_incremental() %}
    where trade_time >= timestamp_sub(
      coalesce(
        (select max(hour) from {{ this }}),
        timestamp '2000-01-01'
      ),
      interval 65 minute
    )
  {% endif %}

),

hourly as (

  select
    symbol,
    timestamp_trunc(trade_time, hour) as hour,
    sum(quantity) as total_volume,
    count(*) as total_trades,
    safe_divide(sum(price * quantity), sum(quantity)) as vwap,
  from src
  group by symbol, hour

)

select * from hourly
