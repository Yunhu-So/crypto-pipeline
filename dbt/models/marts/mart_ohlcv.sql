{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['symbol', 'window_start'],
    partition_by={
      'field': 'window_start',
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
        (select max(window_start) from {{ this }}),
        timestamp '2000-01-01'
      ),
      interval 5 minute
    )
  {% endif %}

),

windowed as (

  select
    symbol,
    timestamp_trunc(trade_time, minute) as window_start,
    array_agg(price order by trade_time asc  limit 1)[offset(0)] as open,
    max(price) as high,
    min(price) as low,
    array_agg(price order by trade_time desc limit 1)[offset(0)] as close,
    sum(quantity) as volume,
    count(*) as trade_count,
  from src
  group by symbol, window_start

)

select * from windowed
