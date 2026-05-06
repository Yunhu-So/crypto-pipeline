{{
  config(
    materialized='view'
  )
}}

with source as (

  select
    trade_id,
    symbol,
    price,
    quantity,
    price * quantity as trade_value,
    trade_time,
    event_time,
    is_buyer_maker,
    ingested_at,
  from {{ source('crypto_raw', 'trades') }}

),

deduped as (

  select *
  from source
  qualify row_number() over (
    partition by trade_id, symbol
    order by ingested_at desc
  ) = 1

)

select * from deduped
