with source as (

    select * from {{ source('yfinance', 'prices') }}

),

renamed as (

    select
        ticker,
        date                   as trade_date,
        open,
        high,
        low,
        close,
        adj_close,
        cast(volume as bigint) as volume,
        run_date,
        _source_file,
        _ingested_at
    from source

),

deduplicated as (

    select
        *,
        row_number() over (
            partition by ticker, trade_date
            order by run_date desc
        ) as row_num
    from renamed

)

select
    ticker,
    trade_date,
    open,
    high,
    low,
    close,
    adj_close,
    volume,
    run_date,
    _source_file,
    _ingested_at
from deduplicated
where row_num = 1