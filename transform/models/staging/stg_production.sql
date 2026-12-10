-- One row per production CSV row, typed. The well and product come from the header,
-- e.g. 'MIP-3H Gas (MCF)'.
select
    regexp_extract(rate_header, '^(MIP-\d+H)', 1)          as well_name,
    case
        when rate_header ilike '%gas%' then 'gas'
        when rate_header ilike '%water%' then 'water'
    end                                                    as product,
    strptime(date_raw, '%m/%d/%y')::date                   as production_date,
    {{ to_number('rate_raw') }}                            as rate,
    {{ to_number('cum_raw') }}                             as cum_reported,
    {{ to_number('cum_raw') }} is null and trim(cum_raw) <> '' as cum_unparseable,
    rate_raw,
    cum_raw,
    rate_header,
    member_path,
    row_number,
    content_sha256,
    dataset,
    ingest_date,
    landing_sha256
from {{ source('bronze', 'production_raw') }}
