-- Every LAS header line with its value resolved.
-- LAS 1.2 writes most ~Well items as 'WELL. WELL : MIP 3H' (value after the colon);
-- LAS 2.0/3.0, and STRT/STOP/STEP/NULL in every version, put the value before it.
with versions as (
    select content_sha256, max(data) as las_version
    from {{ source('bronze', 'las_header') }}
    where section = 'V' and upper(mnemonic) = 'VERS'
    group by 1
)

select
    h.content_sha256,
    h.section,
    h.item_index,
    h.mnemonic,
    upper(h.mnemonic) as mnemonic_upper,
    h.unit,
    h.data,
    h.description,
    v.las_version,
    case
        when v.las_version like '1.%'
         and h.section = 'W'
         and upper(h.mnemonic) not in ('STRT', 'STOP', 'STEP', 'NULL')
        then h.description
        else h.data
    end as value
from {{ source('bronze', 'las_header') }} as h
left join versions as v using (content_sha256)
