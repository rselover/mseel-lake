-- One row per non-null log value: file x curve x depth.
-- Depth is the curve_index 0 value of the same data row. A value within 0.06 of the
-- file's NULL marker counts as missing (one mudlog writes -999.2 for a -999.25 null),
-- and missing or non-numeric values are dropped.
with data as (
    select content_sha256, row_number, curve_index, try_cast(value_raw as double) as value
    from {{ source('bronze', 'las_data') }}
),

depth as (
    select content_sha256, row_number, value as depth
    from data
    where curve_index = 0
)

select
    d.content_sha256,
    d.curve_index,
    d.row_number,
    dp.depth,
    d.value
from data as d
join depth as dp using (content_sha256, row_number)
join {{ ref('las_file') }} as f using (content_sha256)
where d.curve_index > 0
  and d.value is not null
  and (f.null_value is null or abs(d.value - f.null_value) >= 0.06)
