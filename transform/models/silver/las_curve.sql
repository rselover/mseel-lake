-- One row per curve definition in each LAS file. curve_index 0 is the depth index.
select
    content_sha256,
    item_index        as curve_index,
    mnemonic,
    unit,
    description,
    item_index = 0    as is_depth_index
from {{ ref('stg_las_header_value') }}
where section = 'C'
