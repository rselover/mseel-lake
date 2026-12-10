-- One row per distinct LAS file, with its header attributes typed and a best-effort
-- match to a well. Matching order: manual override, API/UWI digits, well name in the
-- header, well name in the file name. match_method records which rule matched.
with f as (
    select * from {{ source('bronze', 'las_file') }}
),

hv as (
    select * from {{ ref('stg_las_header_value') }}
),

attrs as (
    select
        content_sha256,
        max(las_version)                                                   as las_version,
        max(value) filter (where section = 'W' and mnemonic_upper = 'WELL') as well_name_raw,
        max(value) filter (where section = 'P' and mnemonic_upper = 'WN')   as well_name_param_raw,
        max(value) filter (where section = 'W' and mnemonic_upper = 'API')  as api_raw,
        max(value) filter (where section = 'W' and mnemonic_upper = 'UWI')  as uwi_raw,
        max(value) filter (where section = 'P' and mnemonic_upper = 'APIN') as apin_raw,
        max(value) filter (where section = 'W' and mnemonic_upper = 'COMP') as company,
        max(value) filter (where section = 'W' and mnemonic_upper = 'SRVC') as service_company,
        max(value) filter (where section = 'W' and mnemonic_upper = 'FLD')  as field,
        max(value) filter (where section = 'W' and mnemonic_upper = 'DATE') as log_date_raw,
        max(value) filter (where section = 'W' and mnemonic_upper = 'STRT') as start_raw,
        max(value) filter (where section = 'W' and mnemonic_upper = 'STOP') as stop_raw,
        max(value) filter (where section = 'W' and mnemonic_upper = 'STEP') as step_raw,
        max(value) filter (where section = 'W' and mnemonic_upper = 'NULL') as null_raw,
        max(unit)  filter (where section = 'W' and mnemonic_upper = 'STRT') as depth_unit,
        max(value) filter (where mnemonic_upper = 'LATI')                   as latitude_raw,
        max(value) filter (where mnemonic_upper = 'LONG')                   as longitude_raw
    from hv
    group by 1
),

ids as (
    select
        content_sha256,
        coalesce({{ api10('api_raw') }}, {{ api10('uwi_raw') }}, {{ api10('apin_raw') }}) as api_10,
        {{ norm_name('well_name_raw') }}       as well_name_norm,
        {{ norm_name('well_name_param_raw') }} as well_name_param_norm
    from attrs
),

by_file_name as (
    -- the longest alias contained in the file name, so MIP3HST01 beats MIP3H
    select f.content_sha256, arg_max(a.well_id, length(a.alias)) as well_id
    from f
    join {{ ref('well_aliases') }} as a
        on contains({{ norm_name('f.file_name') }}, a.alias)
    group by 1
),

matched as (
    select
        i.content_sha256,
        i.api_10,
        o.well_id                                as override_well_id,
        w.well_id                                as api_well_id,
        coalesce(n1.well_id, n2.well_id)         as name_well_id,
        fn.well_id                               as file_name_well_id
    from ids as i
    left join {{ ref('las_well_overrides') }} as o on o.content_sha256 = i.content_sha256
    left join {{ ref('wells') }} as w on w.api_10 = i.api_10
    left join {{ ref('well_aliases') }} as n1 on n1.alias = i.well_name_norm
    left join {{ ref('well_aliases') }} as n2 on n2.alias = i.well_name_param_norm
    left join by_file_name as fn on fn.content_sha256 = i.content_sha256
)

select
    f.content_sha256,
    f.file_name,
    f.member_path,
    f.dataset,
    f.ingest_date,
    f.landing_sha256,
    a.las_version,
    a.well_name_raw,
    a.well_name_param_raw,
    m.api_10,
    a.company,
    a.service_company,
    a.field,
    a.log_date_raw,
    a.depth_unit,
    try_cast(a.start_raw as double)  as start_depth,
    try_cast(a.stop_raw as double)   as stop_depth,
    try_cast(a.step_raw as double)   as step,
    try_cast(a.null_raw as double)   as null_value,
    -- decimal degrees only; degrees-minutes-seconds values are left null
    try_cast(regexp_extract(a.latitude_raw, '^\s*(-?\d+\.\d+)', 1) as double)  as latitude,
    try_cast(regexp_extract(a.longitude_raw, '^\s*(-?\d+\.\d+)', 1) as double) as longitude,
    a.latitude_raw,
    a.longitude_raw,
    f.curve_count,
    f.data_rows,
    f.bad_rows,
    coalesce(m.override_well_id, m.api_well_id, m.name_well_id, m.file_name_well_id) as well_id,
    case
        when m.override_well_id is not null then 'manual_override'
        when m.api_well_id is not null then 'api'
        when m.name_well_id is not null then 'well_name'
        when m.file_name_well_id is not null then 'file_name'
        else 'unmatched'
    end as match_method,
    -- true when the API number and the well name point at different wells
    coalesce(m.api_well_id <> m.name_well_id, false) as identity_conflict
from f
join attrs as a using (content_sha256)
join matched as m using (content_sha256)
