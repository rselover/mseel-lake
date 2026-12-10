-- Grain: one row per well per day.
-- The '-3'/'-3a' and '-5'/'-5a' CSVs overlap; where they do, the rows are identical
-- (checked by tests/assert_overlapping_production_agrees.sql), so one copy is kept.
with ranked as (
    select
        *,
        row_number() over (
            partition by well_name, product, production_date order by member_path
        ) as copy_number,
        count(*) over (partition by well_name, product, production_date) as copies
    from {{ ref('stg_production') }}
),

one_copy as (
    select * from ranked where copy_number = 1
)

select
    a.well_id,
    p.production_date,
    max(p.rate) filter (where p.product = 'gas')                  as gas_mcf,
    max(p.rate) filter (where p.product = 'water')                as water_bbl,
    max(p.cum_reported) filter (where p.product = 'gas')          as cum_gas_mmcf_reported,
    max(p.cum_reported) filter (where p.product = 'water')        as cum_water_bbl_reported,
    bool_or(p.cum_unparseable)                                    as has_unparseable_cum,
    max(p.copies)                                                 as source_copies,
    string_agg(distinct p.member_path, '; ' order by p.member_path) as source_files
from one_copy as p
left join {{ ref('well_aliases') }} as a
    on a.alias = {{ norm_name('p.well_name') }}
group by all
