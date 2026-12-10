-- Where two production CSVs cover the same well, product and day, they must agree.
-- Returns the disagreeing days; the test passes when none are returned.
select well_name, product, production_date,
       count(distinct rate_raw) as rate_versions,
       count(distinct cum_raw)  as cum_versions
from {{ ref('stg_production') }}
group by all
having count(*) > 1
   and (count(distinct rate_raw) > 1 or count(distinct cum_raw) > 1)
