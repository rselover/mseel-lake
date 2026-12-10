-- One row per well, from the hand-maintained ref/wells.csv.
select
    well_id,
    well_name,
    site,
    api_10,
    notes
from {{ ref('wells') }}
