-- Every non-empty source value must convert to a number; a non-numeric value
-- would otherwise silently become NULL in staging.
select
    val_power_generation_raw,
    count(*) as num_records
from {{ ref('stg_power_generation') }}
where nullif(trim(val_power_generation_raw), '') is not null
  and val_power_generation is null
group by val_power_generation_raw
