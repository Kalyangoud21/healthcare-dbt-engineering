select
    hash(admission_id) as factadmissionid,
    count(distinct admission_id) as business_key_count

from {{ ref("stg_admissions") }}

group by hash(admission_id)

having count(distinct admission_id) > 1