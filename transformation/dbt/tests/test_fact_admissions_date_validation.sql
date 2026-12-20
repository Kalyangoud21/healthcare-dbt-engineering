select
    a.admission_id,
    f.factadmissionid,
    f.admissiondateid,
    f.dischargedateid,
    f.deathdateid,
    f.length_of_stay_days

from {{ ref("stg_admissions") }} as a

left join {{ ref("fact_admissions") }} as f
    on hash(a.admission_id) = f.factadmissionid

where
    f.factadmissionid is null

    or a.discharge_timestamp < a.admission_timestamp

    or (
        a.discharge_timestamp is not null
        and f.dischargedateid is null
    )

    or (
        a.death_timestamp is not null
        and f.deathdateid is null
    )

    or f.length_of_stay_days < 0
