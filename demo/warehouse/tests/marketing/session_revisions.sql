{{ revision_violations(
    ref('stg_sessions'),
    ['session_id'],
    'session_id is null or revision is null or started_at is null
    or started_at >= ' ~ cutoff_date() ~ ' + interval \'1 day\''
) }}
