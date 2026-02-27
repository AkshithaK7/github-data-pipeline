SELECT
    event_id,
    event_type,
    actor_login                         AS user_name,
    repo_name,
    CAST(created_at AS TIMESTAMP)       AS created_at,
    payload,
    _source_file,
    _loaded_at
FROM {{ source('raw_github', 'raw_events') }}
