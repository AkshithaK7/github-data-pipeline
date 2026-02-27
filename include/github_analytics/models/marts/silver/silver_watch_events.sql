SELECT
    event_id,
    user_name,
    repo_name,
    created_at,
    payload->>'$.action'    AS watch_action,
    _source_file,
    _loaded_at
FROM {{ ref('stg_github_events') }}
WHERE event_type = 'WatchEvent'
