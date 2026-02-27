SELECT
    event_id,
    user_name,
    repo_name,
    created_at,
    REPLACE(payload->>'$.ref', 'refs/heads/', '')   AS branch_name,
    payload->>'$.head'                              AS head_commit_sha,
    CAST(payload->>'$.push_id' AS BIGINT)           AS push_id,
    _source_file,
    _loaded_at
FROM {{ ref('stg_github_events') }}
WHERE event_type = 'PushEvent'