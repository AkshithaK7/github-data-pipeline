SELECT
    event_id,
    user_name,
    repo_name,
    created_at,
    payload->>'$.action'                                AS pr_action,
    CAST(payload->>'$.number' AS INTEGER)               AS pr_number,
    payload->>'$.pull_request.head.ref'                 AS head_branch,
    payload->>'$.pull_request.base.ref'                 AS base_branch,
    CAST(payload->>'$.pull_request.merged' AS BOOLEAN)  AS is_merged,
    _source_file,
    _loaded_at
FROM {{ ref('stg_github_events') }}
WHERE event_type = 'PullRequestEvent'
