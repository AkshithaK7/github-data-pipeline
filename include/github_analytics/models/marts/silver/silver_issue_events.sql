SELECT
    event_id,
    user_name,
    repo_name,
    created_at,
    payload->>'$.action'                        AS issue_action,
    CAST(payload->>'$.issue.number' AS INTEGER) AS issue_number,
    payload->>'$.issue.title'                   AS issue_title,
    payload->>'$.issue.state'                   AS issue_state,
    _source_file,
    _loaded_at
FROM {{ ref('stg_github_events') }}
WHERE event_type = 'IssueCommentEvent'
