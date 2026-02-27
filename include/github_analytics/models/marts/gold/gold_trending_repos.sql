SELECT
    repo_name,
    SUM(push_count)               AS total_pushes,
    SUM(unique_pushers)           AS total_unique_pushers,
    SUM(prs_opened)               AS total_prs_opened,
    SUM(prs_merged)               AS total_prs_merged,
    SUM(stars_earned)             AS total_stars,
    SUM(issue_comments)           AS total_issue_comments,
    SUM(total_events)             AS total_events,
    COUNT(DISTINCT activity_date) AS active_days,
    MIN(activity_date)            AS first_seen,
    MAX(activity_date)            AS last_seen
FROM {{ ref('gold_repo_activity_daily') }}
GROUP BY repo_name
ORDER BY total_events DESC
