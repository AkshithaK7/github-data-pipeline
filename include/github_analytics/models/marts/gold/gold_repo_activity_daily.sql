WITH pushes AS (
    SELECT
        repo_name,
        DATE_TRUNC('day', created_at)       AS activity_date,
        COUNT(*)                            AS push_count,
        COUNT(DISTINCT user_name)           AS unique_pushers
    FROM {{ ref('silver_push_events') }}
    GROUP BY 1, 2
),

prs AS (
    SELECT
        repo_name,
        DATE_TRUNC('day', created_at)                           AS activity_date,
        COUNT(*) FILTER (WHERE pr_action = 'opened')            AS prs_opened,
        COUNT(*) FILTER (WHERE pr_action = 'merged')            AS prs_merged
    FROM {{ ref('silver_pr_events') }}
    GROUP BY 1, 2
),

stars AS (
    SELECT
        repo_name,
        DATE_TRUNC('day', created_at)       AS activity_date,
        COUNT(*)                            AS stars_earned
    FROM {{ ref('silver_watch_events') }}
    GROUP BY 1, 2
),

comments AS (
    SELECT
        repo_name,
        DATE_TRUNC('day', created_at)       AS activity_date,
        COUNT(*)                            AS issue_comments
    FROM {{ ref('silver_issue_events') }}
    GROUP BY 1, 2
),

all_repo_dates AS (
    SELECT repo_name, activity_date FROM pushes
    UNION
    SELECT repo_name, activity_date FROM prs
    UNION
    SELECT repo_name, activity_date FROM stars
    UNION
    SELECT repo_name, activity_date FROM comments
)

SELECT
    r.repo_name,
    r.activity_date,
    COALESCE(p.push_count,       0)     AS push_count,
    COALESCE(p.unique_pushers,   0)     AS unique_pushers,
    COALESCE(pr.prs_opened,      0)     AS prs_opened,
    COALESCE(pr.prs_merged,      0)     AS prs_merged,
    COALESCE(s.stars_earned,     0)     AS stars_earned,
    COALESCE(c.issue_comments,   0)     AS issue_comments,
    COALESCE(p.push_count,       0)
        + COALESCE(pr.prs_opened,  0)
        + COALESCE(s.stars_earned, 0)
        + COALESCE(c.issue_comments, 0) AS total_events
FROM all_repo_dates r
LEFT JOIN pushes   p  USING (repo_name, activity_date)
LEFT JOIN prs      pr USING (repo_name, activity_date)
LEFT JOIN stars    s  USING (repo_name, activity_date)
LEFT JOIN comments c  USING (repo_name, activity_date)
